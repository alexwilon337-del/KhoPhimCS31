package com.khophim.common

import okhttp3.Call
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.BufferedOutputStream
import java.io.BufferedReader
import java.io.IOException
import java.io.InputStreamReader
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/**
 * Proxy HTTP cục bộ trên 127.0.0.1 giúp phát HLS (.m3u8) nhanh và ổn định, tối ưu RAM cho TV/box yếu:
 * 1. Truyền dữ liệu từng khối (progressive streaming) và giải phóng ngay khối đã gửi khi vượt ngưỡng cache (4K).
 * 2. Giới hạn cache và lookahead động theo heap JVM, tính cả dữ liệu đang tải (in-flight).
 * 3. Tải trước có kiểm soát theo từng host (tránh bóp/đóng kết nối hàng loạt trên CDN giới hạn luồng).
 * 4. Lọc bỏ các cụm quảng cáo chèn qua #EXT-X-DISCONTINUITY (/v9/.../segment_, /ads/, ...).
 * 5. Tự động chuyển đổi qua lại nguồn chính ↔ mirror dự phòng khi lỗi 404/403 hoặc trả ảnh rỗng.
 * 6. Loại bỏ header ảnh giả mạo (PNG/GIF/JPG/WebP) bọc ngoài phân đoạn MPEG-TS ngay trong 4KB đầu khi có thể.
 */
object HlsStreamProxy {
    private val maxHeapMb: Long = Runtime.getRuntime().maxMemory() / (1024L * 1024L)
    private const val MAX_SESSIONS = 16
    private const val SESSION_IDLE_MS = 30 * 60 * 1000L
    private const val MAX_AUX_CACHE_BYTES = 512 * 1024
    private val MAX_TOTAL_CACHE_BYTES: Long = when {
        maxHeapMb <= 192L -> 12L * 1024L * 1024L
        maxHeapMb <= 384L -> 18L * 1024L * 1024L
        maxHeapMb < 512L -> 24L * 1024L * 1024L
        else -> 44L * 1024L * 1024L
    }
    private val MAX_CACHE_SINGLE_SEGMENT_BYTES: Long = when {
        maxHeapMb <= 192L -> 4L * 1024L * 1024L
        maxHeapMb <= 384L -> 6L * 1024L * 1024L
        maxHeapMb < 512L -> 10L * 1024L * 1024L
        else -> 24L * 1024L * 1024L
    }
    private const val DEFAULT_SMALL_LOOKAHEAD = 3
    private const val DEFAULT_MEDIUM_LOOKAHEAD = 2
    private const val DEFAULT_LARGE_LOOKAHEAD = 1
    private const val MAX_PREFETCH_PER_HOST = 2
    private const val PENALIZED_PREFETCH_PER_HOST = 1
    private const val HOST_PENALTY_MS = 60_000L
    private const val FALLBACK_AFTER_FAILS = 2
    private const val STREAM_READ_BUF_BYTES = 64 * 1024
    private const val ACTIVE_STREAM_BACKPRESSURE_BYTES = 3L * 1024L * 1024L

    // Chỉ xóa đường dẫn quảng cáo rõ ràng (/v9/<hex>/segment_, /ads/, ...), giữ nguyên các cảnh /convertv9/ của phim thật
    private val adUrlRegex = Regex(
        """(?:/v\d+/[0-9a-f]{12,}/segment_|/ads?/|/promo/|/preroll/|/midroll/)""",
        RegexOption.IGNORE_CASE
    )
    private val keyOrMapUriRegex = Regex("URI=\"([^\"]+)\"")

    private val sessionSeq = AtomicInteger(1)
    private val sessions = ConcurrentHashMap<Int, PlaylistSession>()
    private val sessionOrder = java.util.ArrayDeque<Int>()
    private val totalCachedBytes = AtomicLong(0L)
    private val totalInFlightBytes = AtomicLong(0L)
    private val hostHealthMap = ConcurrentHashMap<String, HostHealth>()

    @Volatile
    private var metaClient: OkHttpClient? = null

    @Volatile
    private var streamClient: OkHttpClient? = null

    @Volatile
    private var serverSocket: ServerSocket? = null

    @Volatile
    private var listenPort: Int = -1

    private val started = AtomicBoolean(false)

    private val socketPool: ExecutorService by lazy {
        Executors.newCachedThreadPool { r ->
            Thread(r, "hls-proxy-conn").apply { isDaemon = true }
        }
    }

    private val urgentStreamPool: ExecutorService by lazy {
        Executors.newCachedThreadPool { r ->
            Thread(r, "hls-proxy-stream").apply { isDaemon = true }
        }
    }

    private val prefetchPool: ExecutorService by lazy {
        ThreadPoolExecutor(
            3, 3, 30L, TimeUnit.SECONDS, LinkedBlockingQueue<Runnable>()
        ) { r ->
            Thread(r, "hls-proxy-fetch").apply { isDaemon = true }
        }.apply { allowCoreThreadTimeOut(true) }
    }

    private class HostHealth {
        val activeCount = AtomicInteger(0)
        val penalizedUntil = AtomicLong(0L)
        val lock = Object()

        fun penalize() {
            penalizedUntil.set(System.currentTimeMillis() + HOST_PENALTY_MS)
        }

        fun clearPenalty() {
            penalizedUntil.set(0L)
        }

        private fun currentCap(): Int =
            if (System.currentTimeMillis() < penalizedUntil.get()) {
                PENALIZED_PREFETCH_PER_HOST
            } else {
                MAX_PREFETCH_PER_HOST
            }

        fun acquireForPrefetch(pending: PendingSegment?): Boolean {
            while (true) {
                if (pending?.cancelled?.get() == true) return false
                val cur = activeCount.get()
                if (cur < currentCap()) {
                    if (activeCount.compareAndSet(cur, cur + 1)) return true
                } else {
                    synchronized(lock) {
                        if (pending?.cancelled?.get() == true) return false
                        val curLocked = activeCount.get()
                        if (curLocked < currentCap()) {
                            if (activeCount.compareAndSet(curLocked, curLocked + 1)) return true
                        } else {
                            try {
                                lock.wait(120L)
                            } catch (_: InterruptedException) {
                                return false
                            }
                        }
                    }
                }
            }
        }

        fun acquireUrgent() {
            activeCount.incrementAndGet()
        }

        fun release() {
            activeCount.decrementAndGet()
            synchronized(lock) { lock.notifyAll() }
        }
    }

    private fun hostHealthFor(url: String): HostHealth? {
        val host = url.toHttpUrlOrNull()?.host?.lowercase()?.takeIf { it.isNotEmpty() } ?: return null
        hostHealthMap[host]?.let { return it }
        val fresh = HostHealth()
        return hostHealthMap.putIfAbsent(host, fresh) ?: fresh
    }

    private data class CachedSegment(
        val data: ByteArray,
        val offset: Int,
        val cachedAt: Long
    )

    private class PendingSegment {
        private val lock = Object()

        @Volatile
        var headerReady = false

        @Volatile
        var headerOk = false

        @Volatile
        var totalPayloadLength = -1L

        @Volatile
        var completed = false

        @Volatile
        var streamFailed = false

        @Volatile
        var cachedResult: CachedSegment? = null

        val cancelled = AtomicBoolean(false)
        val permanentFailure = AtomicBoolean(false)
        val activeCall = AtomicReference<Call?>(null)
        val activeReaders = AtomicInteger(0)

        @Volatile
        var isPrefetchOnly = false

        private val chunks = ArrayList<ByteArray?>()
        private var releasedUpTo = 0
        private var bufferedBytes = 0L
        private var accountedInFlightBytes = 0L
        private var cachingAborted = false

        private fun updateInFlightLocked(newBytes: Long) {
            val delta = newBytes - accountedInFlightBytes
            if (delta != 0L) {
                totalInFlightBytes.addAndGet(delta)
                accountedInFlightBytes = newBytes
            }
        }

        private fun clearChunksLocked() {
            chunks.clear()
            releasedUpTo = 0
            bufferedBytes = 0L
            updateInFlightLocked(0L)
        }

        fun markCachedHit(cached: CachedSegment) {
            synchronized(lock) {
                clearChunksLocked()
                totalPayloadLength = (cached.data.size - cached.offset).coerceAtLeast(0).toLong()
                cachedResult = cached
                headerOk = true
                headerReady = true
                completed = true
                streamFailed = false
                lock.notifyAll()
            }
        }

        /** Đánh dấu vượt trần cache; trả `false` để hủy sớm prefetch quá khổ (4K) khi chưa có reader nào đang chờ. */
        fun publishHeader(firstSlice: ByteArray, payloadLen: Long): Boolean {
            synchronized(lock) {
                totalPayloadLength = payloadLen
                if (payloadLen > MAX_CACHE_SINGLE_SEGMENT_BYTES ||
                    firstSlice.size.toLong() > MAX_CACHE_SINGLE_SEGMENT_BYTES
                ) {
                    cachingAborted = true
                    if (isPrefetchOnly && activeReaders.get() == 0) {
                        clearChunksLocked()
                        return false
                    }
                }
                if (firstSlice.isNotEmpty()) {
                    chunks.add(firstSlice)
                    bufferedBytes += firstSlice.size.toLong()
                    updateInFlightLocked(bufferedBytes)
                }
                headerOk = true
                headerReady = true
                lock.notifyAll()
                return true
            }
        }

        /**
         * Thêm chunk mới; hủy sớm nếu là prefetch vượt trần cache mà chưa có reader,
         * và hãm tốc (backpressure ~2MB) khi đang truyền thẳng 4K cho 1 reader để tránh tràn RAM TV box yếu.
         */
        fun appendChunk(slice: ByteArray): Boolean {
            if (slice.isEmpty()) return true
            synchronized(lock) {
                chunks.add(slice)
                bufferedBytes += slice.size.toLong()
                updateInFlightLocked(bufferedBytes)
                if (bufferedBytes > MAX_CACHE_SINGLE_SEGMENT_BYTES) {
                    cachingAborted = true
                    if (isPrefetchOnly && activeReaders.get() == 0) {
                        clearChunksLocked()
                        return false
                    }
                }
                lock.notifyAll()
                while (cachingAborted && activeReaders.get() == 1 &&
                    bufferedBytes >= ACTIVE_STREAM_BACKPRESSURE_BYTES && !cancelled.get()
                ) {
                    try {
                        lock.wait(100L)
                    } catch (_: InterruptedException) {
                        clearChunksLocked()
                        return false
                    }
                }
                if (cancelled.get()) {
                    clearChunksLocked()
                    return false
                }
            }
            return true
        }

        fun finishSuccess(session: PlaylistSession, idx: Int): CachedSegment? {
            var seg: CachedSegment? = null
            synchronized(lock) {
                activeCall.set(null)
                val canCache = !cancelled.get() && !cachingAborted && bufferedBytes > 0L &&
                    bufferedBytes <= MAX_CACHE_SINGLE_SEGMENT_BYTES &&
                    bufferedBytes <= MAX_TOTAL_CACHE_BYTES - 2L * 1024L * 1024L
                if (canCache) {
                    val total = bufferedBytes.toInt()
                    val merged = ByteArray(total)
                    var pos = 0
                    for (i in releasedUpTo until chunks.size) {
                        val c = chunks[i] ?: continue
                        System.arraycopy(c, 0, merged, pos, c.size)
                        pos += c.size
                    }
                    seg = cacheSegment(session, idx, merged, 0)
                    cachedResult = seg
                    clearChunksLocked()
                } else if (activeReaders.get() == 0) {
                    clearChunksLocked()
                }
                completed = true
                streamFailed = false
                lock.notifyAll()
            }
            return seg
        }

        fun finishFailure(permanent: Boolean = false) {
            synchronized(lock) {
                activeCall.set(null)
                if (permanent) permanentFailure.set(true)
                streamFailed = headerOk
                if (!headerReady) {
                    headerOk = false
                    headerReady = true
                }
                clearChunksLocked()
                completed = true
                lock.notifyAll()
            }
        }

        fun cancel() {
            cancelled.set(true)
            activeCall.getAndSet(null)?.cancel()
            synchronized(lock) {
                if (!headerReady) {
                    headerOk = false
                    headerReady = true
                }
                clearChunksLocked()
                completed = true
                streamFailed = true
                lock.notifyAll()
            }
        }

        fun awaitHeader(timeoutMs: Long = 22_000L): Boolean {
            val deadline = System.currentTimeMillis() + timeoutMs
            synchronized(lock) {
                while (!headerReady && !completed && !cancelled.get()) {
                    val remain = deadline - System.currentTimeMillis()
                    if (remain <= 0L) break
                    try {
                        lock.wait(minOf(remain, 250L))
                    } catch (_: InterruptedException) {
                        return false
                    }
                }
                return headerReady && headerOk && !cancelled.get()
            }
        }

        /**
         * Đẩy dữ liệu trực tiếp ra socket ExoPlayer ngay khi nhận từng gói, trả `true` nếu header HTTP
         * đã được gửi đi (không được gọi thêm writeError nếu luồng đứt giữa chừng).
         */
        fun streamTo(
            out: BufferedOutputStream,
            sendRange206Zero: Boolean,
            onHeaderReady: (() -> Unit)? = null
        ): Boolean {
            activeReaders.incrementAndGet()
            synchronized(lock) { lock.notifyAll() }
            try {
                if (!awaitHeader()) return false
                synchronized(lock) {
                    if (streamFailed || cancelled.get() || releasedUpTo > 0) return false
                }
                onHeaderReady?.invoke()
                val payloadLen = totalPayloadLength
                val useChunked = payloadLen < 0L
                val hdr = if (sendRange206Zero && payloadLen > 0L) {
                    "HTTP/1.1 206 Partial Content\r\n" +
                        "Content-Type: video/mp2t\r\n" +
                        "Content-Length: $payloadLen\r\n" +
                        "Content-Range: bytes 0-${payloadLen - 1}/$payloadLen\r\n" +
                        "Accept-Ranges: bytes\r\n" +
                        "Cache-Control: no-store\r\n" +
                        "Connection: close\r\n\r\n"
                } else {
                    buildString {
                        append("HTTP/1.1 200 OK\r\n")
                        append("Content-Type: video/mp2t\r\n")
                        if (useChunked) {
                            append("Transfer-Encoding: chunked\r\n")
                        } else {
                            append("Content-Length: ").append(payloadLen).append("\r\n")
                            append("Accept-Ranges: bytes\r\n")
                        }
                        append("Cache-Control: no-store\r\n")
                        append("Connection: close\r\n\r\n")
                    }
                }

                try {
                    out.write(hdr.toByteArray(Charsets.US_ASCII))
                    out.flush()
                } catch (_: IOException) {
                    return true
                }

                var nextIdx = 0
                var writtenBytes = 0L
                val crlf = "\r\n".toByteArray(Charsets.US_ASCII)
                val endChunk = "0\r\n\r\n".toByteArray(Charsets.US_ASCII)

                try {
                    while (true) {
                        var chunk: ByteArray? = null
                        var directTail: CachedSegment? = null
                        var directOffset = 0
                        var isDone = false
                        var failed = false
                        var wasCancelled = false
                        synchronized(lock) {
                            while (nextIdx >= chunks.size && !completed && !cancelled.get()) {
                                try {
                                    lock.wait(250L)
                                } catch (_: InterruptedException) {
                                    return true
                                }
                            }
                            if (cachingAborted && activeReaders.get() == 1) {
                                while (releasedUpTo < nextIdx && releasedUpTo < chunks.size) {
                                    val dropped = chunks[releasedUpTo]
                                    chunks[releasedUpTo++] = null
                                    if (dropped != null) {
                                        bufferedBytes = (bufferedBytes - dropped.size.toLong()).coerceAtLeast(0L)
                                    }
                                }
                                updateInFlightLocked(bufferedBytes)
                            }
                            val cr = cachedResult
                            if (nextIdx < chunks.size) {
                                val c = chunks[nextIdx]
                                if (c == null) {
                                    return true
                                }
                                chunk = c
                                if (cachingAborted && activeReaders.get() == 1) {
                                    chunks[nextIdx] = null
                                    releasedUpTo = nextIdx + 1
                                    bufferedBytes = (bufferedBytes - c.size.toLong()).coerceAtLeast(0L)
                                    updateInFlightLocked(bufferedBytes)
                                    lock.notifyAll()
                                }
                                nextIdx++
                            } else if (completed && !streamFailed && !cancelled.get() && cr != null) {
                                directTail = cr
                                directOffset = writtenBytes.toInt()
                            } else {
                                isDone = completed
                                failed = streamFailed
                                wasCancelled = cancelled.get()
                            }
                        }

                        if (chunk != null) {
                            val b = chunk!!
                            if (useChunked) {
                                out.write((b.size.toString(16) + "\r\n").toByteArray(Charsets.US_ASCII))
                                out.write(b)
                                out.write(crlf)
                            } else {
                                out.write(b)
                            }
                            writtenBytes += b.size.toLong()
                            val caughtUp = synchronized(lock) { nextIdx >= chunks.size }
                            if (caughtUp) out.flush()
                        } else if (directTail != null) {
                            val cr = directTail!!
                            val start = cr.offset + directOffset
                            val rem = cr.data.size - start
                            if (rem > 0) {
                                if (useChunked) {
                                    out.write((rem.toString(16) + "\r\n").toByteArray(Charsets.US_ASCII))
                                    out.write(cr.data, start, rem)
                                    out.write(crlf)
                                } else {
                                    out.write(cr.data, start, rem)
                                }
                                writtenBytes += rem.toLong()
                            }
                            if (useChunked) out.write(endChunk)
                            out.flush()
                            return true
                        } else if (wasCancelled || failed ||
                            (isDone && !useChunked && payloadLen >= 0L && writtenBytes < payloadLen)
                        ) {
                            return true
                        } else if (isDone) {
                            if (useChunked) {
                                out.write(endChunk)
                            }
                            out.flush()
                            return true
                        }
                    }
                } catch (_: IOException) {
                    return true
                }
            } finally {
                val remaining = activeReaders.decrementAndGet()
                if (remaining == 0) {
                    if (cachingAborted && !completed) {
                        cancel()
                    } else if (completed) {
                        synchronized(lock) { clearChunksLocked() }
                    }
                } else {
                    synchronized(lock) { lock.notifyAll() }
                }
            }
        }
    }

    private data class FetchResult(
        val finalUrl: String,
        val bytes: ByteArray?,
        val permanentError: Boolean = false
    )

    private class PlaylistSession(
        val id: Int,
        val upstreamUrl: String,
        val headers: Map<String, String>,
        val fallbackUpstreamUrl: String?,
        val fallbackHeaders: Map<String, String>,
        val key: String
    ) {
        @Volatile
        var rewrittenPlaylist: ByteArray? = null

        @Volatile
        var isVod: Boolean = false

        @Volatile
        var isMaster: Boolean = false

        @Volatile
        var hasEncryption: Boolean = false

        @Volatile
        var segUrls: List<String> = emptyList()

        @Volatile
        var activePrimaryHeaders: Map<String, String> = headers

        @Volatile
        var fallbackSegUrls: List<String> = emptyList()

        @Volatile
        var fallbackLookupAttempted: Boolean = false

        @Volatile
        var usingFallbackPlaylist: Boolean = false

        @Volatile
        var auxUrls: List<String> = emptyList()

        @Volatile
        var lastAccessAt: Long = System.currentTimeMillis()

        @Volatile
        var highestServedIdx: Int = -1

        val preferFallback = AtomicBoolean(false)
        val consecutivePrimaryFailures = AtomicInteger(0)
        val segCache = ConcurrentHashMap<Int, CachedSegment>()
        val auxCache = ConcurrentHashMap<Int, ByteArray>()
        val inFlight = ConcurrentHashMap<Int, PendingSegment>()
        val childSessionIds: MutableSet<Int> = java.util.Collections.newSetFromMap(ConcurrentHashMap<Int, Boolean>())
        val avgSegBytes = AtomicLong(0L)
        val playlistLock = Any()
        val fallbackLock = Any()

        fun clearIdle() {
            for ((idx, pending) in inFlight.entries.toList()) {
                if (pending.activeReaders.get() == 0 && inFlight.remove(idx, pending)) {
                    pending.cancel()
                }
            }
            for (k in segCache.keys.toList()) {
                segCache.remove(k)?.let { entry ->
                    totalCachedBytes.addAndGet(-entry.data.size.toLong())
                }
            }
            auxCache.clear()
        }

        fun clearAll() {
            inFlight.values.forEach { it.cancel() }
            inFlight.clear()
            for (k in segCache.keys.toList()) {
                segCache.remove(k)?.let { entry ->
                    totalCachedBytes.addAndGet(-entry.data.size.toLong())
                }
            }
            auxCache.clear()
        }
    }

    /**
     * Đăng ký URL .m3u8 với proxy cục bộ (kèm URL dự phòng tùy chọn nếu có mirror cùng cấu trúc tập).
     * Trả về URL localhost nếu khởi động thành công, hoặc trả về nguyên URL gốc nếu có lỗi.
     */
    fun wrapM3u8(
        upstreamUrl: String,
        headers: Map<String, String>,
        baseClient: OkHttpClient,
        prewarm: Boolean = false,
        prefetchedPlaylist: String? = null,
        fallbackUrl: String? = null,
        fallbackHeaders: Map<String, String>? = null,
        prefetchedFallbackPlaylist: String? = null
    ): String {
        if (!upstreamUrl.startsWith("http", ignoreCase = true)) return upstreamUrl
        return try {
            ensureClients(baseClient)
            ensureStarted()
            val port = listenPort
            if (port <= 0) return upstreamUrl
            val effFallbackHeaders = fallbackHeaders ?: headers
            val sid = registerSession(upstreamUrl, headers, fallbackUrl, effFallbackHeaders)
            val session = sessions[sid]

            // Chỉ dọn cache & prefetch nhàn rỗi ở session khác để không cắt ngang luồng đang phát
            if (prewarm && session != null) {
                for ((otherId, otherSession) in sessions) {
                    if (otherId != sid && !session.childSessionIds.contains(otherId)) {
                        otherSession.clearIdle()
                    }
                }
            }

            if (session != null && !prefetchedPlaylist.isNullOrBlank() && prefetchedPlaylist.contains("#EXTM3U")) {
                synchronized(session.playlistLock) {
                    if (session.rewrittenPlaylist == null) {
                        seedPlaylistLocked(
                            session = session,
                            finalUrl = upstreamUrl,
                            rawText = prefetchedPlaylist,
                            allowPrefetch = prewarm
                        )
                    }
                }
            }

            if (session != null &&
                !prefetchedFallbackPlaylist.isNullOrBlank() &&
                prefetchedFallbackPlaylist.contains("#EXTM3U") &&
                session.fallbackSegUrls.isEmpty() &&
                session.segUrls.isNotEmpty()
            ) {
                val fbUrl = fallbackUrl ?: upstreamUrl
                val fbSegs = parseMediaSegmentUrls(prefetchedFallbackPlaylist, fbUrl.toHttpUrlOrNull())
                if (fbSegs.size == session.segUrls.size) {
                    session.fallbackSegUrls = fbSegs
                    session.fallbackLookupAttempted = true
                }
            }

            if (prewarm && session != null) {
                prefetchPool.execute {
                    if (session.rewrittenPlaylist == null) {
                        loadAndRewritePlaylist(session, prefetchLimit = Int.MAX_VALUE)
                    } else if (session.segUrls.isNotEmpty()) {
                        val initLimit = if (session.avgSegBytes.get() <= 0L) 1 else 2
                        triggerPrefetch(session, -1, maxToSchedule = initLimit)
                    }
                }
            }
            "http://127.0.0.1:$port/p/$sid/index.m3u8"
        } catch (_: Exception) {
            upstreamUrl
        }
    }

    private fun ensureClients(baseClient: OkHttpClient) {
        if (metaClient != null && streamClient != null) return
        synchronized(this) {
            if (metaClient == null) {
                metaClient = DohDns.buildOptimizedClient(
                    baseClient,
                    connectTimeoutSec = 3L,
                    readTimeoutSec = 7L,
                    maxRequestsPerHost = 12
                ).newBuilder()
                    .callTimeout(9, TimeUnit.SECONDS)
                    .build()
            }
            if (streamClient == null) {
                streamClient = DohDns.buildOptimizedClient(
                    baseClient,
                    connectTimeoutSec = 4L,
                    readTimeoutSec = 20L,
                    maxRequestsPerHost = 12
                ).newBuilder()
                    .callTimeout(0, TimeUnit.MILLISECONDS)
                    .build()
            }
        }
    }

    private fun ensureStarted() {
        if (started.get() && serverSocket?.isClosed == false) return
        synchronized(this) {
            if (started.get() && serverSocket?.isClosed == false) return
            val ss = ServerSocket(0, 64, InetAddress.getByName("127.0.0.1"))
            serverSocket = ss
            listenPort = ss.localPort
            started.set(true)
            Thread({
                while (!ss.isClosed) {
                    try {
                        val client = ss.accept()
                        socketPool.execute { handleClient(client) }
                    } catch (_: IOException) {
                        if (ss.isClosed) break
                    } catch (_: Exception) {
                    }
                }
            }, "hls-proxy-accept").apply {
                isDaemon = true
                start()
            }
        }
    }

    private fun registerSession(
        upstreamUrl: String,
        headers: Map<String, String>,
        fallbackUrl: String? = null,
        fallbackHeaders: Map<String, String> = emptyMap()
    ): Int {
        val headerSig = headers.entries.sortedBy { it.key.lowercase() }
            .joinToString("&") { "${it.key.lowercase()}=${it.value}" }
        val fbHeaderSig = if (!fallbackUrl.isNullOrBlank()) {
            fallbackHeaders.entries.sortedBy { it.key.lowercase() }
                .joinToString("&") { "${it.key.lowercase()}=${it.value}" }
        } else {
            ""
        }
        val key = "$upstreamUrl|${fallbackUrl.orEmpty()}|$headerSig|$fbHeaderSig"

        synchronized(sessionOrder) {
            val now = System.currentTimeMillis()
            val idleCutoff = now - SESSION_IDLE_MS
            for (existingId in sessionOrder) {
                val existing = sessions[existingId]
                if (existing != null && existing.key == key) {
                    existing.lastAccessAt = now
                    sessionOrder.remove(existingId)
                    sessionOrder.addLast(existingId)
                    return existingId
                }
            }
            val sid = sessionSeq.getAndIncrement()
            sessions[sid] = PlaylistSession(
                id = sid,
                upstreamUrl = upstreamUrl,
                headers = headers,
                fallbackUpstreamUrl = fallbackUrl,
                fallbackHeaders = fallbackHeaders,
                key = key
            )
            sessionOrder.addLast(sid)
            while (sessionOrder.size > MAX_SESSIONS) {
                val oldId = sessionOrder.pollFirst() ?: break
                sessions.remove(oldId)?.clearAll()
            }
            // Dọn các session nhàn rỗi quá 2 giờ để giữ RAM gọn nhẹ khi mở TV lâu ngày
            val iter = sessionOrder.iterator()
            while (iter.hasNext()) {
                val id = iter.next()
                if (id == sid) continue
                val s = sessions[id]
                if (s != null && s.lastAccessAt < idleCutoff) {
                    iter.remove()
                    sessions.remove(id)?.clearAll()
                }
            }
            return sid
        }
    }

    private fun handleClient(socket: Socket) {
        try {
            socket.soTimeout = 30_000
            socket.tcpNoDelay = true
            runCatching { socket.sendBufferSize = 256 * 1024 }
            val reader = BufferedReader(InputStreamReader(socket.getInputStream(), Charsets.US_ASCII))
            val requestLine = reader.readLine() ?: return
            val parts = requestLine.split(' ')
            if (parts.size < 2) return
            val method = parts[0].uppercase()
            val path = parts[1].substringBefore('?')

            var rangeHeader: String? = null
            while (true) {
                val line = reader.readLine() ?: break
                if (line.isEmpty()) break
                if (line.startsWith("Range:", ignoreCase = true)) {
                    rangeHeader = line.substringAfter(':').trim()
                }
            }

            if (method != "GET" && method != "HEAD") {
                writeError(socket, 405, "Method Not Allowed")
                return
            }

            val isHead = method == "HEAD"
            try {
                when {
                    path.startsWith("/p/") -> servePlaylist(socket, path, rangeHeader, isHead)
                    path.startsWith("/s/") -> serveSegment(socket, path, rangeHeader, isHead)
                    path.startsWith("/u/") -> serveAux(socket, path, rangeHeader, isHead)
                    else -> writeError(socket, 404, "Not Found")
                }
            } catch (_: Throwable) {
                runCatching { writeError(socket, 500, "Internal Proxy Error") }
            }
        } catch (_: Exception) {
        } finally {
            runCatching { socket.close() }
        }
    }

    private fun seedPlaylistLocked(
        session: PlaylistSession,
        finalUrl: String,
        rawText: String,
        allowPrefetch: Boolean = true
    ): ByteArray {
        val prevUrls = session.segUrls
        val rewritten = rewritePlaylist(session, rawText, finalUrl, allowPrefetch)
        if (!session.isVod && !session.isMaster && prevUrls.isNotEmpty() && prevUrls != session.segUrls) {
            session.clearAll()
        }
        val bytes = rewritten.toByteArray(Charsets.UTF_8)
        if (session.isVod || session.isMaster) {
            session.rewrittenPlaylist = bytes
        }
        return bytes
    }

    private fun fetchPlaylistWithRetry(url: String, headers: Map<String, String>): FetchResult? {
        var fetched: FetchResult? = null
        val backoffs = longArrayOf(200L)
        for (attempt in 0..backoffs.size) {
            val res = fetchRawBytes(url, headers)
            fetched = res
            if (res.bytes != null) {
                val txt = res.bytes.toString(Charsets.UTF_8)
                if (txt.contains("#EXTM3U")) return res
            }
            if (res.permanentError) break
            if (attempt < backoffs.size) runCatching { Thread.sleep(backoffs[attempt]) }
        }
        return fetched
    }

    private fun loadAndRewritePlaylist(session: PlaylistSession, prefetchLimit: Int = Int.MAX_VALUE): ByteArray? {
        val allowPrefetch = prefetchLimit > 0
        session.rewrittenPlaylist?.let { cached ->
            if (session.isVod || session.isMaster) {
                if (session.segUrls.isNotEmpty() && allowPrefetch && session.highestServedIdx < 0) {
                    val initLimit = if (session.avgSegBytes.get() <= 0L) 1 else minOf(prefetchLimit, 2)
                    triggerPrefetch(session, -1, initLimit)
                }
                return cached
            }
        }
        val outBytes = synchronized(session.playlistLock) {
            session.rewrittenPlaylist?.let { cached ->
                if (session.isVod || session.isMaster) return@synchronized cached
            }
            var finalResult = fetchPlaylistWithRetry(session.upstreamUrl, session.headers)
            var rawText = finalResult?.bytes?.toString(Charsets.UTF_8)
            if ((rawText == null || !rawText.contains("#EXTM3U")) && !session.fallbackUpstreamUrl.isNullOrBlank()) {
                val fbRes = fetchPlaylistWithRetry(session.fallbackUpstreamUrl, session.fallbackHeaders)
                val fbText = fbRes?.bytes?.toString(Charsets.UTF_8)
                if (fbRes != null && fbText != null && fbText.contains("#EXTM3U")) {
                    session.activePrimaryHeaders = session.fallbackHeaders
                    session.usingFallbackPlaylist = true
                    finalResult = fbRes
                    rawText = fbText
                }
            }
            if (finalResult == null || rawText == null || !rawText.contains("#EXTM3U")) {
                return null
            }
            seedPlaylistLocked(session, finalResult.finalUrl, rawText, allowPrefetch)
        }
        if (session.segUrls.isNotEmpty() && allowPrefetch && session.highestServedIdx < 0) {
            val initLimit = if (session.avgSegBytes.get() <= 0L) 1 else minOf(prefetchLimit, 2)
            triggerPrefetch(session, -1, initLimit)
        }
        return outBytes
    }

    private fun servePlaylist(socket: Socket, path: String, rangeHeader: String?, isHead: Boolean) {
        // /p/<sid>/index.m3u8
        val sid = path.removePrefix("/p/").substringBefore('/').toIntOrNull()
        val session = sid?.let { sessions[it] } ?: run {
            writeError(socket, 404, "Session Not Found")
            return
        }
        session.lastAccessAt = System.currentTimeMillis()

        val body = loadAndRewritePlaylist(session) ?: run {
            writeError(socket, 502, "Upstream Playlist Error")
            return
        }
        writeBytes(socket, body, 0, "application/vnd.apple.mpegurl; charset=utf-8", rangeHeader, isHead)
    }

    private fun serveSegment(socket: Socket, path: String, rangeHeader: String?, isHead: Boolean) {
        // /s/<sid>/<idx>.ts
        val rest = path.removePrefix("/s/")
        val sid = rest.substringBefore('/').toIntOrNull()
        val idx = rest.substringAfter('/').substringBefore('.').toIntOrNull()
        val session = sid?.let { sessions[it] }
        if (session == null || idx == null || idx !in session.segUrls.indices) {
            writeError(socket, 404, "Segment Not Found")
            return
        }
        session.lastAccessAt = System.currentTimeMillis()
        if (idx > session.highestServedIdx) session.highestServedIdx = idx
        session.segCache[idx]?.let { cached ->
            triggerPrefetch(session, idx)
            writeBytes(socket, cached.data, cached.offset, "video/mp2t", rangeHeader, isHead)
            return
        }

        val isCacheOrFlightHit = session.inFlight.containsKey(idx)
        if (!isCacheOrFlightHit) {
            trimSessionState(session, idx, lookaheadFor(session))
        }

        val isZeroStartRange = rangeHeader != null && rangeHeader.equals("bytes=0-", ignoreCase = true)
        val canStream = !isHead && (rangeHeader == null || isZeroStartRange)

        // 2. Đường phát tuần tự bình thường -> phát trực tiếp theo từng chunk ngay khi header hợp lệ
        if (canStream) {
            val out = BufferedOutputStream(socket.getOutputStream(), 64 * 1024)
            var pending = session.inFlight[idx]
            if (pending == null) {
                val created = PendingSegment()
                val existing = session.inFlight.putIfAbsent(idx, created)
                if (existing != null) {
                    pending = existing
                } else {
                    pending = created
                    urgentStreamPool.execute {
                        try {
                            streamOrDownloadSegment(session, idx, created, isUrgent = true)
                        } catch (_: Throwable) {
                            created.finishFailure()
                        } finally {
                            session.inFlight.remove(idx, created)
                        }
                    }
                }
            }

            if (pending.headerReady && pending.headerOk) {
                triggerPrefetch(session, idx)
            }

            if (pending.streamTo(out, sendRange206Zero = isZeroStartRange) { triggerPrefetch(session, idx) }) {
                triggerPrefetch(session, idx)
                return
            }

            // Nếu đang dở cache (hoặc race vừa xong lúc đợi) kiểm tra lại cache rồi mới retry urgent 1 lần
            session.segCache[idx]?.let { cached ->
                triggerPrefetch(session, idx)
                writeBytes(socket, cached.data, cached.offset, "video/mp2t", rangeHeader, isHead)
                return
            }
            if (!pending.permanentFailure.get()) {
                val retryPending = PendingSegment()
                val registerRetry = pending.activeReaders.get() == 0
                val prevRetry = if (registerRetry) {
                    pending.cancel()
                    runCatching { Thread.sleep(150L) }
                    val replaced = session.inFlight.replace(idx, pending, retryPending)
                    if (replaced) null else session.inFlight.putIfAbsent(idx, retryPending)
                } else {
                    null
                }
                val targetPending = prevRetry ?: retryPending
                if (prevRetry == null) {
                    urgentStreamPool.execute {
                        try {
                            streamOrDownloadSegment(session, idx, retryPending, isUrgent = true)
                        } catch (_: Throwable) {
                            retryPending.finishFailure()
                        } finally {
                            if (registerRetry) session.inFlight.remove(idx, retryPending)
                        }
                    }
                }
                if (targetPending.streamTo(out, sendRange206Zero = isZeroStartRange) { triggerPrefetch(session, idx) }) {
                    triggerPrefetch(session, idx)
                    return
                }
            }
            writeError(socket, 502, "Segment Fetch Failed")
            return
        }

        // 3. HEAD hoặc Byte-Range khác 0- -> phát thẳng dạng stream (hỗ trợ cả segment 4K > 8MB, không buffer hết vào RAM)
        triggerPrefetch(session, idx)
        streamRangeOrHeadSegment(socket, session, idx, rangeHeader, isHead)
    }

    private fun serveAux(socket: Socket, path: String, rangeHeader: String?, isHead: Boolean) {
        // /u/<sid>/<auxIdx>
        val rest = path.removePrefix("/u/")
        val sid = rest.substringBefore('/').toIntOrNull()
        val idx = rest.substringAfter('/').toIntOrNull()
        val session = sid?.let { sessions[it] }
        if (session == null || idx == null || idx !in session.auxUrls.indices) {
            writeError(socket, 404, "Aux Not Found")
            return
        }
        val cached = session.auxCache[idx]
        val body = if (cached != null) {
            cached
        } else {
            val fetched = fetchRawBytes(session.auxUrls[idx], session.activePrimaryHeaders)
            val bytes = fetched.bytes ?: run {
                writeError(socket, 502, "Aux Fetch Failed")
                return
            }
            if (bytes.size <= MAX_AUX_CACHE_BYTES) {
                session.auxCache[idx] = bytes
            }
            bytes
        }
        writeBytes(socket, body, 0, "application/octet-stream", rangeHeader, isHead)
    }

    private fun rewritePlaylist(
        session: PlaylistSession,
        rawText: String,
        finalUrl: String,
        allowPrefetch: Boolean = true
    ): String {
        val baseUrl = finalUrl.toHttpUrlOrNull()
        val lines = rawText.lines()
        val port = listenPort

        // 1. Master playlist (#EXT-X-STREAM-INF)
        if (rawText.contains("#EXT-X-STREAM-INF")) {
            session.isVod = false
            session.isMaster = true
            val out = ArrayList<String>(lines.size)
            val variantSids = ArrayList<Int>()
            var expectVariantUri = false
            var pendingBandwidth = 0L
            var bestVariantSid = -1
            var bestBandwidth = -1L
            for (rawLine in lines) {
                val line = rawLine.trim()
                if (line.isEmpty()) continue
                if (line.startsWith("#EXT-X-MEDIA:") && line.contains("URI=\"")) {
                    val replaced = keyOrMapUriRegex.replace(line) { m ->
                        val abs = resolveUri(baseUrl, m.groupValues[1])
                        val childSid = registerSession(abs, session.activePrimaryHeaders)
                        session.childSessionIds.add(childSid)
                        "URI=\"http://127.0.0.1:$port/p/$childSid/index.m3u8\""
                    }
                    out.add(replaced)
                    continue
                }
                if (line.startsWith("#EXT-X-STREAM-INF")) {
                    expectVariantUri = true
                    pendingBandwidth = Regex("""BANDWIDTH=(\d+)""").find(line)?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                    out.add(line)
                    continue
                }
                if (expectVariantUri && !line.startsWith("#")) {
                    expectVariantUri = false
                    val abs = resolveUri(baseUrl, line)
                    val childSid = registerSession(abs, session.activePrimaryHeaders)
                    session.childSessionIds.add(childSid)
                    variantSids.add(childSid)
                    if (bestVariantSid == -1 || pendingBandwidth > bestBandwidth) {
                        bestVariantSid = childSid
                        bestBandwidth = pendingBandwidth
                    }
                    out.add("http://127.0.0.1:$port/p/$childSid/index.m3u8")
                    continue
                }
                out.add(line)
            }
            // Chỉ làm ấm playlist con khi phiên đang prewarm, ưu tiên track băng thông cao nhất (4K nếu có)
            if (allowPrefetch && variantSids.isNotEmpty()) {
                val primarySid = if (bestVariantSid != -1) bestVariantSid else variantSids[0]
                val limit = if (variantSids.size == 1) Int.MAX_VALUE else 1
                prefetchPool.execute {
                    sessions[primarySid]?.let { loadAndRewritePlaylist(it, prefetchLimit = limit) }
                }
            }
            return out.joinToString("\n")
        }

        // 2. Media playlist (#EXTINF:)
        return rewriteMediaPlaylist(session, lines, baseUrl)
    }

    private data class SegmentEntry(
        val resolvedUri: String,
        val durationSec: Double,
        val tags: List<String>
    )

    private class MediaSection {
        val segments = ArrayList<SegmentEntry>()
        val postTags = ArrayList<String>()
        var totalDuration = 0.0
    }

    private data class ParsedMediaPlaylist(
        val headerLines: List<String>,
        val survivingSections: List<MediaSection>,
        val hasEndList: Boolean
    )

    private fun parseAndFilterMediaPlaylist(lines: List<String>, baseUrl: HttpUrl?): ParsedMediaPlaylist {
        val headerLines = ArrayList<String>()
        val sections = ArrayList<MediaSection>()
        var currentSection = MediaSection()
        val pendingTags = ArrayList<String>()
        var hasEndList = false
        var startedBody = false

        for (rawLine in lines) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line == "#EXT-X-ENDLIST") {
                hasEndList = true
                continue
            }
            if (!startedBody &&
                !line.startsWith("#EXTINF") &&
                !line.startsWith("#EXT-X-DISCONTINUITY") &&
                !line.startsWith("#EXT-X-KEY") &&
                !line.startsWith("#EXT-X-MAP")
            ) {
                headerLines.add(line)
                continue
            }
            startedBody = true

            if (line.startsWith("#EXT-X-DISCONTINUITY")) {
                if (currentSection.segments.isNotEmpty() || pendingTags.isNotEmpty()) {
                    currentSection.postTags.addAll(pendingTags)
                    pendingTags.clear()
                    sections.add(currentSection)
                    currentSection = MediaSection()
                }
                continue
            }

            if (line.startsWith("#")) {
                pendingTags.add(line)
            } else {
                val abs = resolveUri(baseUrl, line)
                val dur = pendingTags.lastOrNull { it.startsWith("#EXTINF:") }
                    ?.substringAfter("#EXTINF:")
                    ?.substringBefore(',')
                    ?.toDoubleOrNull() ?: 0.0
                currentSection.segments.add(SegmentEntry(abs, dur, pendingTags.toList()))
                currentSection.totalDuration += dur
                pendingTags.clear()
            }
        }
        if (currentSection.segments.isNotEmpty() || pendingTags.isNotEmpty()) {
            currentSection.postTags.addAll(pendingTags)
            sections.add(currentSection)
        }

        return ParsedMediaPlaylist(headerLines, filterAdSections(sections), hasEndList)
    }

    private fun parseMediaSegmentUrls(rawText: String, baseUrl: HttpUrl?): List<String> {
        if (!rawText.contains("#EXTM3U") || rawText.contains("#EXT-X-STREAM-INF")) return emptyList()
        val parsed = parseAndFilterMediaPlaylist(rawText.lines(), baseUrl)
        val out = ArrayList<String>(parsed.survivingSections.sumOf { it.segments.size })
        for (sec in parsed.survivingSections) {
            for (seg in sec.segments) out.add(seg.resolvedUri)
        }
        return out
    }

    private fun rewriteMediaPlaylist(
        session: PlaylistSession,
        lines: List<String>,
        baseUrl: HttpUrl?
    ): String {
        val parsed = parseAndFilterMediaPlaylist(lines, baseUrl)
        val survivingSections = parsed.survivingSections
        val segList = ArrayList<String>()
        val auxList = ArrayList<String>()
        val auxIndexMap = HashMap<String, Int>()
        val port = listenPort
        val out = ArrayList<String>(parsed.headerLines.size + survivingSections.sumOf { it.segments.size * 2 } + 4)
        out.addAll(parsed.headerLines)

        for ((secIdx, section) in survivingSections.withIndex()) {
            if (secIdx > 0) {
                out.add("#EXT-X-DISCONTINUITY")
            }
            for (seg in section.segments) {
                val segIndex = segList.size
                segList.add(seg.resolvedUri)
                for (tag in seg.tags) {
                    out.add(rewriteAuxTagUri(tag, baseUrl, auxList, auxIndexMap, session.id, port))
                }
                out.add("http://127.0.0.1:$port/s/${session.id}/$segIndex.ts")
            }
        }
        if (parsed.hasEndList) {
            out.add("#EXT-X-ENDLIST")
        }

        session.isVod = parsed.hasEndList
        session.isMaster = false
        session.hasEncryption = auxList.isNotEmpty() || rawTextHasKey(survivingSections)
        session.auxUrls = auxList
        session.segUrls = segList
        return out.joinToString("\n")
    }

    private fun rawTextHasKey(sections: List<MediaSection>): Boolean {
        return sections.any { sec ->
            sec.segments.any { seg ->
                seg.tags.any { t ->
                    t.startsWith("#EXT-X-KEY:", ignoreCase = true) &&
                        !t.contains("METHOD=NONE", ignoreCase = true)
                }
            }
        }
    }

    private fun filterAdSections(sections: List<MediaSection>): List<MediaSection> {
        val nonEmpty = sections.filter { it.segments.isNotEmpty() }
        if (nonEmpty.size < 2) return nonEmpty

        // Chỉ cắt các cụm khớp rõ ràng đường dẫn quảng cáo để tránh xóa nhầm đoạn phim thật
        val kept = nonEmpty.filter { sec ->
            !sec.segments.all { adUrlRegex.containsMatchIn(it.resolvedUri) }
        }
        return if (kept.isNotEmpty()) kept else nonEmpty
    }

    private fun rewriteAuxTagUri(
        tag: String,
        baseUrl: HttpUrl?,
        auxList: MutableList<String>,
        auxIndexMap: MutableMap<String, Int>,
        sid: Int,
        port: Int
    ): String {
        if ((!tag.startsWith("#EXT-X-KEY") && !tag.startsWith("#EXT-X-MAP")) ||
            !tag.contains("URI=\"")
        ) {
            return tag
        }
        return keyOrMapUriRegex.replace(tag) { m ->
            val abs = resolveUri(baseUrl, m.groupValues[1])
            val auxIdx = auxIndexMap[abs] ?: auxList.size.also { idx ->
                auxList.add(abs)
                auxIndexMap[abs] = idx
            }
            "URI=\"http://127.0.0.1:$port/u/$sid/$auxIdx\""
        }
    }

    private fun resolveUri(baseUrl: HttpUrl?, uri: String): String {
        val trimmed = uri.trim()
        if (trimmed.startsWith("http://", ignoreCase = true) ||
            trimmed.startsWith("https://", ignoreCase = true)
        ) {
            return trimmed
        }
        return baseUrl?.resolve(trimmed)?.toString() ?: trimmed
    }

    private fun lookaheadFor(session: PlaylistSession): Int {
        val avg = session.avgSegBytes.get()
        return when {
            avg <= 0L -> DEFAULT_MEDIUM_LOOKAHEAD
            avg <= 1_500_000L -> DEFAULT_SMALL_LOOKAHEAD
            avg <= 3_500_000L -> DEFAULT_MEDIUM_LOOKAHEAD
            else -> DEFAULT_LARGE_LOOKAHEAD
        }
    }

    private fun trimSessionState(session: PlaylistSession, currentIdx: Int, lookahead: Int) {
        val keepBehind = if (session.avgSegBytes.get() > 2_000_000L) currentIdx else currentIdx - 1
        for (cachedIdx in session.segCache.keys.toList()) {
            if (cachedIdx < keepBehind) {
                session.segCache.remove(cachedIdx)?.let {
                    totalCachedBytes.addAndGet(-it.data.size.toLong())
                }
            }
        }
        for ((inFlightIdx, pending) in session.inFlight.entries.toList()) {
            if (pending.activeReaders.get() == 0 &&
                (inFlightIdx < currentIdx || inFlightIdx > currentIdx + lookahead + 3)
            ) {
                if (session.inFlight.remove(inFlightIdx, pending)) {
                    pending.cancel()
                }
            }
        }
    }

    private fun triggerPrefetch(
        session: PlaylistSession,
        currentIdx: Int,
        maxToSchedule: Int = Int.MAX_VALUE
    ) {
        val total = session.segUrls.size
        if (total == 0 || maxToSchedule <= 0) return
        val lookahead = lookaheadFor(session)
        trimSessionState(session, currentIdx, lookahead)

        val start = (currentIdx + 1).coerceAtLeast(0)
        val end = minOf(total - 1, start + lookahead - 1)
        var scheduled = 0
        for (idx in start..end) {
            if (scheduled >= maxToSchedule) break
            if (session.segCache.containsKey(idx) || session.inFlight.containsKey(idx)) continue
            if (totalCachedBytes.get() + totalInFlightBytes.get() >= MAX_TOTAL_CACHE_BYTES) {
                val reserve = maxOf(session.avgSegBytes.get(), 1_500_000L)
                ensureCacheBudget(reserve, preferOtherSessionId = session.id)
                if (totalCachedBytes.get() + totalInFlightBytes.get() >= MAX_TOTAL_CACHE_BYTES) break
            }
            scheduleSegmentFetch(session, idx)
            scheduled++
        }
    }

    private fun scheduleSegmentFetch(session: PlaylistSession, idx: Int): PendingSegment {
        session.inFlight[idx]?.let { return it }
        val pending = PendingSegment().apply { isPrefetchOnly = true }
        val prev = session.inFlight.putIfAbsent(idx, pending)
        if (prev != null) return prev

        prefetchPool.execute {
            try {
                if (pending.cancelled.get()) {
                    pending.finishFailure()
                    return@execute
                }
                streamOrDownloadSegment(session, idx, pending, isUrgent = false)
            } catch (_: Throwable) {
                pending.finishFailure()
            } finally {
                session.inFlight.remove(idx, pending)
            }
        }
        return pending
    }

    private data class ParsedRange(val start: Long?, val end: Long?, val suffix: Long?)

    private data class PrefixScan(
        val bytes: ByteArray,
        val length: Int,
        val offset: Int,
        val dummyImage: Boolean,
        val textError: Boolean
    )

    private fun parseRangeRequest(rangeHeader: String?): ParsedRange? {
        if (rangeHeader.isNullOrBlank() || !rangeHeader.startsWith("bytes=", ignoreCase = true)) {
            return null
        }
        val spec = rangeHeader.substringAfter('=').substringBefore(',').trim()
        if (!spec.contains('-')) return null
        val startStr = spec.substringBefore('-').trim()
        val endStr = spec.substringAfter('-', "").trim()
        return if (startStr.isEmpty()) {
            val suffix = endStr.toLongOrNull()?.takeIf { it > 0L } ?: return null
            ParsedRange(start = null, end = null, suffix = suffix)
        } else {
            val start = startStr.toLongOrNull()?.takeIf { it >= 0L } ?: return null
            val end = if (endStr.isEmpty()) {
                null
            } else {
                endStr.toLongOrNull()?.takeIf { it >= start } ?: return ParsedRange(-1L, -1L, null)
            }
            ParsedRange(start = start, end = end, suffix = null)
        }
    }

    private fun resolveRangeBounds(req: ParsedRange, total: Long): Pair<Long, Long>? {
        if (req.start == -1L) return -1L to -1L
        if (total <= 0L) {
            return if (req.start != null) req.start to (req.end ?: -1L) else null
        }
        return if (req.suffix != null) {
            val s = (total - req.suffix).coerceAtLeast(0L)
            s to (total - 1L)
        } else {
            val s = req.start ?: return null
            val e = (req.end ?: (total - 1L)).coerceAtMost(total - 1L)
            if (s !in 0L until total || e < s) -1L to -1L else s to e
        }
    }

    private fun parseUpstreamTotalLength(resp: okhttp3.Response, contentLen: Long): Long {
        val crTotal = resp.header("Content-Range")
            ?.substringAfter('/', "")
            ?.trim()
            ?.takeIf { it.isNotEmpty() && it != "*" }
            ?.toLongOrNull()
        if (crTotal != null && crTotal >= 0L) return crTotal
        return if (resp.code == 206) -1L else contentLen
    }

    private fun readPrefixScan(
        session: PlaylistSession,
        bodyStream: java.io.InputStream,
        upstreamLen: Long
    ): PrefixScan {
        val firstBuf = ByteArray(4096)
        var prefixLen = 0
        while (prefixLen < 512) {
            val n = bodyStream.read(firstBuf, prefixLen, firstBuf.size - prefixLen)
            if (n < 0) break
            prefixLen += n
            val isRawTs = prefixLen >= 4 && firstBuf[0] == 0x47.toByte() && !hasImageHeader(firstBuf, prefixLen)
            if ((prefixLen >= 64 || isRawTs) && !hasImageHeader(firstBuf, prefixLen)) break
        }
        if (prefixLen <= 0) {
            return PrefixScan(firstBuf, 0, 0, dummyImage = false, textError = false)
        }

        val prefixBytes: ByteArray
        var offset = 0
        val rawTsSyncAtZeroEarly = isTsSyncAt(firstBuf, prefixLen, 0)
        if (!rawTsSyncAtZeroEarly && hasImageHeader(firstBuf, prefixLen)) {
            offset = findMediaOffset(firstBuf, prefixLen)
            if (offset > 0) {
                prefixBytes = firstBuf
            } else {
                val cap = ByteArray(65536)
                System.arraycopy(firstBuf, 0, cap, 0, prefixLen)
                var totalPrefix = prefixLen
                var nextCheck = maxOf(1024, totalPrefix)
                while (totalPrefix < cap.size) {
                    val n = bodyStream.read(cap, totalPrefix, minOf(8192, cap.size - totalPrefix))
                    if (n < 0) break
                    totalPrefix += n
                    if (totalPrefix >= nextCheck) {
                        offset = findMediaOffset(cap, totalPrefix)
                        if (offset > 0) break
                        nextCheck = totalPrefix + 8192
                    }
                }
                if (offset == 0) offset = findMediaOffset(cap, totalPrefix)
                prefixBytes = cap
                prefixLen = totalPrefix
            }
        } else {
            prefixBytes = firstBuf
        }

        val rawTsSyncAtZero = offset == 0 && isTsSyncAt(prefixBytes, prefixLen, 0)
        val isImg = !rawTsSyncAtZero && hasImageHeader(prefixBytes, prefixLen)
        val dummyImage = offset == 0 && isImg &&
            (!session.hasEncryption || prefixLen < 16384 || (upstreamLen in 1L..32768L))
        val textError = isTextErrorPayload(prefixBytes, prefixLen, offset)
        return PrefixScan(prefixBytes, prefixLen, offset, dummyImage, textError)
    }

    private fun write416(socket: Socket, totalLen: Long) {
        val hdr = "HTTP/1.1 416 Range Not Satisfiable\r\n" +
            "Content-Range: bytes */${maxOf(totalLen, 0L)}\r\n" +
            "Connection: close\r\n\r\n"
        socket.getOutputStream().write(hdr.toByteArray(Charsets.US_ASCII))
        socket.getOutputStream().flush()
    }

    private fun writeRangeOrOkHeader(
        out: BufferedOutputStream,
        payloadLen: Long,
        start: Long,
        actualLen: Long,
        useChunked: Boolean,
        isPartial: Boolean
    ) {
        val hdr = if (isPartial && actualLen >= 0L && payloadLen > 0L) {
            "HTTP/1.1 206 Partial Content\r\n" +
                "Content-Type: video/mp2t\r\n" +
                "Content-Length: $actualLen\r\n" +
                "Content-Range: bytes $start-${start + actualLen - 1L}/$payloadLen\r\n" +
                "Accept-Ranges: bytes\r\n" +
                "Cache-Control: no-store\r\n" +
                "Connection: close\r\n\r\n"
        } else {
            buildString {
                append("HTTP/1.1 200 OK\r\n")
                append("Content-Type: video/mp2t\r\n")
                if (useChunked) {
                    append("Transfer-Encoding: chunked\r\n")
                } else if (actualLen >= 0L) {
                    append("Content-Length: ").append(actualLen).append("\r\n")
                    append("Accept-Ranges: bytes\r\n")
                }
                append("Cache-Control: no-store\r\n")
                append("Connection: close\r\n\r\n")
            }
        }
        out.write(hdr.toByteArray(Charsets.US_ASCII))
    }

    private fun probePrefixAndLength(
        client: OkHttpClient,
        session: PlaylistSession,
        url: String,
        headers: Map<String, String>
    ): Triple<Int, Long, AttemptOutcome> {
        val ranges = arrayOf("bytes=0-4095", "bytes=0-65535")
        var lastOffset = 0
        var lastTotal = -1L
        for ((step, rangeSpec) in ranges.withIndex()) {
            val reqBuilder = Request.Builder().url(url).header("Range", rangeSpec)
            for ((k, v) in headers) {
                if (v.isNotEmpty()) reqBuilder.header(k, v)
            }
            client.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) {
                    val code = resp.code
                    val isPerm = code == 401 || code == 403 || code == 404 || code == 410
                    return Triple(0, -1L, if (isPerm) AttemptOutcome.PERMANENT_BEFORE_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER)
                }
                val body = resp.body ?: return Triple(0, -1L, AttemptOutcome.TRANSIENT_BEFORE_HEADER)
                val upstreamTotal = parseUpstreamTotalLength(resp, body.contentLength())
                val scan = readPrefixScan(session, body.byteStream(), upstreamTotal)
                if (scan.length <= 0) return Triple(0, -1L, AttemptOutcome.TRANSIENT_BEFORE_HEADER)
                // Header ảnh giả có thể dài hơn 4KB: thử mở rộng lên 64KB trước khi kết luận ảnh rỗng
                if (step == 0 && resp.code == 206 && scan.offset == 0 && scan.length >= 4096 &&
                    hasImageHeader(scan.bytes, scan.length)
                ) {
                    return@use
                }
                if (scan.dummyImage || scan.textError) {
                    val outcome = if (scan.dummyImage && scan.length < 1024) {
                        AttemptOutcome.PERMANENT_BEFORE_HEADER
                    } else {
                        AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    }
                    return Triple(0, -1L, outcome)
                }
                lastOffset = scan.offset
                lastTotal = upstreamTotal
            }
            if (lastTotal >= 0L || step == 1) break
        }
        if (lastTotal < 0L) {
            val headBuilder = Request.Builder().url(url).head()
            for ((k, v) in headers) {
                if (v.isNotEmpty()) headBuilder.header(k, v)
            }
            runCatching {
                client.newCall(headBuilder.build()).execute().use { resp ->
                    if (resp.isSuccessful) {
                        resp.header("Content-Length")?.trim()?.toLongOrNull()?.let { lastTotal = it }
                    }
                }
            }
        }
        return Triple(lastOffset, lastTotal, AttemptOutcome.SUCCESS)
    }

    private fun streamRangeOrHeadSegment(
        socket: Socket,
        session: PlaylistSession,
        idx: Int,
        rangeHeader: String?,
        isHead: Boolean
    ) {
        val primaryUrl = session.segUrls.getOrNull(idx) ?: run {
            writeError(socket, 404, "Segment Not Found")
            return
        }
        val reqRange = parseRangeRequest(rangeHeader)
        if (!isHead && reqRange == null) {
            writeError(socket, 400, "Invalid Range")
            return
        }
        val canUseMirror = !session.usingFallbackPlaylist && !session.fallbackUpstreamUrl.isNullOrBlank()
        val useFallbackFirst = canUseMirror && session.preferFallback.get()
        val existingFbUrl = if (useFallbackFirst) ensureFallbackSegUrls(session).getOrNull(idx) else null

        val firstUrl: String
        val firstHeaders: Map<String, String>
        val firstIsPrimary: Boolean
        if (useFallbackFirst && existingFbUrl != null) {
            firstUrl = existingFbUrl
            firstHeaders = session.fallbackHeaders
            firstIsPrimary = false
        } else {
            firstUrl = primaryUrl
            firstHeaders = session.activePrimaryHeaders
            firstIsPrimary = true
        }

        val firstOutcome = attemptRangeOrHeadUrl(socket, session, firstUrl, firstHeaders, reqRange, isHead)
        if (firstOutcome == AttemptOutcome.SUCCESS) {
            if (firstIsPrimary) session.consecutivePrimaryFailures.set(0)
            return
        }
        if (firstOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return

        var firstTransient = firstOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
        var secondUrl: String? = null
        var secondHeaders: Map<String, String> = emptyMap()
        var secondTransient = false

        if (canUseMirror) {
            if (firstIsPrimary) {
                val fbUrl = ensureFallbackSegUrls(session).getOrNull(idx)
                if (fbUrl != null) {
                    secondUrl = fbUrl
                    secondHeaders = session.fallbackHeaders
                    val fbOutcome = attemptRangeOrHeadUrl(socket, session, fbUrl, session.fallbackHeaders, reqRange, isHead)
                    if (fbOutcome == AttemptOutcome.SUCCESS) {
                        if (firstOutcome == AttemptOutcome.PERMANENT_BEFORE_HEADER ||
                            session.consecutivePrimaryFailures.incrementAndGet() >= FALLBACK_AFTER_FAILS
                        ) {
                            session.preferFallback.set(true)
                        }
                        return
                    }
                    if (fbOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                    secondTransient = fbOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
                }
            } else {
                secondUrl = primaryUrl
                secondHeaders = session.activePrimaryHeaders
                val primaryOutcome = attemptRangeOrHeadUrl(socket, session, primaryUrl, session.activePrimaryHeaders, reqRange, isHead)
                if (primaryOutcome == AttemptOutcome.SUCCESS) {
                    session.consecutivePrimaryFailures.set(0)
                    session.preferFallback.set(false)
                    return
                }
                if (primaryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                secondTransient = primaryOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
            }
        }

        if (firstTransient || secondTransient) {
            runCatching { Thread.sleep(200L) }
            val retryUrl = if (firstTransient) firstUrl else secondUrl
            val retryHeaders = if (firstTransient) firstHeaders else secondHeaders
            if (retryUrl != null) {
                val retryOutcome = attemptRangeOrHeadUrl(socket, session, retryUrl, retryHeaders, reqRange, isHead)
                if (retryOutcome == AttemptOutcome.SUCCESS || retryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) {
                    if (retryOutcome == AttemptOutcome.SUCCESS) {
                        val hitPrimary = (firstTransient && firstIsPrimary) || (!firstTransient && !firstIsPrimary)
                        if (hitPrimary) {
                            session.consecutivePrimaryFailures.set(0)
                            session.preferFallback.set(false)
                        } else if (firstIsPrimary && session.consecutivePrimaryFailures.incrementAndGet() >= FALLBACK_AFTER_FAILS) {
                            session.preferFallback.set(true)
                        }
                    }
                    return
                }
            }
        }
        writeError(socket, 502, "Segment Fetch Failed")
    }

    private fun attemptRangeOrHeadUrl(
        socket: Socket,
        session: PlaylistSession,
        url: String,
        headers: Map<String, String>,
        reqRange: ParsedRange?,
        isHead: Boolean
    ): AttemptOutcome {
        val client = streamClient ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
        val health = hostHealthFor(url)
        health?.acquireUrgent()
        var headerSent = false
        try {
            if (isHead) {
                if (reqRange?.start == -1L) {
                    write416(socket, 0L)
                    return AttemptOutcome.SUCCESS
                }
                val (offset, upstreamTotal, outcome) = probePrefixAndLength(client, session, url, headers)
                if (outcome != AttemptOutcome.SUCCESS) return outcome
                val payloadLen = if (upstreamTotal >= offset.toLong()) upstreamTotal - offset.toLong() else -1L
                val out = BufferedOutputStream(socket.getOutputStream(), 4096)
                if (reqRange != null && payloadLen >= 0L) {
                    val bounds = resolveRangeBounds(reqRange, payloadLen) ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    if (bounds.first == -1L) {
                        write416(socket, payloadLen)
                        return AttemptOutcome.SUCCESS
                    }
                    val actualLen = bounds.second - bounds.first + 1L
                    writeRangeOrOkHeader(out, payloadLen, bounds.first, actualLen, useChunked = false, isPartial = true)
                } else {
                    writeRangeOrOkHeader(out, payloadLen, 0L, payloadLen, useChunked = false, isPartial = false)
                }
                headerSent = true
                out.flush()
                health?.clearPenalty()
                return AttemptOutcome.SUCCESS
            }

            val range = reqRange ?: return AttemptOutcome.PERMANENT_BEFORE_HEADER
            if (range.start == -1L) {
                write416(socket, 0L)
                return AttemptOutcome.SUCCESS
            }

            val crlf = "\r\n".toByteArray(Charsets.US_ASCII)
            val endChunk = "0\r\n\r\n".toByteArray(Charsets.US_ASCII)
            val readBuf = ByteArray(STREAM_READ_BUF_BYTES)

            // dải bytes=0-E -> mở thẳng GET, bóc header ảnh giả rồi dừng đúng byte E (không cần probe thêm)
            if (range.start == 0L) {
                val reqBuilder = Request.Builder().url(url)
                if (range.end != null) {
                    reqBuilder.header("Range", "bytes=0-${range.end + 65536L}")
                }
                for ((k, v) in headers) {
                    if (v.isNotEmpty()) reqBuilder.header(k, v)
                }
                client.newCall(reqBuilder.build()).execute().use { resp ->
                    if (!resp.isSuccessful) {
                        val code = resp.code
                        if (code == 429 || code == 503 || code == 502) health?.penalize()
                        val isPerm = code == 401 || code == 403 || code == 404 || code == 410
                        return if (isPerm) AttemptOutcome.PERMANENT_BEFORE_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    }
                    val body = resp.body ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    val bodyStream = body.byteStream()
                    val upstreamTotal = parseUpstreamTotalLength(resp, body.contentLength())
                    val scan = readPrefixScan(session, bodyStream, upstreamTotal)
                    if (scan.length <= 0) return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    if (scan.dummyImage || scan.textError) {
                        return if (scan.dummyImage && scan.length < 1024) {
                            AttemptOutcome.PERMANENT_BEFORE_HEADER
                        } else {
                            AttemptOutcome.TRANSIENT_BEFORE_HEADER
                        }
                    }
                    val payloadLen = if (upstreamTotal >= scan.offset.toLong()) upstreamTotal - scan.offset.toLong() else -1L
                    val bounds = resolveRangeBounds(range, payloadLen) ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    if (bounds.first == -1L) {
                        write416(socket, payloadLen)
                        return AttemptOutcome.SUCCESS
                    }
                    val wantLen = if (bounds.second >= 0L) bounds.second + 1L else -1L
                    val isPartial = payloadLen > 0L && wantLen >= 0L
                    val useChunked = wantLen < 0L
                    val out = BufferedOutputStream(socket.getOutputStream(), STREAM_READ_BUF_BYTES)
                    writeRangeOrOkHeader(out, payloadLen, 0L, wantLen, useChunked = useChunked, isPartial = isPartial)
                    headerSent = true

                    var remaining = wantLen
                    var written = 0L
                    val firstAvail = scan.length - scan.offset
                    if (firstAvail > 0) {
                        val take = if (remaining >= 0L) minOf(firstAvail.toLong(), remaining).toInt() else firstAvail
                        if (useChunked) {
                            out.write((take.toString(16) + "\r\n").toByteArray(Charsets.US_ASCII))
                            out.write(scan.bytes, scan.offset, take)
                            out.write(crlf)
                        } else {
                            out.write(scan.bytes, scan.offset, take)
                        }
                        written += take.toLong()
                        if (remaining >= 0L) remaining -= take.toLong()
                    }
                    while (remaining != 0L) {
                        val maxRead = if (remaining > 0L) minOf(readBuf.size.toLong(), remaining).toInt() else readBuf.size
                        val n = bodyStream.read(readBuf, 0, maxRead)
                        if (n < 0) break
                        if (n > 0) {
                            if (useChunked) {
                                out.write((n.toString(16) + "\r\n").toByteArray(Charsets.US_ASCII))
                                out.write(readBuf, 0, n)
                                out.write(crlf)
                            } else {
                                out.write(readBuf, 0, n)
                            }
                            written += n.toLong()
                            if (remaining >= 0L) remaining -= n.toLong()
                        }
                    }
                    if (wantLen > 0L && written < wantLen) {
                        health?.penalize()
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                    if (useChunked) out.write(endChunk)
                    out.flush()
                    health?.clearPenalty()
                    return AttemptOutcome.SUCCESS
                }
            }

            // dải start > 0 hoặc suffix (-N) -> probe offset ảnh giả + tổng dung lượng rồi chuyển tiếp Range sang CDN
            val (offset, upstreamTotal, outcome) = probePrefixAndLength(client, session, url, headers)
            if (outcome != AttemptOutcome.SUCCESS) return outcome
            val payloadLen = if (upstreamTotal >= offset.toLong()) upstreamTotal - offset.toLong() else -1L
            val bounds = resolveRangeBounds(range, payloadLen) ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
            if (bounds.first == -1L) {
                write416(socket, payloadLen)
                return AttemptOutcome.SUCCESS
            }
            val start = bounds.first
            val end = bounds.second
            val upstreamStart = start + offset.toLong()
            val upstreamEnd = if (end >= 0L) end + offset.toLong() else null
            val reqBuilder = Request.Builder()
                .url(url)
                .header("Range", "bytes=$upstreamStart-${upstreamEnd ?: ""}")
            for ((k, v) in headers) {
                if (v.isNotEmpty()) reqBuilder.header(k, v)
            }
            client.newCall(reqBuilder.build()).execute().use { resp ->
                if (resp.code == 416) {
                    write416(socket, payloadLen)
                    return AttemptOutcome.SUCCESS
                }
                if (!resp.isSuccessful) {
                    val code = resp.code
                    if (code == 429 || code == 503 || code == 502) health?.penalize()
                    val isPerm = code == 401 || code == 403 || code == 404 || code == 410
                    return if (isPerm) AttemptOutcome.PERMANENT_BEFORE_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER
                }
                val body = resp.body ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                val bodyStream = body.byteStream()
                var skipBytes = if (resp.code == 206) 0L else upstreamStart
                while (skipBytes > 0L) {
                    val n = bodyStream.read(readBuf, 0, minOf(readBuf.size.toLong(), skipBytes).toInt())
                    if (n < 0) return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    skipBytes -= n.toLong()
                }
                val actualLen = if (end >= start && end >= 0L) {
                    end - start + 1L
                } else if (payloadLen > start) {
                    payloadLen - start
                } else {
                    -1L
                }
                val isPartial = actualLen >= 0L && payloadLen > 0L
                val useChunked = actualLen < 0L
                val out = BufferedOutputStream(socket.getOutputStream(), STREAM_READ_BUF_BYTES)
                writeRangeOrOkHeader(out, payloadLen, start, actualLen, useChunked = useChunked, isPartial = isPartial)
                headerSent = true

                var remaining = actualLen
                var written = 0L
                while (remaining != 0L) {
                    val maxRead = if (remaining > 0L) minOf(readBuf.size.toLong(), remaining).toInt() else readBuf.size
                    val n = bodyStream.read(readBuf, 0, maxRead)
                    if (n < 0) break
                    if (n > 0) {
                        if (useChunked) {
                            out.write((n.toString(16) + "\r\n").toByteArray(Charsets.US_ASCII))
                            out.write(readBuf, 0, n)
                            out.write(crlf)
                        } else {
                            out.write(readBuf, 0, n)
                        }
                        written += n.toLong()
                        if (remaining >= 0L) remaining -= n.toLong()
                    }
                }
                if (actualLen > 0L && written < actualLen) {
                    health?.penalize()
                    return AttemptOutcome.FAILED_AFTER_HEADER
                }
                if (useChunked) out.write(endChunk)
                out.flush()
                health?.clearPenalty()
                return AttemptOutcome.SUCCESS
            }
        } catch (_: Exception) {
            health?.penalize()
            return if (headerSent) AttemptOutcome.FAILED_AFTER_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER
        } finally {
            health?.release()
        }
    }

    private fun ensureFallbackSegUrls(session: PlaylistSession): List<String> {
        val fbUrl = session.fallbackUpstreamUrl ?: return emptyList()
        if (fbUrl == session.upstreamUrl || session.segUrls.isEmpty()) return emptyList()
        if (session.fallbackLookupAttempted) return session.fallbackSegUrls

        synchronized(session.fallbackLock) {
            if (session.fallbackLookupAttempted) return session.fallbackSegUrls
            val res = fetchPlaylistWithRetry(fbUrl, session.fallbackHeaders)
            val txt = res?.bytes?.toString(Charsets.UTF_8)
            if (txt != null && txt.contains("#EXTM3U")) {
                session.fallbackLookupAttempted = true
                val parsedUrls = parseMediaSegmentUrls(txt, res.finalUrl.toHttpUrlOrNull())
                if (parsedUrls.size == session.segUrls.size) {
                    session.fallbackSegUrls = parsedUrls
                }
            } else if (res?.permanentError == true) {
                session.fallbackLookupAttempted = true
            }
            return session.fallbackSegUrls
        }
    }

    private fun streamOrDownloadSegment(
        session: PlaylistSession,
        idx: Int,
        pending: PendingSegment,
        isUrgent: Boolean
    ) {
        session.segCache[idx]?.let { cached ->
            pending.markCachedHit(cached)
            return
        }

        val primaryUrl = session.segUrls.getOrNull(idx) ?: run {
            pending.finishFailure(permanent = true)
            return
        }
        val canUseMirror = !session.usingFallbackPlaylist && !session.fallbackUpstreamUrl.isNullOrBlank()
        val useFallbackFirst = canUseMirror && session.preferFallback.get()
        val existingFbUrl = if (useFallbackFirst) ensureFallbackSegUrls(session).getOrNull(idx) else null

        val firstUrl: String
        val firstHeaders: Map<String, String>
        val firstIsPrimary: Boolean
        if (useFallbackFirst && existingFbUrl != null) {
            firstUrl = existingFbUrl
            firstHeaders = session.fallbackHeaders
            firstIsPrimary = false
        } else {
            firstUrl = primaryUrl
            firstHeaders = session.activePrimaryHeaders
            firstIsPrimary = true
        }

        val startedAtMs = System.currentTimeMillis()
        val firstOutcome = attemptStreamUrl(session, idx, firstUrl, firstHeaders, pending, isUrgent)
        if (firstOutcome == AttemptOutcome.SUCCESS) {
            if (firstIsPrimary) session.consecutivePrimaryFailures.set(0)
            return
        }
        if (pending.cancelled.get()) {
            pending.finishFailure()
            return
        }

        var firstTransient = firstOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
        var secondUrl: String? = null
        var secondHeaders: Map<String, String> = emptyMap()
        var secondTransient = false

        // Chuyển đổi qua lại giữa nguồn chính và mirror dự phòng nếu nguồn thử đầu tiên thất bại trước khi gửi header
        if (canUseMirror && firstOutcome != AttemptOutcome.FAILED_AFTER_HEADER) {
            if (firstIsPrimary) {
                val fbUrl = ensureFallbackSegUrls(session).getOrNull(idx)
                if (fbUrl != null && !pending.cancelled.get()) {
                    secondUrl = fbUrl
                    secondHeaders = session.fallbackHeaders
                    val fbOutcome = attemptStreamUrl(session, idx, fbUrl, session.fallbackHeaders, pending, isUrgent)
                    if (fbOutcome == AttemptOutcome.SUCCESS) {
                        if (firstOutcome == AttemptOutcome.PERMANENT_BEFORE_HEADER ||
                            session.consecutivePrimaryFailures.incrementAndGet() >= FALLBACK_AFTER_FAILS
                        ) {
                            session.preferFallback.set(true)
                        }
                        return
                    }
                    if (fbOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                    secondTransient = fbOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
                }
            } else if (!pending.cancelled.get()) {
                secondUrl = primaryUrl
                secondHeaders = session.activePrimaryHeaders
                val primaryOutcome = attemptStreamUrl(session, idx, primaryUrl, session.activePrimaryHeaders, pending, isUrgent)
                if (primaryOutcome == AttemptOutcome.SUCCESS) {
                    session.consecutivePrimaryFailures.set(0)
                    session.preferFallback.set(false)
                    return
                }
                if (primaryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                secondTransient = primaryOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
            }
        }

        // Thử lại tối đa 2 lần (200ms, 500ms) cho lỗi nhanh trước header; bỏ retry nếu đã chờ quá 12s để tránh treo 60s
        val backoffs = longArrayOf(200L, 500L)
        for (delayMs in backoffs) {
            if (pending.cancelled.get() || (!firstTransient && !secondTransient)) break
            if (System.currentTimeMillis() - startedAtMs >= 12_000L) break
            runCatching { Thread.sleep(delayMs) }
            if (pending.cancelled.get()) break
            if (firstTransient) {
                val retryOutcome = attemptStreamUrl(session, idx, firstUrl, firstHeaders, pending, isUrgent)
                if (retryOutcome == AttemptOutcome.SUCCESS) {
                    if (firstIsPrimary) session.consecutivePrimaryFailures.set(0)
                    return
                }
                if (retryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                firstTransient = retryOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
            } else if (secondUrl != null && secondTransient) {
                val retryOutcome = attemptStreamUrl(session, idx, secondUrl!!, secondHeaders, pending, isUrgent)
                if (retryOutcome == AttemptOutcome.SUCCESS) {
                    if (!firstIsPrimary) {
                        session.consecutivePrimaryFailures.set(0)
                        session.preferFallback.set(false)
                    } else if (session.consecutivePrimaryFailures.incrementAndGet() >= FALLBACK_AFTER_FAILS) {
                        session.preferFallback.set(true)
                    }
                    return
                }
                if (retryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                secondTransient = retryOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
            }
        }

        pending.finishFailure(permanent = !firstTransient && !secondTransient)
    }

    private enum class AttemptOutcome {
        SUCCESS,
        TRANSIENT_BEFORE_HEADER,
        PERMANENT_BEFORE_HEADER,
        FAILED_AFTER_HEADER
    }

    private fun attemptStreamUrl(
        session: PlaylistSession,
        idx: Int,
        url: String,
        headers: Map<String, String>,
        pending: PendingSegment,
        isUrgent: Boolean
    ): AttemptOutcome {
        val client = streamClient ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
        val health = hostHealthFor(url)
        if (health != null) {
            if (isUrgent) {
                health.acquireUrgent()
            } else if (!health.acquireForPrefetch(pending)) {
                return AttemptOutcome.TRANSIENT_BEFORE_HEADER
            }
        }

        var headerPublished = false
        var activeCall: Call? = null
        try {
            val reqBuilder = Request.Builder().url(url)
            for ((k, v) in headers) {
                if (v.isNotEmpty()) reqBuilder.header(k, v)
            }
            val call = client.newCall(reqBuilder.build())
            activeCall = call
            pending.activeCall.set(call)
            if (pending.cancelled.get()) {
                call.cancel()
                return AttemptOutcome.TRANSIENT_BEFORE_HEADER
            }

            call.execute().use { resp ->
                if (!resp.isSuccessful) {
                    val code = resp.code
                    if (code == 429 || code == 503 || code == 502) {
                        health?.penalize()
                    }
                    val isPerm = code == 401 || code == 403 || code == 404 || code == 410
                    return if (isPerm) AttemptOutcome.PERMANENT_BEFORE_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER
                }
                val body = resp.body ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                val bodyStream = body.byteStream()
                val upstreamLen = body.contentLength()

                // Đọc phần đầu tối thiểu: dừng sớm khi chắc chắn là luồng TS thuần, hoặc tối đa 64KB nếu có header ảnh giả (PNG/JPG/GIF)
                val scan = readPrefixScan(session, bodyStream, upstreamLen)
                if (scan.length <= 0) return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                if (scan.dummyImage || scan.textError) {
                    return if (scan.dummyImage && scan.length < 1024) {
                        AttemptOutcome.PERMANENT_BEFORE_HEADER
                    } else {
                        AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    }
                }
                val prefixBytes = scan.bytes
                val prefixLen = scan.length
                val offset = scan.offset

                val payloadLen = if (upstreamLen >= offset.toLong()) upstreamLen - offset.toLong() else -1L
                if (payloadLen > 0L) {
                    recordAvgSegBytes(session, payloadLen)
                }
                val firstSlice = if (prefixLen > offset) {
                    prefixBytes.copyOfRange(offset, prefixLen)
                } else {
                    ByteArray(0)
                }
                if (!pending.publishHeader(firstSlice, payloadLen)) {
                    pending.finishFailure()
                    return AttemptOutcome.FAILED_AFTER_HEADER
                }
                headerPublished = true

                var receivedBodyBytes = firstSlice.size.toLong()
                val readBuf = ByteArray(STREAM_READ_BUF_BYTES)
                while (true) {
                    if (pending.cancelled.get()) {
                        pending.finishFailure()
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                    val n = bodyStream.read(readBuf)
                    if (n < 0) break
                    if (n > 0) {
                        receivedBodyBytes += n.toLong()
                        if (!pending.appendChunk(readBuf.copyOf(n))) {
                            pending.finishFailure()
                            return AttemptOutcome.FAILED_AFTER_HEADER
                        }
                    }
                }

                if (payloadLen > 0L && receivedBodyBytes < payloadLen) {
                    health?.penalize()
                    pending.finishFailure()
                    return AttemptOutcome.FAILED_AFTER_HEADER
                }

                if (payloadLen <= 0L && receivedBodyBytes > 0L) {
                    recordAvgSegBytes(session, receivedBodyBytes)
                }
                health?.clearPenalty()
                pending.finishSuccess(session, idx)
                return AttemptOutcome.SUCCESS
            }
        } catch (_: Exception) {
            if (!pending.cancelled.get()) {
                health?.penalize()
            }
            return if (headerPublished) {
                pending.finishFailure()
                AttemptOutcome.FAILED_AFTER_HEADER
            } else {
                AttemptOutcome.TRANSIENT_BEFORE_HEADER
            }
        } finally {
            if (activeCall != null) {
                pending.activeCall.compareAndSet(activeCall, null)
            }
            health?.release()
        }
    }

    private fun recordAvgSegBytes(session: PlaylistSession, sizeBytes: Long) {
        if (sizeBytes <= 0L) return
        val prevAvg = session.avgSegBytes.get()
        val nextAvg = if (prevAvg == 0L) sizeBytes else (prevAvg * 3L + sizeBytes) / 4L
        session.avgSegBytes.set(nextAvg)
    }

    private fun cacheSegment(session: PlaylistSession, idx: Int, data: ByteArray, offset: Int): CachedSegment {
        val entry = CachedSegment(data, offset, System.currentTimeMillis())
        if (data.size.toLong() > MAX_TOTAL_CACHE_BYTES - 2L * 1024L * 1024L) return entry
        ensureCacheBudget(data.size.toLong(), preferOtherSessionId = session.id)
        val prev = session.segCache.put(idx, entry)
        val delta = data.size.toLong() - (prev?.data?.size?.toLong() ?: 0L)
        totalCachedBytes.addAndGet(delta)
        return entry
    }

    private fun ensureCacheBudget(incomingBytes: Long, preferOtherSessionId: Int = -1) {
        if (totalCachedBytes.get() + incomingBytes <= MAX_TOTAL_CACHE_BYTES) return
        val candidates = ArrayList<Triple<PlaylistSession, Int, Long>>()
        for (s in sessions.values) {
            for ((idx, item) in s.segCache) {
                candidates.add(Triple(s, idx, item.cachedAt))
            }
        }
        candidates.sortWith(
            compareBy<Triple<PlaylistSession, Int, Long>> { it.first.id == preferOtherSessionId }
                .thenBy { it.third }
        )
        for ((s, idx, _) in candidates) {
            if (totalCachedBytes.get() + incomingBytes <= MAX_TOTAL_CACHE_BYTES) break
            s.segCache.remove(idx)?.let {
                totalCachedBytes.addAndGet(-it.data.size.toLong())
            }
        }
    }

    private fun isTextErrorPayload(bytes: ByteArray, length: Int = bytes.size, offset: Int = 0): Boolean {
        if (offset >= length) return true
        val sampleLen = minOf(length - offset, 64)
        val prefix = String(bytes, offset, sampleLen, Charsets.US_ASCII).trimStart().lowercase()
        return prefix.startsWith("<!doctype") ||
            prefix.startsWith("<html") ||
            prefix.startsWith("<head") ||
            prefix.startsWith("<?xml") ||
            prefix.startsWith("{\"error") ||
            prefix.startsWith("{\"message") ||
            prefix.startsWith("{\"status")
    }

    private fun hasImageHeader(bytes: ByteArray, length: Int = bytes.size): Boolean {
        if (length < 4) return false
        val b0 = bytes[0].toInt() and 0xFF
        val b1 = bytes[1].toInt() and 0xFF
        val b2 = bytes[2].toInt() and 0xFF
        val b3 = bytes[3].toInt() and 0xFF
        return (b0 == 0x89 && b1 == 0x50 && b2 == 0x4E && b3 == 0x47) || // PNG
            (b0 == 0xFF && b1 == 0xD8 && b2 == 0xFF) || // JPEG
            (b0 == 0x47 && b1 == 0x49 && b2 == 0x46 && b3 == 0x38) || // GIF
            (b0 == 0x52 && b1 == 0x49 && b2 == 0x46 && b3 == 0x46) // RIFF/WebP
    }

    private fun isTsSyncAt(bytes: ByteArray, length: Int, off: Int): Boolean {
        if (off + 188 >= length) return false
        if (bytes[off] != 0x47.toByte() || bytes[off + 188] != 0x47.toByte()) return false
        val ok3 = off + 376 >= length || bytes[off + 376] == 0x47.toByte()
        val ok4 = off + 564 >= length || bytes[off + 564] == 0x47.toByte()
        return ok3 && ok4
    }

    /**
     * Tìm vị trí bắt đầu luồng MPEG-TS thật sau header ảnh giả (PNG/GIF/JPG/WebP) mà không copy mảng byte.
     */
    private fun findMediaOffset(bytes: ByteArray, length: Int = bytes.size): Int {
        if (length < 384 || !hasImageHeader(bytes, length)) return 0

        val limit = minOf(65536, length - 188 - 1)
        for (off in 8..limit) {
            if (isTsSyncAt(bytes, length, off)) {
                return off
            }
        }
        return 0
    }

    private fun fetchRawBytes(url: String, headers: Map<String, String>): FetchResult {
        val client = metaClient ?: streamClient ?: return FetchResult(url, null)
        return try {
            val reqBuilder = Request.Builder().url(url)
            for ((k, v) in headers) {
                if (v.isNotEmpty()) reqBuilder.header(k, v)
            }
            client.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) {
                    val isPerm = resp.code == 401 || resp.code == 403 || resp.code == 404 || resp.code == 410
                    return FetchResult(resp.request.url.toString(), null, permanentError = isPerm)
                }
                val bodyBytes = resp.body?.bytes()?.takeIf { it.isNotEmpty() }
                    ?: return FetchResult(resp.request.url.toString(), null)
                FetchResult(resp.request.url.toString(), bodyBytes)
            }
        } catch (_: Exception) {
            FetchResult(url, null)
        }
    }

    private fun parseRange(rangeHeader: String?, total: Int): Pair<Int, Int>? {
        if (rangeHeader.isNullOrBlank() || !rangeHeader.startsWith("bytes=", ignoreCase = true) || total <= 0) {
            return null
        }
        val spec = rangeHeader.substringAfter('=').substringBefore(',').trim()
        val startStr = spec.substringBefore('-')
        val endStr = spec.substringAfter('-', "")
        return if (startStr.isEmpty()) {
            val suffix = endStr.toIntOrNull()?.coerceAtLeast(1) ?: return null
            val start = (total - suffix).coerceAtLeast(0)
            start to (total - 1)
        } else {
            val start = startStr.toIntOrNull() ?: return null
            val end = endStr.toIntOrNull()?.coerceAtMost(total - 1) ?: (total - 1)
            if (start !in 0 until total || end < start) return -1 to -1
            start to end
        }
    }

    private fun writeBytes(
        socket: Socket,
        bytes: ByteArray,
        offset: Int,
        contentType: String,
        rangeHeader: String?,
        isHead: Boolean
    ) {
        val totalLen = (bytes.size - offset).coerceAtLeast(0)
        val out = BufferedOutputStream(socket.getOutputStream(), minOf(maxOf(totalLen, 4096), 64 * 1024))
        val range = parseRange(rangeHeader, totalLen)
        if (range != null && range.first == -1) {
            val hdr = "HTTP/1.1 416 Range Not Satisfiable\r\n" +
                "Content-Range: bytes */$totalLen\r\n" +
                "Connection: close\r\n\r\n"
            out.write(hdr.toByteArray(Charsets.US_ASCII))
            out.flush()
            return
        }

        if (range != null) {
            val (start, end) = range
            val len = end - start + 1
            val hdr = "HTTP/1.1 206 Partial Content\r\n" +
                "Content-Type: $contentType\r\n" +
                "Content-Length: $len\r\n" +
                "Content-Range: bytes $start-$end/$totalLen\r\n" +
                "Accept-Ranges: bytes\r\n" +
                "Cache-Control: no-store\r\n" +
                "Connection: close\r\n\r\n"
            out.write(hdr.toByteArray(Charsets.US_ASCII))
            if (!isHead) out.write(bytes, offset + start, len)
        } else {
            val hdr = "HTTP/1.1 200 OK\r\n" +
                "Content-Type: $contentType\r\n" +
                "Content-Length: $totalLen\r\n" +
                "Accept-Ranges: bytes\r\n" +
                "Cache-Control: no-store\r\n" +
                "Connection: close\r\n\r\n"
            out.write(hdr.toByteArray(Charsets.US_ASCII))
            if (!isHead && totalLen > 0) out.write(bytes, offset, totalLen)
        }
        out.flush()
    }

    private fun writeError(socket: Socket, code: Int, reason: String) {
        val hdr = "HTTP/1.1 $code $reason\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        socket.getOutputStream().write(hdr.toByteArray(Charsets.US_ASCII))
        socket.getOutputStream().flush()
    }
}
