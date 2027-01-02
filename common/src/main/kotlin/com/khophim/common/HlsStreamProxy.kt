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
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.SynchronousQueue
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
    private const val MAX_SESSIONS = 32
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
        else -> 16L * 1024L * 1024L
    }
    private const val DEFAULT_SMALL_LOOKAHEAD = 3
    private const val DEFAULT_MEDIUM_LOOKAHEAD = 2
    private const val DEFAULT_LARGE_LOOKAHEAD = 1
    private const val MAX_PREFETCH_PER_HOST = 2
    private const val PENALIZED_PREFETCH_PER_HOST = 1
    private const val HOST_PENALTY_MS = 60_000L
    private const val FALLBACK_AFTER_FAILS = 2
    private const val STREAM_READ_BUF_BYTES = 64 * 1024
    private const val MAX_IMAGE_PREFIX_SCAN_BYTES = 256 * 1024
    private const val PROBE_CACHE_TTL_MS = 10 * 60 * 1000L
    private const val PREFETCH_PARK_TIMEOUT_MS = 10_000L
    private const val PREFETCH_ACQUIRE_TIMEOUT_MS = 6_000L
    private const val FALLBACK_PLAYLIST_TTL_MS = 30_000L
    private const val FALLBACK_VOD_PLAYLIST_TTL_MS = 5 * 60_000L
    private const val PREFETCHED_NON_VOD_TTL_MS = 15_000L
    private const val PRIMARY_REPROBE_INTERVAL_MS = 90_000L
    private const val PRIMARY_PERMANENT_REPROBE_MS = 5 * 60_000L
    private const val MAX_PRIMARY_REPROBE_INTERVAL_MS = 10 * 60_000L
    private const val PLAYLIST_FALLBACK_BUDGET_MS = 20_000L
    private const val MAX_HEADER_LINES = 128
    private const val MAX_AUX_FETCH_BYTES = 8 * 1024 * 1024
    private val MAX_SESSION_AUX_CACHE_BYTES: Long =
        if (maxHeapMb <= 192L) 2L * 1024L * 1024L else 4L * 1024L * 1024L
    private val ACTIVE_STREAM_BACKPRESSURE_BYTES: Long =
        if (maxHeapMb <= 192L) 2L * 1024L * 1024L else 3L * 1024L * 1024L
    private val PREFETCH_PARK_BYTES: Long =
        if (maxHeapMb <= 192L) 1L * 1024L * 1024L else 2L * 1024L * 1024L
    private val CRLF_BYTES = "\r\n".toByteArray(Charsets.US_ASCII)
    private val END_CHUNK_BYTES = "0\r\n\r\n".toByteArray(Charsets.US_ASCII)

    // Chỉ xóa đường dẫn quảng cáo rõ ràng (/v9/<hex>/segment_, /ads/, ...), giữ nguyên các cảnh /convertv9/ của phim thật
    private val adUrlRegex = Regex(
        """(?:/v\d+/[0-9a-f]{12,}/segment_|/ads?/|/promo/|/preroll/|/midroll/)""",
        RegexOption.IGNORE_CASE
    )
    private val keyOrMapUriRegex = Regex("(?<![A-Z0-9-])URI=\"([^\"]+)\"", RegexOption.IGNORE_CASE)
    private val keyFormatAttrRegex = Regex("""(?:^|[,:\s])KEYFORMAT="([^"]+)"""", RegexOption.IGNORE_CASE)
    private val keyIvAttrRegex = Regex("""(?:^|[,:\s])IV=""", RegexOption.IGNORE_CASE)
    private val byteRangeAttrRegex = Regex("(?:^|[,:\\s])BYTERANGE=\"([^\"]+)\"", RegexOption.IGNORE_CASE)
    private val stripByteRangeAttrRegex = Regex(",\\s*BYTERANGE=\"[^\"]*\"|BYTERANGE=\"[^\"]*\"\\s*,\\s*", RegexOption.IGNORE_CASE)
    private val resolutionAttrRegex = Regex("""RESOLUTION=(\d+)x(\d+)""", RegexOption.IGNORE_CASE)
    private val bandwidthAttrRegex = Regex("""(?:^|[,:\s])BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)
    private val avgBandwidthAttrRegex = Regex("""(?:^|[,:\s])AVERAGE-BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)
    private val codecsAttrRegex = Regex("""(?:^|[,:\s])CODECS="([^"]+)"""", RegexOption.IGNORE_CASE)
    private val frameRateAttrRegex = Regex("""(?:^|[,:\s])FRAME-RATE=([0-9.]+)""", RegexOption.IGNORE_CASE)

    private fun writeChunkedBytes(out: BufferedOutputStream, buf: ByteArray, offset: Int, len: Int) {
        out.write(Integer.toHexString(len).toByteArray(Charsets.US_ASCII))
        out.write(CRLF_BYTES)
        out.write(buf, offset, len)
        out.write(CRLF_BYTES)
    }

    private val sessionSeq = AtomicInteger(1)
    private val sessions = ConcurrentHashMap<Int, PlaylistSession>()
    private val sessionOrder = java.util.ArrayDeque<Int>()
    private val totalCachedBytes = AtomicLong(0L)
    private val totalInFlightBytes = AtomicLong(0L)
    private val hostHealthMap = ConcurrentHashMap<String, HostHealth>()

    @Volatile
    private var metaClient: OkHttpClient? = null

    @Volatile
    private var probeClient: OkHttpClient? = null

    @Volatile
    private var streamClient: OkHttpClient? = null

    @Volatile
    private var serverSocket: ServerSocket? = null

    @Volatile
    private var listenPort: Int = -1

    private val started = AtomicBoolean(false)

    private val socketPool: ExecutorService by lazy {
        ThreadPoolExecutor(
            4, 48, 30L, TimeUnit.SECONDS, SynchronousQueue<Runnable>()
        ) { r ->
            Thread(r, "hls-proxy-conn").apply { isDaemon = true }
        }.apply { allowCoreThreadTimeOut(true) }
    }

    private val urgentStreamPool: ExecutorService by lazy {
        ThreadPoolExecutor(
            2, 32, 30L, TimeUnit.SECONDS, SynchronousQueue<Runnable>()
        ) { r ->
            Thread(r, "hls-proxy-stream").apply { isDaemon = true }
        }.apply { allowCoreThreadTimeOut(true) }
    }

    private val playlistPool: ExecutorService by lazy {
        ThreadPoolExecutor(
            4, 4, 30L, TimeUnit.SECONDS, LinkedBlockingQueue<Runnable>()
        ) { r ->
            Thread(r, "hls-proxy-pl").apply { isDaemon = true }
        }.apply { allowCoreThreadTimeOut(true) }
    }

    private val prefetchPool: ExecutorService by lazy {
        ThreadPoolExecutor(
            4, 4, 30L, TimeUnit.SECONDS, LinkedBlockingQueue<Runnable>()
        ) { r ->
            Thread(r, "hls-proxy-fetch").apply { isDaemon = true }
        }.apply { allowCoreThreadTimeOut(true) }
    }

    private fun parseRetryAfterMs(resp: okhttp3.Response): Long? {
        val raw = resp.header("Retry-After")?.trim() ?: return null
        val seconds = raw.toLongOrNull()?.takeIf { it > 0L } ?: return null
        val ms = if (seconds > Long.MAX_VALUE / 1000L) HOST_PENALTY_MS else seconds * 1000L
        return ms.coerceIn(1_000L, HOST_PENALTY_MS)
    }

    private class HostHealth {
        val activeCount = AtomicInteger(0)
        val penalizedUntil = AtomicLong(0L)
        val hardPenalizedUntil = AtomicLong(0L)
        val lock = Object()

        fun penalize(durationMs: Long = HOST_PENALTY_MS, isRateLimit: Boolean = false) {
            val target = System.currentTimeMillis() + durationMs.coerceIn(1_000L, HOST_PENALTY_MS)
            while (true) {
                val cur = penalizedUntil.get()
                if (target <= cur) break
                if (penalizedUntil.compareAndSet(cur, target)) break
            }
            if (isRateLimit) {
                while (true) {
                    val cur = hardPenalizedUntil.get()
                    if (target <= cur) break
                    if (hardPenalizedUntil.compareAndSet(cur, target)) break
                }
            }
        }

        fun clearPenalty() {
            val now = System.currentTimeMillis()
            val hard = hardPenalizedUntil.get()
            if (now >= hard || hard - now > HOST_PENALTY_MS) {
                penalizedUntil.set(0L)
                hardPenalizedUntil.compareAndSet(hard, 0L)
            } else {
                penalizedUntil.set(hard)
            }
        }

        fun wakeWaiters() {
            synchronized(lock) { lock.notifyAll() }
        }

        private fun currentCap(): Int {
            val now = System.currentTimeMillis()
            val p = penalizedUntil.get()
            return if (p > now && p - now <= HOST_PENALTY_MS) {
                PENALIZED_PREFETCH_PER_HOST
            } else {
                MAX_PREFETCH_PER_HOST
            }
        }

        fun acquireForPrefetch(pending: PendingSegment?): Boolean {
            val deadline = System.currentTimeMillis() + PREFETCH_ACQUIRE_TIMEOUT_MS
            if (pending != null) {
                pending.waitingHostHealth = this
            }
            try {
                while (true) {
                    if (pending?.cancelled?.get() == true) return false
                    // ExoPlayer vừa nối vào segment đang chờ prefetch -> ưu tiên chạy ngay
                    if (pending != null && pending.activeReaders.get() > 0) {
                        activeCount.incrementAndGet()
                        return true
                    }
                    val cur = activeCount.get()
                    if (cur < currentCap()) {
                        if (activeCount.compareAndSet(cur, cur + 1)) return true
                    } else {
                        val remain = deadline - System.currentTimeMillis()
                        if (remain <= 0L) return false
                        synchronized(lock) {
                            if (pending?.cancelled?.get() == true) return false
                            if (pending != null && pending.activeReaders.get() > 0) {
                                activeCount.incrementAndGet()
                                return true
                            }
                            val curLocked = activeCount.get()
                            if (curLocked < currentCap()) {
                                if (activeCount.compareAndSet(curLocked, curLocked + 1)) return true
                            } else {
                                val waitMs = minOf(remain, 120L)
                                if (waitMs <= 0L) return false
                                try {
                                    lock.wait(waitMs)
                                } catch (_: InterruptedException) {
                                    return false
                                }
                            }
                        }
                    }
                }
            } finally {
                if (pending != null && pending.waitingHostHealth === this) {
                    pending.waitingHostHealth = null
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
        if (hostHealthMap.size > 256) {
            val now = System.currentTimeMillis()
            for ((k, v) in hostHealthMap.entries.toList()) {
                if (v.activeCount.get() <= 0 && now >= v.penalizedUntil.get()) {
                    hostHealthMap.remove(k, v)
                }
            }
        }
        val fresh = HostHealth()
        return hostHealthMap.putIfAbsent(host, fresh) ?: fresh
    }

    private data class CachedSegment(
        val data: ByteArray,
        val offset: Int,
        val cachedAt: Long
    )

    private class PendingSegment(
        val allowParkWhenPrefetch: Boolean = false
    ) {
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
        val internalRetryExhausted = AtomicBoolean(false)
        val abortedOversizePrefetch = AtomicBoolean(false)
        val activeCall = AtomicReference<Call?>(null)
        val activeReaders = AtomicInteger(0)
        val claimedByWorker = AtomicBoolean(false)

        @Volatile
        var waitingHostHealth: HostHealth? = null

        @Volatile
        var isPrefetchOnly = false

        private val chunks = ArrayList<ByteArray?>()
        private var releasedUpTo = 0
        private var bufferedBytes = 0L
        private var accountedInFlightBytes = 0L
        private var cachingAborted = false
        private var nextReaderId = 0L
        private val readerCursors = HashMap<Long, Int>()

        private fun releaseConsumedChunksLocked() {
            if (!cachingAborted || readerCursors.isEmpty()) return
            var minCursor = Int.MAX_VALUE
            for (cursor in readerCursors.values) {
                if (cursor < minCursor) minCursor = cursor
            }
            if (minCursor == Int.MAX_VALUE) return
            val limit = minOf(minCursor, chunks.size)
            var freed = false
            while (releasedUpTo < limit) {
                val dropped = chunks[releasedUpTo]
                chunks[releasedUpTo++] = null
                if (dropped != null) {
                    bufferedBytes = (bufferedBytes - dropped.size.toLong()).coerceAtLeast(0L)
                    freed = true
                }
            }
            if (freed) {
                updateInFlightLocked(bufferedBytes)
                lock.notifyAll()
            }
        }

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

        /** Đánh dấu vượt trần cache; tạm dừng (park) cho segment sắp phát thay vì hủy kết nối, chỉ hủy sớm prefetch xa khi chưa có reader. */
        fun publishHeader(firstSlice: ByteArray, payloadLen: Long): Boolean {
            synchronized(lock) {
                totalPayloadLength = payloadLen
                if (payloadLen > MAX_CACHE_SINGLE_SEGMENT_BYTES ||
                    firstSlice.size.toLong() > MAX_CACHE_SINGLE_SEGMENT_BYTES
                ) {
                    cachingAborted = true
                    if (isPrefetchOnly && activeReaders.get() == 0 && !allowParkWhenPrefetch) {
                        abortedOversizePrefetch.set(true)
                        headerOk = false
                        headerReady = true
                        clearChunksLocked()
                        lock.notifyAll()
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
         * Thêm chunk mới; park prefetch 4K sắp phát ở 1-2MB tối đa 10s chờ ExoPlayer đọc để giữ ấm kết nối,
         * và hãm tốc (backpressure 2-3MB) khi đang truyền thẳng 4K để tránh tràn RAM TV box yếu.
         */
        fun appendChunk(slice: ByteArray): Boolean {
            if (slice.isEmpty()) return true
            synchronized(lock) {
                chunks.add(slice)
                bufferedBytes += slice.size.toLong()
                updateInFlightLocked(bufferedBytes)
                if (bufferedBytes > MAX_CACHE_SINGLE_SEGMENT_BYTES) {
                    cachingAborted = true
                    if (isPrefetchOnly && activeReaders.get() == 0 && !allowParkWhenPrefetch) {
                        abortedOversizePrefetch.set(true)
                        clearChunksLocked()
                        return false
                    }
                }
                lock.notifyAll()
                var parkDeadline = 0L
                while (cachingAborted && !cancelled.get()) {
                    val readers = activeReaders.get()
                    val shouldParkPrefetch = readers == 0 && allowParkWhenPrefetch && bufferedBytes >= PREFETCH_PARK_BYTES
                    // Chỉ áp backpressure khi đúng 1 reader để tránh deadlock/đơ luồng khi có 2 reader đồng thời
                    val shouldBackpressure = readers == 1 && bufferedBytes >= ACTIVE_STREAM_BACKPRESSURE_BYTES
                    if (!shouldParkPrefetch && !shouldBackpressure) break
                    if (shouldParkPrefetch) {
                        if (parkDeadline == 0L) {
                            parkDeadline = System.currentTimeMillis() + PREFETCH_PARK_TIMEOUT_MS
                        } else if (System.currentTimeMillis() >= parkDeadline) {
                            clearChunksLocked()
                            return false
                        }
                    } else {
                        parkDeadline = 0L
                    }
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
                val canCache = !session.cleared && !cancelled.get() && !cachingAborted && releasedUpTo == 0 &&
                    bufferedBytes > 0L &&
                    bufferedBytes <= MAX_CACHE_SINGLE_SEGMENT_BYTES &&
                    bufferedBytes <= MAX_TOTAL_CACHE_BYTES - 2L * 1024L * 1024L
                if (canCache) {
                    val merged: ByteArray? = try {
                        val nonNullCount = chunks.count { it != null }
                        val firstChunk = chunks.firstOrNull()
                        if (nonNullCount == 1 && firstChunk != null) {
                            chunks[0] = null
                            firstChunk
                        } else {
                            val total = bufferedBytes.toInt()
                            val out = ByteArray(total)
                            var pos = 0
                            for (i in releasedUpTo until chunks.size) {
                                val c = chunks[i] ?: continue
                                chunks[i] = null
                                System.arraycopy(c, 0, out, pos, c.size)
                                pos += c.size
                            }
                            out
                        }
                    } catch (_: OutOfMemoryError) {
                        null
                    }
                    if (merged != null) {
                        seg = cacheSegment(session, idx, merged, 0)
                        cachedResult = seg
                    }
                    if (merged != null || activeReaders.get() == 0) {
                        clearChunksLocked()
                    }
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
            waitingHostHealth?.wakeWaiters()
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

        fun awaitHeader(timeoutMs: Long = 12_000L): Boolean {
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
            headerTimeoutMs: Long = 12_000L,
            contentType: String = "video/mp2t",
            onHeaderReady: (() -> Unit)? = null
        ): Boolean {
            activeReaders.incrementAndGet()
            isPrefetchOnly = false
            waitingHostHealth?.wakeWaiters()
            synchronized(lock) { lock.notifyAll() }
            var readerId = 0L
            try {
                if (!awaitHeader(headerTimeoutMs)) return false
                synchronized(lock) {
                    if (streamFailed || cancelled.get() || releasedUpTo > 0 ||
                        (completed && chunks.isEmpty() && cachedResult == null && totalPayloadLength != 0L)
                    ) return false
                    readerId = ++nextReaderId
                    readerCursors[readerId] = 0
                }
                onHeaderReady?.invoke()
                val payloadLen = totalPayloadLength
                val useChunked = payloadLen < 0L
                val hdr = if (sendRange206Zero && payloadLen > 0L) {
                    "HTTP/1.1 206 Partial Content\r\n" +
                        "Content-Type: $contentType\r\n" +
                        "Content-Length: $payloadLen\r\n" +
                        "Content-Range: bytes 0-${payloadLen - 1}/$payloadLen\r\n" +
                        "Accept-Ranges: bytes\r\n" +
                        "Cache-Control: no-store\r\n" +
                        "Connection: close\r\n\r\n"
                } else {
                    buildString {
                        append("HTTP/1.1 200 OK\r\n")
                        append("Content-Type: ").append(contentType).append("\r\n")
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

                try {
                    while (true) {
                        var chunk: ByteArray? = null
                        var directTail: CachedSegment? = null
                        var directOffset = 0
                        var isDone = false
                        var failed = false
                        var wasCancelled = false
                        var caughtUp = false
                        synchronized(lock) {
                            while (nextIdx >= chunks.size && !completed && !cancelled.get()) {
                                try {
                                    lock.wait(250L)
                                } catch (_: InterruptedException) {
                                    return true
                                }
                            }
                            val cr = cachedResult
                            if (nextIdx < chunks.size) {
                                val c = chunks[nextIdx]
                                if (c == null) {
                                    return true
                                }
                                chunk = c
                                nextIdx++
                                if (readerId != 0L) {
                                    readerCursors[readerId] = nextIdx
                                }
                                releaseConsumedChunksLocked()
                                caughtUp = nextIdx >= chunks.size
                            } else if (completed && !streamFailed && !cancelled.get() && cr != null) {
                                directTail = cr
                                directOffset = writtenBytes.coerceIn(0L, Int.MAX_VALUE.toLong()).toInt()
                            } else {
                                isDone = completed
                                failed = streamFailed
                                wasCancelled = cancelled.get()
                            }
                        }

                        val b = chunk
                        val cr = directTail
                        if (b != null) {
                            if (useChunked) {
                                writeChunkedBytes(out, b, 0, b.size)
                            } else {
                                out.write(b)
                            }
                            writtenBytes += b.size.toLong()
                            if (caughtUp) out.flush()
                        } else if (cr != null) {
                            val start = cr.offset + directOffset
                            val rem = cr.data.size - start
                            if (rem > 0) {
                                if (useChunked) {
                                    writeChunkedBytes(out, cr.data, start, rem)
                                } else {
                                    out.write(cr.data, start, rem)
                                }
                                writtenBytes += rem.toLong()
                            }
                            if (useChunked) out.write(END_CHUNK_BYTES)
                            out.flush()
                            return true
                        } else if (wasCancelled || failed ||
                            (isDone && !useChunked && payloadLen >= 0L && writtenBytes < payloadLen)
                        ) {
                            return true
                        } else if (isDone) {
                            if (useChunked) {
                                out.write(END_CHUNK_BYTES)
                            }
                            out.flush()
                            return true
                        }
                    }
                } catch (_: IOException) {
                    return true
                }
            } finally {
                if (readerId != 0L) {
                    synchronized(lock) {
                        readerCursors.remove(readerId)
                        releaseConsumedChunksLocked()
                    }
                }
                val remaining = activeReaders.decrementAndGet()
                if (remaining == 0) {
                    if (cachingAborted && !completed) {
                        val shouldCancel = synchronized(lock) { releasedUpTo > 0 || !allowParkWhenPrefetch }
                        if (shouldCancel) {
                            cancel()
                        } else {
                            synchronized(lock) { lock.notifyAll() }
                        }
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

    private data class AuxEntry(
        val url: String,
        val byteRange: Pair<Long, Long>? = null,
        val isMap: Boolean = false
    )

    private data class MediaSnapshot(
        val isVod: Boolean = false,
        val isMaster: Boolean = false,
        val isFmp4: Boolean = false,
        val hasEncryption: Boolean = false,
        val hasMapTag: Boolean = false,
        val segUrls: List<String> = emptyList(),
        val segByteRanges: List<Pair<Long, Long>?> = emptyList(),
        val segContentTypes: List<String> = emptyList(),
        val segIsFmp4: List<Boolean> = emptyList(),
        val auxEntries: List<AuxEntry> = emptyList()
    )

    private data class RewriteResult(
        val text: String,
        val media: MediaSnapshot?,
        val prewarmChildSid: Int? = null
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
        var media: MediaSnapshot = MediaSnapshot()

        @Volatile
        var activePrimaryHeaders: Map<String, String> = headers

        @Volatile
        var fallbackSegUrls: List<String> = emptyList()

        @Volatile
        var fallbackSegByteRanges: List<Pair<Long, Long>?> = emptyList()

        @Volatile
        var fallbackAuxEntries: List<AuxEntry> = emptyList()

        @Volatile
        var fallbackLookupAttempted: Boolean = false

        @Volatile
        var usingFallbackPlaylist: Boolean = false

        @Volatile
        var fallbackCachedAt: Long = 0L

        @Volatile
        var prefetchedNonVodCachedAt: Long = 0L

        val lastPrimaryRetryAt = AtomicLong(0L)
        val primaryReprobeFailures = AtomicInteger(0)
        val primaryPermanentDead = AtomicBoolean(false)

        @Volatile
        var variantFallbackUrls: List<String> = emptyList()

        @Volatile
        var masterFallbackUrl: String? = null

        @Volatile
        var masterFallbackHeaders: Map<String, String> = emptyMap()

        @Volatile
        var lastAccessAt: Long = System.currentTimeMillis()

        @Volatile
        var highestServedIdx: Int = -1

        @Volatile
        var lastServedIdx: Int = -1

        @Volatile
        var cleared: Boolean = false

        data class ProbeMeta(val offset: Int, val upstreamTotal: Long, val probedAt: Long)

        val preferFallback = AtomicBoolean(false)
        val consecutivePrimaryFailures = AtomicInteger(0)
        val segCache = ConcurrentHashMap<Int, CachedSegment>()
        val auxCache = ConcurrentHashMap<Int, ByteArray>()
        val auxInFlight: MutableSet<Int> = java.util.Collections.newSetFromMap(ConcurrentHashMap<Int, Boolean>())
        val auxCacheBytes = AtomicLong(0L)
        val probeCache = ConcurrentHashMap<String, ProbeMeta>()
        val inFlight = ConcurrentHashMap<Int, PendingSegment>()
        val childSessionIds: MutableSet<Int> = java.util.Collections.newSetFromMap(ConcurrentHashMap<Int, Boolean>())
        val avgSegBytes = AtomicLong(0L)
        @Volatile
        var skipPrefetchBeforeIdx: Int = -1
        @Volatile
        var fallbackNextRetryAt: Long = 0L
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
            for (k in auxCache.keys.toList()) {
                auxCache.remove(k)?.let { bytes ->
                    auxCacheBytes.addAndGet(-bytes.size.toLong())
                }
            }
        }

        fun clearAll() {
            cleared = true
            inFlight.values.forEach { it.cancel() }
            inFlight.clear()
            for (k in segCache.keys.toList()) {
                segCache.remove(k)?.let { entry ->
                    totalCachedBytes.addAndGet(-entry.data.size.toLong())
                }
            }
            for (k in auxCache.keys.toList()) {
                auxCache.remove(k)?.let { bytes ->
                    auxCacheBytes.addAndGet(-bytes.size.toLong())
                }
            }
            probeCache.clear()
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

            if (session != null && session.rewrittenPlaylist == null && !prefetchedPlaylist.isNullOrBlank() && isUsableM3u8(prefetchedPlaylist)) {
                synchronized(session.playlistLock) {
                    if (session.rewrittenPlaylist == null) {
                        seedPlaylistLocked(
                            session = session,
                            finalUrl = upstreamUrl,
                            rawText = prefetchedPlaylist,
                            allowPrefetch = prewarm,
                            fromPrefetch = true
                        )
                    }
                }
            }

            val curMedia = session?.media
            if (session != null &&
                curMedia != null &&
                !fallbackUrl.isNullOrBlank() &&
                !prefetchedFallbackPlaylist.isNullOrBlank() &&
                isUsableM3u8(prefetchedFallbackPlaylist) &&
                session.fallbackSegUrls.isEmpty() &&
                curMedia.segUrls.isNotEmpty()
            ) {
                val fbParsed = parseMediaFallback(prefetchedFallbackPlaylist, fallbackUrl.toHttpUrlOrNull())
                if (isFallbackCompatible(curMedia, fbParsed)) {
                    session.fallbackSegUrls = fbParsed.segUrls
                    session.fallbackSegByteRanges = fbParsed.segByteRanges
                    session.fallbackAuxEntries = fbParsed.auxEntries
                    session.fallbackLookupAttempted = true
                }
            }

            if (prewarm && session != null) {
                playlistPool.execute {
                    if (session.cleared) return@execute
                    if (session.rewrittenPlaylist == null) {
                        val initLimit = if (session.avgSegBytes.get() <= 0L) 1 else 2
                        loadAndRewritePlaylist(session, prefetchLimit = initLimit)
                    } else if (session.media.segUrls.isNotEmpty()) {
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
        if (metaClient != null && probeClient != null && streamClient != null) return
        synchronized(this) {
            if (metaClient == null) {
                metaClient = DohDns.buildOptimizedClient(
                    baseClient,
                    connectTimeoutSec = 3L,
                    readTimeoutSec = 5L,
                    maxRequestsPerHost = 12
                ).newBuilder()
                    .callTimeout(7, TimeUnit.SECONDS)
                    .build()
            }
            if (probeClient == null) {
                probeClient = DohDns.buildOptimizedClient(
                    baseClient,
                    connectTimeoutSec = 3L,
                    readTimeoutSec = 5L,
                    maxRequestsPerHost = 12
                ).newBuilder()
                    .callTimeout(6, TimeUnit.SECONDS)
                    .build()
            }
            if (streamClient == null) {
                streamClient = DohDns.buildOptimizedClient(
                    baseClient,
                    connectTimeoutSec = 3L,
                    readTimeoutSec = 8L,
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
            val ss = ServerSocket().apply {
                reuseAddress = true
                bind(java.net.InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 128)
            }
            serverSocket = ss
            listenPort = ss.localPort
            started.set(true)
            Thread({
                while (!ss.isClosed) {
                    try {
                        val client = ss.accept()
                        try {
                            socketPool.execute { handleClient(client) }
                        } catch (_: RejectedExecutionException) {
                            runCatching { writeError(client, 503, "Proxy Busy") }
                            runCatching { client.close() }
                        }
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

    private fun hasActiveReaders(session: PlaylistSession): Boolean {
        for (pending in session.inFlight.values) {
            if (pending.activeReaders.get() > 0) return true
        }
        return false
    }

    private fun registerSession(
        upstreamUrl: String,
        headers: Map<String, String>,
        fallbackUrl: String? = null,
        fallbackHeaders: Map<String, String> = emptyMap()
    ): Int {
        val headerSig = headers.entries.sortedBy { it.key.lowercase() }
            .joinToString("\u0000") { "${it.key.lowercase()}=${it.value}" }
        val fbHeaderSig = if (!fallbackUrl.isNullOrBlank()) {
            fallbackHeaders.entries.sortedBy { it.key.lowercase() }
                .joinToString("\u0000") { "${it.key.lowercase()}=${it.value}" }
        } else {
            ""
        }
        val key = "$upstreamUrl\u0001${fallbackUrl.orEmpty()}\u0001$headerSig\u0001$fbHeaderSig"

        synchronized(sessionOrder) {
            val now = System.currentTimeMillis()
            val idleCutoff = now - SESSION_IDLE_MS
            for (existingId in sessionOrder) {
                val existing = sessions[existingId]
                if (existing != null && !existing.cleared && existing.key == key) {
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
                var evictId: Int? = null
                var oldestOtherId: Int? = null
                for (candidateId in sessionOrder) {
                    if (candidateId == sid) continue
                    if (oldestOtherId == null) oldestOtherId = candidateId
                    val candidate = sessions[candidateId]
                    if (candidate == null || !hasActiveReaders(candidate)) {
                        evictId = candidateId
                        break
                    }
                }
                val victim = evictId ?: oldestOtherId ?: break
                sessionOrder.remove(victim)
                sessions.remove(victim)?.clearAll()
            }
            // Dọn các session nhàn rỗi quá ngưỡng SESSION_IDLE_MS để giữ RAM gọn nhẹ khi mở TV lâu ngày
            val iter = sessionOrder.iterator()
            while (iter.hasNext()) {
                val id = iter.next()
                if (id == sid) continue
                val s = sessions[id]
                if (s != null && s.lastAccessAt < idleCutoff && !hasActiveReaders(s)) {
                    iter.remove()
                    sessions.remove(id)?.clearAll()
                }
            }
            return sid
        }
    }

    private fun handleClient(socket: Socket) {
        try {
            socket.soTimeout = 10_000
            socket.tcpNoDelay = true
            runCatching { socket.sendBufferSize = 256 * 1024 }
            val reader = BufferedReader(InputStreamReader(socket.getInputStream(), Charsets.US_ASCII))
            val requestLine = reader.readLine() ?: return
            val parts = requestLine.split(' ')
            if (parts.size < 2) return
            val method = parts[0].uppercase()
            val rawTarget = parts[1].substringBefore('?').substringBefore('#')
            val path = if (rawTarget.startsWith("http://", ignoreCase = true) ||
                rawTarget.startsWith("https://", ignoreCase = true)
            ) {
                rawTarget.toHttpUrlOrNull()?.encodedPath ?: rawTarget
            } else {
                rawTarget
            }

            var rangeHeader: String? = null
            var headerLines = 0
            while (headerLines < MAX_HEADER_LINES) {
                val line = reader.readLine() ?: break
                if (line.isEmpty()) break
                headerLines++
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

    private fun scheduleMasterChildPrewarm(session: PlaylistSession, childSid: Int?) {
        if (childSid == null) return
        playlistPool.execute {
            if (session.cleared) return@execute
            sessions[childSid]?.let {
                if (!it.cleared) loadAndRewritePlaylist(it, prefetchLimit = 1)
            }
        }
    }

    private fun seedPlaylistLocked(
        session: PlaylistSession,
        finalUrl: String,
        rawText: String,
        allowPrefetch: Boolean = true,
        overrideHeaders: Map<String, String>? = null,
        overrideUsingFallback: Boolean? = null,
        rejectMaster: Boolean = false,
        fromPrefetch: Boolean = false
    ): ByteArray? {
        val prevMedia = session.media
        val prevUrls = prevMedia.segUrls
        val result = rewritePlaylist(session, rawText, finalUrl, overrideHeaders, overrideUsingFallback)
        val nextMedia = result.media ?: return null
        if (rejectMaster && nextMedia.isMaster) return null
        if (!isRewrittenPlaylistUsable(session, result.text, nextMedia.isMaster)) return null
        if (!nextMedia.isMaster && nextMedia.segUrls.isEmpty()) return null

        session.media = nextMedia
        if (!nextMedia.isVod && !nextMedia.isMaster && prevUrls.isNotEmpty() && nextMedia.segUrls.isNotEmpty() && prevUrls != nextMedia.segUrls) {
            session.clearIdle()
            session.probeCache.clear()
        }
        val bytes = result.text.toByteArray(Charsets.UTF_8)
        if (nextMedia.isMaster || (nextMedia.isVod && nextMedia.segUrls.isNotEmpty())) {
            session.rewrittenPlaylist = bytes
            session.prefetchedNonVodCachedAt = 0L
        } else if (fromPrefetch && nextMedia.segUrls.isNotEmpty()) {
            // Giữ tạm playlist đã giải mã/prefetch (vd. StreamC aesgcm-v2 thiếu #EXT-X-ENDLIST)
            // để prewarm và ExoPlayer không fetch lại URL gốc đang mã hóa -> 502 Source error
            session.rewrittenPlaylist = bytes
            session.prefetchedNonVodCachedAt = System.currentTimeMillis()
        } else {
            session.prefetchedNonVodCachedAt = 0L
        }
        if (allowPrefetch) {
            scheduleMasterChildPrewarm(session, result.prewarmChildSid)
        }
        return bytes
    }

    private fun isRewrittenPlaylistUsable(session: PlaylistSession, rewritten: String, isMaster: Boolean): Boolean {
        val segMarker = "/s/${session.id}/"
        if (rewritten.contains(segMarker)) return true
        if (!isMaster) return false
        var prevWasStreamInf = false
        for (rawLine in rewritten.lineSequence()) {
            val t = rawLine.trim()
            if (t.isEmpty()) continue
            if (t.startsWith("#EXT-X-STREAM-INF", ignoreCase = true)) {
                prevWasStreamInf = true
            } else if (prevWasStreamInf && !t.startsWith("#")) {
                if (t.startsWith("http://127.0.0.1:") && t.contains("/p/")) return true
                prevWasStreamInf = false
            }
        }
        return false
    }

    private fun isUsableM3u8(rawText: String?): Boolean {
        if (rawText.isNullOrBlank()) return false
        val clean = rawText.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (clean.contains("#ENC-AESGCM", ignoreCase = true)) return false
        val firstLine = clean.lineSequence().map { it.trim() }.firstOrNull { it.isNotEmpty() } ?: return false
        if (!firstLine.startsWith("#EXTM3U", ignoreCase = true)) return false
        if (clean.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return true
        return clean.lineSequence().any {
            val t = it.trim()
            t.isNotEmpty() && !t.startsWith("#")
        }
    }

    private fun fetchPlaylistWithRetry(url: String, headers: Map<String, String>): FetchResult? {
        var fetched: FetchResult? = null
        val backoffs = longArrayOf(200L)
        for (attempt in 0..backoffs.size) {
            val attemptStart = System.currentTimeMillis()
            val res = fetchRawBytes(url, headers)
            fetched = res
            if (res.bytes != null) {
                val txt = res.bytes.toString(Charsets.UTF_8)
                if (isUsableM3u8(txt)) return res
            }
            if (res.permanentError) break
            // Không lặp lại lần 2 nếu lần đầu đã treo >= 4s (tránh kẹt 14s+ trên host chết)
            if (res.bytes == null && System.currentTimeMillis() - attemptStart >= 4_000L) break
            if (attempt < backoffs.size) runCatching { Thread.sleep(backoffs[attempt]) }
        }
        return fetched
    }

    private fun loadAndRewritePlaylist(session: PlaylistSession, prefetchLimit: Int = Int.MAX_VALUE): ByteArray? {
        val allowPrefetch = prefetchLimit > 0
        val now = System.currentTimeMillis()
        session.rewrittenPlaylist?.let { cached ->
            val snap = session.media
            val fallbackTtl = if (snap.isVod && session.highestServedIdx >= 0) FALLBACK_VOD_PLAYLIST_TTL_MS else FALLBACK_PLAYLIST_TTL_MS
            val fallbackExpired = session.usingFallbackPlaylist && (now < session.fallbackCachedAt || now - session.fallbackCachedAt >= fallbackTtl)
            val prefetchedNonVodFresh = !snap.isVod && !snap.isMaster &&
                session.prefetchedNonVodCachedAt > 0L &&
                (now - session.prefetchedNonVodCachedAt) in 0L until PREFETCHED_NON_VOD_TTL_MS
            if (!fallbackExpired && (snap.isVod || snap.isMaster || prefetchedNonVodFresh)) {
                if (snap.segUrls.isNotEmpty() && allowPrefetch && session.highestServedIdx < 0) {
                    val initLimit = if (session.avgSegBytes.get() <= 0L) 1 else minOf(prefetchLimit, 2)
                    triggerPrefetch(session, -1, initLimit)
                }
                return cached
            }
        }
        val outBytes = synchronized(session.playlistLock) {
            val nowLocked = System.currentTimeMillis()
            val existingCached = session.rewrittenPlaylist
            val prevMedia = session.media
            val fallbackTtlLocked = if (prevMedia.isVod && session.highestServedIdx >= 0) FALLBACK_VOD_PLAYLIST_TTL_MS else FALLBACK_PLAYLIST_TTL_MS
            val fallbackExpired = session.usingFallbackPlaylist && (nowLocked < session.fallbackCachedAt || nowLocked - session.fallbackCachedAt >= fallbackTtlLocked)
            val prefetchedNonVodFresh = !prevMedia.isVod && !prevMedia.isMaster &&
                session.prefetchedNonVodCachedAt > 0L &&
                (nowLocked - session.prefetchedNonVodCachedAt) in 0L until PREFETCHED_NON_VOD_TTL_MS
            if (existingCached != null && !fallbackExpired && (prevMedia.isVod || prevMedia.isMaster || prefetchedNonVodFresh)) {
                return@synchronized existingCached
            }
            val prevSegUrls = prevMedia.segUrls
            val isChildVariantSession = !session.masterFallbackUrl.isNullOrBlank() || session.variantFallbackUrls.isNotEmpty()
            val fbUpstream = session.fallbackUpstreamUrl
            val masterFb = session.masterFallbackUrl
            val keepFallbackFirst = session.usingFallbackPlaylist &&
                (!fbUpstream.isNullOrBlank() || !masterFb.isNullOrBlank()) &&
                session.fallbackCachedAt > 0L &&
                nowLocked >= session.fallbackCachedAt &&
                (nowLocked - session.fallbackCachedAt < fallbackTtlLocked)

            fun tryCommitCandidate(
                res: FetchResult,
                raw: String,
                hdrs: Map<String, String>,
                isFallback: Boolean,
                rejectMaster: Boolean = false
            ): ByteArray? {
                if (rejectMaster && raw.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    return null
                }
                val seededBytes = seedPlaylistLocked(
                    session = session,
                    finalUrl = res.finalUrl,
                    rawText = raw,
                    allowPrefetch = allowPrefetch,
                    overrideHeaders = hdrs,
                    overrideUsingFallback = isFallback,
                    rejectMaster = rejectMaster
                ) ?: return null
                val nextMedia = session.media
                session.activePrimaryHeaders = hdrs
                session.usingFallbackPlaylist = isFallback
                session.fallbackCachedAt = if (isFallback) {
                    if (keepFallbackFirst && session.fallbackCachedAt > 0L) session.fallbackCachedAt else nowLocked
                } else {
                    0L
                }
                if (!isFallback || prevSegUrls != nextMedia.segUrls) {
                    session.preferFallback.set(false)
                    session.consecutivePrimaryFailures.set(0)
                    session.primaryReprobeFailures.set(0)
                    session.primaryPermanentDead.set(false)
                }
                if (prevSegUrls.isNotEmpty() && prevSegUrls != nextMedia.segUrls) {
                    session.clearIdle()
                    session.probeCache.clear()
                    session.fallbackSegUrls = emptyList()
                    session.fallbackSegByteRanges = emptyList()
                    session.fallbackAuxEntries = emptyList()
                    session.fallbackLookupAttempted = false
                    session.fallbackNextRetryAt = 0L
                    session.skipPrefetchBeforeIdx = -1
                }
                return seededBytes
            }

            val triedUrls = HashSet<String>()
            fun tryMasterFallback(): ByteArray? {
                if (masterFb.isNullOrBlank() || !triedUrls.add(masterFb)) return null
                val fbHeaders = session.masterFallbackHeaders.ifEmpty { session.fallbackHeaders }
                val fbRes = fetchPlaylistWithRetry(masterFb, fbHeaders)
                val fbText = fbRes?.bytes?.toString(Charsets.UTF_8)
                if (fbRes == null || fbText.isNullOrBlank() || !isUsableM3u8(fbText)) return null
                if (isChildVariantSession && fbText.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    // ExoPlayer expects a media playlist from a variant URI; resolve master fallback to its best media variant
                    val cleanFbText = fbText.removePrefix("\uFEFF")
                    val fbVariants = rankMasterVariants(cleanFbText.lines(), fbRes.finalUrl.toHttpUrlOrNull())
                    val fbDeadline = System.currentTimeMillis() + PLAYLIST_FALLBACK_BUDGET_MS
                    for (mv in fbVariants) {
                        if (!triedUrls.add(mv.absUrl)) continue
                        if (System.currentTimeMillis() >= fbDeadline) break
                        val mvRes = fetchRawBytes(mv.absUrl, fbHeaders)
                        val mvText = mvRes.bytes?.toString(Charsets.UTF_8)
                        if (!mvText.isNullOrBlank() && isUsableM3u8(mvText)) {
                            tryCommitCandidate(mvRes, mvText, fbHeaders, isFallback = true, rejectMaster = true)?.let {
                                return it
                            }
                        }
                    }
                    return null
                }
                return tryCommitCandidate(fbRes, fbText, fbHeaders, isFallback = true, rejectMaster = isChildVariantSession)
            }

            if (keepFallbackFirst && fbUpstream != null && triedUrls.add(fbUpstream)) {
                val fbRes = fetchPlaylistWithRetry(fbUpstream, session.fallbackHeaders)
                val fbText = fbRes?.bytes?.toString(Charsets.UTF_8)
                if (fbRes != null && !fbText.isNullOrBlank() && isUsableM3u8(fbText)) {
                    tryCommitCandidate(fbRes, fbText, session.fallbackHeaders, isFallback = true, rejectMaster = isChildVariantSession)?.let {
                        return@synchronized it
                    }
                }
            }
            if (keepFallbackFirst && fbUpstream.isNullOrBlank()) {
                tryMasterFallback()?.let { return@synchronized it }
            }
            if (triedUrls.add(session.upstreamUrl)) {
                val finalResult = fetchPlaylistWithRetry(session.upstreamUrl, session.headers)
                val rawText = finalResult?.bytes?.toString(Charsets.UTF_8)
                if (finalResult != null && !rawText.isNullOrBlank() && isUsableM3u8(rawText)) {
                    tryCommitCandidate(finalResult, rawText, session.headers, isFallback = false, rejectMaster = isChildVariantSession)?.let {
                        return@synchronized it
                    }
                }
            }
            if (!fbUpstream.isNullOrBlank() && triedUrls.add(fbUpstream)) {
                val fbRes = fetchPlaylistWithRetry(fbUpstream, session.fallbackHeaders)
                val fbText = fbRes?.bytes?.toString(Charsets.UTF_8)
                if (fbRes != null && !fbText.isNullOrBlank() && isUsableM3u8(fbText)) {
                    tryCommitCandidate(fbRes, fbText, session.fallbackHeaders, isFallback = true, rejectMaster = isChildVariantSession)?.let {
                        return@synchronized it
                    }
                }
            }
            // Ưu tiên mirror master cùng chất lượng cao trước khi hạ xuống các variant thấp hơn trên cùng host
            tryMasterFallback()?.let { return@synchronized it }
            if (session.variantFallbackUrls.isNotEmpty()) {
                val fallbackDeadline = System.currentTimeMillis() + PLAYLIST_FALLBACK_BUDGET_MS
                for (vfUrl in session.variantFallbackUrls) {
                    if (!triedUrls.add(vfUrl)) continue
                    if (System.currentTimeMillis() >= fallbackDeadline) break
                    val vfRes = fetchRawBytes(vfUrl, session.headers)
                    val vfText = vfRes.bytes?.toString(Charsets.UTF_8)
                    if (!vfText.isNullOrBlank() && isUsableM3u8(vfText)) {
                        tryCommitCandidate(vfRes, vfText, session.headers, isFallback = true, rejectMaster = true)?.let {
                            return@synchronized it
                        }
                    }
                }
            }
            // Nếu playlist fallback/prefetch cũ chỉ hết TTL mà mọi nguồn mới đều lỗi tạm thời (hoặc vẫn mã hóa), giữ lại bản cũ
            if (existingCached != null && (prevMedia.isMaster || prevMedia.segUrls.isNotEmpty())) {
                if (session.usingFallbackPlaylist) session.fallbackCachedAt = nowLocked
                if (session.prefetchedNonVodCachedAt > 0L) session.prefetchedNonVodCachedAt = nowLocked
                return@synchronized existingCached
            }
            null
        }
        if (session.media.segUrls.isNotEmpty() && allowPrefetch && session.highestServedIdx < 0) {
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
        // /s/<sid>/<idx>.<ext>
        val rest = path.removePrefix("/s/")
        val sid = rest.substringBefore('/').toIntOrNull()
        val idx = rest.substringAfter('/').substringBefore('.').toIntOrNull()
        val session = sid?.let { sessions[it] }
        val snap = session?.media
        if (session == null || snap == null || idx == null || idx !in snap.segUrls.indices) {
            writeError(socket, 404, "Segment Not Found")
            return
        }
        session.lastAccessAt = System.currentTimeMillis()
        session.lastServedIdx = idx
        if (idx > session.highestServedIdx) session.highestServedIdx = idx
        val contentType = snap.segContentTypes.getOrNull(idx) ?: "video/mp2t"
        session.segCache[idx]?.let { cached ->
            triggerPrefetch(session, idx)
            writeBytes(socket, cached.data, cached.offset, contentType, rangeHeader, isHead)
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
                val created = PendingSegment().apply { claimedByWorker.set(true) }
                val existing = session.inFlight.putIfAbsent(idx, created)
                if (existing != null) {
                    pending = existing
                } else {
                    pending = created
                    try {
                        urgentStreamPool.execute {
                            try {
                                streamOrDownloadSegment(session, idx, created, isUrgent = true)
                            } catch (_: Throwable) {
                                created.finishFailure()
                            } finally {
                                session.inFlight.remove(idx, created)
                            }
                        }
                    } catch (_: RejectedExecutionException) {
                        session.inFlight.remove(idx, created)
                        created.finishFailure()
                        streamRangeOrHeadSegment(
                            socket, session, idx, rangeHeader ?: "bytes=0-", isHead, contentType,
                            allowPartial = (rangeHeader != null)
                        )
                        return
                    }
                }
            }
            if (pending.isPrefetchOnly && pending.claimedByWorker.compareAndSet(false, true)) {
                pending.isPrefetchOnly = false
                try {
                    val promoted = pending
                    urgentStreamPool.execute {
                        try {
                            streamOrDownloadSegment(session, idx, promoted, isUrgent = true)
                        } catch (_: Throwable) {
                            promoted.finishFailure()
                        } finally {
                            session.inFlight.remove(idx, promoted)
                        }
                    }
                } catch (_: RejectedExecutionException) {
                    session.inFlight.remove(idx, pending)
                    pending.finishFailure()
                    streamRangeOrHeadSegment(
                        socket, session, idx, rangeHeader ?: "bytes=0-", isHead, contentType,
                        allowPartial = (rangeHeader != null)
                    )
                    return
                }
            }

            val waitStart = System.currentTimeMillis()
            val headerTimeoutMs = if (!session.usingFallbackPlaylist && !session.fallbackUpstreamUrl.isNullOrBlank()) 16_000L else 12_500L
            if (pending.streamTo(out, sendRange206Zero = isZeroStartRange, headerTimeoutMs = headerTimeoutMs, contentType = contentType) { triggerPrefetch(session, idx) }) {
                triggerPrefetch(session, idx)
                return
            }

            // Nếu đang dở cache (hoặc race vừa xong lúc đợi) kiểm tra lại cache rồi mới retry urgent 1 lần nếu còn ngân sách thời gian
            session.segCache[idx]?.let { cached ->
                triggerPrefetch(session, idx)
                writeBytes(socket, cached.data, cached.offset, contentType, rangeHeader, isHead)
                return
            }
            val canRetryUrgent = !session.cleared &&
                !pending.permanentFailure.get() &&
                !pending.internalRetryExhausted.get() &&
                (System.currentTimeMillis() - waitStart) < 6_000L
            if (canRetryUrgent) {
                val retryPending = PendingSegment().apply { claimedByWorker.set(true) }
                val registerRetry = pending.activeReaders.get() == 0
                val skipSleep = pending.abortedOversizePrefetch.get() || !registerRetry
                val prevRetry = if (registerRetry) {
                    val replaced = session.inFlight.replace(idx, pending, retryPending)
                    val existing = if (replaced) null else session.inFlight.putIfAbsent(idx, retryPending)
                    if (replaced && pending.activeReaders.get() == 0) {
                        pending.cancel()
                    }
                    existing
                } else {
                    null
                }
                val targetPending = prevRetry ?: retryPending
                if (prevRetry == null) {
                    try {
                        urgentStreamPool.execute {
                            try {
                                if (!skipSleep) runCatching { Thread.sleep(150L) }
                                if (!retryPending.cancelled.get()) {
                                    streamOrDownloadSegment(session, idx, retryPending, isUrgent = true)
                                }
                            } catch (_: Throwable) {
                                retryPending.finishFailure()
                            } finally {
                                if (registerRetry) session.inFlight.remove(idx, retryPending)
                            }
                        }
                    } catch (_: RejectedExecutionException) {
                        if (registerRetry) session.inFlight.remove(idx, retryPending)
                        retryPending.finishFailure()
                    }
                } else if (prevRetry.isPrefetchOnly && prevRetry.claimedByWorker.compareAndSet(false, true)) {
                    prevRetry.isPrefetchOnly = false
                    try {
                        urgentStreamPool.execute {
                            try {
                                streamOrDownloadSegment(session, idx, prevRetry, isUrgent = true)
                            } catch (_: Throwable) {
                                prevRetry.finishFailure()
                            } finally {
                                session.inFlight.remove(idx, prevRetry)
                            }
                        }
                    } catch (_: RejectedExecutionException) {
                        session.inFlight.remove(idx, prevRetry)
                        prevRetry.finishFailure()
                    }
                }
                if (targetPending.streamTo(out, sendRange206Zero = isZeroStartRange, headerTimeoutMs = 8_000L, contentType = contentType) { triggerPrefetch(session, idx) }) {
                    triggerPrefetch(session, idx)
                    return
                }
            }
            writeError(socket, 502, "Segment Fetch Failed")
            return
        }

        // 3. HEAD hoặc Byte-Range khác 0- -> phát thẳng dạng stream (hỗ trợ cả segment 4K > 8MB, không buffer hết vào RAM)
        triggerPrefetch(session, idx)
        streamRangeOrHeadSegment(socket, session, idx, rangeHeader, isHead, contentType)
    }

    private fun applyUpstreamHeaders(
        reqBuilder: Request.Builder,
        headers: Map<String, String>,
        skipEncodingAndRange: Boolean = true
    ) {
        for ((rawKey, rawVal) in headers) {
            val k = rawKey.trim()
            val v = rawVal.trim()
            if (k.isEmpty() || v.isEmpty()) continue
            if (v.indexOf('\r') >= 0 || v.indexOf('\n') >= 0) continue
            if (k.equals("Host", ignoreCase = true) || k.equals("Content-Length", ignoreCase = true)) continue
            if (k.equals("Connection", ignoreCase = true) ||
                k.equals("Keep-Alive", ignoreCase = true) ||
                k.equals("Transfer-Encoding", ignoreCase = true)
            ) continue
            if (k.equals("Accept-Encoding", ignoreCase = true)) continue
            if (skipEncodingAndRange && k.equals("Range", ignoreCase = true)) continue
            runCatching { reqBuilder.header(k, v) }
        }
    }

    private fun fetchAuxBytes(
        url: String,
        headers: Map<String, String>,
        byteRange: Pair<Long, Long>?,
        isMap: Boolean = false
    ): FetchResult {
        val client = if (isMap) (streamClient ?: metaClient) else (metaClient ?: streamClient)
        client ?: return FetchResult(url, null)
        return try {
            val reqBuilder = Request.Builder().url(url).header("Accept-Encoding", "identity")
            if (byteRange != null) {
                reqBuilder.header("Range", "bytes=${byteRange.first}-${byteRange.second}")
            }
            applyUpstreamHeaders(reqBuilder, headers, skipEncodingAndRange = true)
            client.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) {
                    val isPerm = resp.code == 401 || resp.code == 403 || resp.code == 404 || resp.code == 410
                    return FetchResult(resp.request.url.toString(), null, permanentError = isPerm)
                }
                val body = resp.body ?: return FetchResult(resp.request.url.toString(), null)
                val finalUrl = resp.request.url.toString()
                if (byteRange == null) {
                    val cl = body.contentLength()
                    if (cl > MAX_AUX_FETCH_BYTES.toLong()) {
                        return FetchResult(finalUrl, null, permanentError = true)
                    }
                    val stream = body.byteStream()
                    val initCap = if (cl in 1..MAX_AUX_FETCH_BYTES.toLong()) cl.toInt() else 8 * 1024
                    val out = java.io.ByteArrayOutputStream(initCap)
                    val buf = ByteArray(16 * 1024)
                    var total = 0
                    while (true) {
                        val n = stream.read(buf)
                        if (n < 0) break
                        total += n
                        if (total > MAX_AUX_FETCH_BYTES) {
                            return FetchResult(finalUrl, null, permanentError = true)
                        }
                        out.write(buf, 0, n)
                    }
                    if (cl > 0L && total.toLong() < cl) {
                        return FetchResult(finalUrl, null)
                    }
                    val bytes = out.toByteArray().takeIf { it.isNotEmpty() }
                        ?: return FetchResult(finalUrl, null)
                    val pathLower = url.substringBefore('?').substringBefore('#').lowercase()
                    if (!pathLower.endsWith(".vtt") && bytes.size >= 7 && isTextErrorPayload(bytes, bytes.size, 0)) {
                        return FetchResult(finalUrl, null)
                    }
                    return FetchResult(finalUrl, bytes)
                }
                val wantLen = (byteRange.second - byteRange.first + 1L).coerceAtLeast(0L)
                if (wantLen == 0L || wantLen > MAX_AUX_FETCH_BYTES.toLong()) {
                    return FetchResult(finalUrl, null, permanentError = true)
                }
                val stream = body.byteStream()
                var skip = if (resp.code == 206) {
                    val respStart = parseContentRangeStart(resp)
                    if (respStart != null && respStart > byteRange.first) {
                        return FetchResult(finalUrl, null)
                    }
                    if (respStart != null) byteRange.first - respStart else 0L
                } else {
                    byteRange.first
                }
                val skipBuf = ByteArray(8192)
                while (skip > 0L) {
                    val n = stream.read(skipBuf, 0, minOf(skipBuf.size.toLong(), skip).toInt())
                    if (n < 0) return FetchResult(finalUrl, null)
                    skip -= n.toLong()
                }
                val out = ByteArray(wantLen.toInt())
                var read = 0
                while (read < out.size) {
                    val n = stream.read(out, read, out.size - read)
                    if (n < 0) break
                    read += n
                }
                if (read < out.size) return FetchResult(finalUrl, null)
                val pathLower = url.substringBefore('?').substringBefore('#').lowercase()
                if (!pathLower.endsWith(".vtt") && out.size >= 7 && isTextErrorPayload(out, out.size, 0)) {
                    return FetchResult(finalUrl, null)
                }
                FetchResult(finalUrl, out)
            }
        } catch (_: Exception) {
            FetchResult(url, null)
        }
    }

    private fun fetchAuxWithRetry(
        url: String,
        headers: Map<String, String>,
        byteRange: Pair<Long, Long>?,
        isMap: Boolean = false
    ): FetchResult {
        var last = FetchResult(url, null)
        val startedAt = System.currentTimeMillis()
        val backoffs = longArrayOf(150L, 350L)
        for (attempt in 0..backoffs.size) {
            val res = fetchAuxBytes(url, headers, byteRange, isMap = isMap)
            last = res
            if (res.bytes != null) return res
            if (res.permanentError || System.currentTimeMillis() - startedAt >= 8_000L) break
            if (attempt < backoffs.size) runCatching { Thread.sleep(backoffs[attempt]) }
        }
        return last
    }

    private fun storeAuxCache(session: PlaylistSession, idx: Int, bytes: ByteArray) {
        if (session.cleared || bytes.size > MAX_AUX_CACHE_BYTES) return
        while ((session.auxCache.size >= 64 ||
                session.auxCacheBytes.get() + bytes.size.toLong() > MAX_SESSION_AUX_CACHE_BYTES) &&
            session.auxCache.isNotEmpty()
        ) {
            val evictKey = session.auxCache.keys.firstOrNull { it != idx } ?: break
            session.auxCache.remove(evictKey)?.let { removed ->
                session.auxCacheBytes.addAndGet(-removed.size.toLong())
            }
        }
        val prev = session.auxCache.put(idx, bytes)
        val delta = bytes.size.toLong() - (prev?.size?.toLong() ?: 0L)
        session.auxCacheBytes.addAndGet(delta)
        if (session.cleared && session.auxCache.remove(idx, bytes)) {
            session.auxCacheBytes.addAndGet(-bytes.size.toLong())
        }
    }

    private fun prewarmAuxEntries(session: PlaylistSession) {
        val entries = session.media.auxEntries
        if (entries.isEmpty() || session.cleared) return
        val limit = minOf(entries.size, 2)
        for (auxIdx in 0 until limit) {
            if (session.auxCache.containsKey(auxIdx)) continue
            val entry = entries[auxIdx]
            val brLen = entry.byteRange?.let { (it.second - it.first + 1L).coerceAtLeast(0L) }
            if (brLen != null && brLen > MAX_AUX_CACHE_BYTES.toLong()) continue
            if (!session.auxInFlight.add(auxIdx)) continue
            try {
                prefetchPool.execute {
                    try {
                        if (session.cleared || session.auxCache.containsKey(auxIdx)) return@execute
                        val fetched = fetchAuxBytes(
                            entry.url,
                            session.activePrimaryHeaders,
                            entry.byteRange,
                            isMap = entry.isMap
                        )
                        val bytes = fetched.bytes ?: return@execute
                        storeAuxCache(session, auxIdx, bytes)
                    } catch (_: Throwable) {
                    } finally {
                        session.auxInFlight.remove(auxIdx)
                    }
                }
            } catch (_: RejectedExecutionException) {
                session.auxInFlight.remove(auxIdx)
            }
        }
    }

    private fun serveAux(socket: Socket, path: String, rangeHeader: String?, isHead: Boolean) {
        // /u/<sid>/<auxIdx>[.<ext>]
        val rest = path.removePrefix("/u/")
        val sid = rest.substringBefore('/').toIntOrNull()
        val idx = rest.substringAfter('/').substringBefore('.').toIntOrNull()
        val session = sid?.let { sessions[it] }
        val snap = session?.media
        val entry = if (snap != null && idx != null) snap.auxEntries.getOrNull(idx) else null
        if (session == null || snap == null || idx == null || entry == null) {
            writeError(socket, 404, "Aux Not Found")
            return
        }
        session.lastAccessAt = System.currentTimeMillis()
        val contentType = auxContentType(entry.url, entry.isMap)
        val cached = session.auxCache[idx]
        val body = if (cached != null) {
            cached
        } else {
            val canUseMirror = !session.usingFallbackPlaylist && !session.fallbackUpstreamUrl.isNullOrBlank()
            val useFallbackFirst = canUseMirror && session.preferFallback.get()
            val fbEntry = if (canUseMirror && (useFallbackFirst || session.fallbackLookupAttempted)) {
                if (!session.fallbackLookupAttempted) ensureFallbackSegUrls(session)
                if (session.fallbackSegUrls.size == snap.segUrls.size &&
                    session.fallbackAuxEntries.size == snap.auxEntries.size
                ) {
                    session.fallbackAuxEntries.getOrNull(idx)?.takeIf { it.isMap == entry.isMap }
                } else {
                    null
                }
            } else {
                null
            }
            var fetched = if (useFallbackFirst && fbEntry != null) {
                fetchAuxWithRetry(fbEntry.url, session.fallbackHeaders, fbEntry.byteRange, isMap = fbEntry.isMap)
            } else {
                fetchAuxWithRetry(entry.url, session.activePrimaryHeaders, entry.byteRange, isMap = entry.isMap)
            }
            if (fetched.bytes == null && canUseMirror) {
                if (useFallbackFirst && fbEntry != null) {
                    fetched = fetchAuxWithRetry(entry.url, session.activePrimaryHeaders, entry.byteRange, isMap = entry.isMap)
                } else if (!session.fallbackLookupAttempted) {
                    ensureFallbackSegUrls(session)
                    if (session.fallbackSegUrls.size == snap.segUrls.size &&
                        session.fallbackAuxEntries.size == snap.auxEntries.size
                    ) {
                        val resolvedFb = session.fallbackAuxEntries.getOrNull(idx)
                        if (resolvedFb != null && resolvedFb.isMap == entry.isMap) {
                            fetched = fetchAuxWithRetry(resolvedFb.url, session.fallbackHeaders, resolvedFb.byteRange, isMap = resolvedFb.isMap)
                        }
                    }
                } else if (fbEntry != null) {
                    fetched = fetchAuxWithRetry(fbEntry.url, session.fallbackHeaders, fbEntry.byteRange, isMap = fbEntry.isMap)
                }
            }
            val bytes = fetched.bytes ?: run {
                writeError(socket, 502, "Aux Fetch Failed")
                return
            }
            storeAuxCache(session, idx, bytes)
            bytes
        }
        writeBytes(socket, body, 0, contentType, rangeHeader, isHead)
    }

    private data class MasterVariant(
        val infLine: String,
        val absUrl: String,
        val isAudioOnly: Boolean,
        val effectiveHeight: Int,
        val rankHeight: Int,
        val effectivePixels: Long,
        val effectiveBandwidth: Long,
        val frameRate: Double
    )

    private fun rankMasterVariants(lines: List<String>, baseUrl: HttpUrl?): List<MasterVariant> {
        val variants = ArrayList<MasterVariant>()
        var pendingInfLine: String? = null
        for (rawLine in lines) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#EXT-X-STREAM-INF", ignoreCase = true)) {
                pendingInfLine = line
                continue
            }
            if (pendingInfLine != null && !line.startsWith("#")) {
                val inf = pendingInfLine
                pendingInfLine = null
                val abs = resolveUri(baseUrl, line)
                if (!abs.startsWith("http://", ignoreCase = true) &&
                    !abs.startsWith("https://", ignoreCase = true)
                ) {
                    continue
                }
                val resMatch = resolutionAttrRegex.find(inf)
                val w = resMatch?.groupValues?.getOrNull(1)?.toIntOrNull() ?: 0
                val h = resMatch?.groupValues?.getOrNull(2)?.toIntOrNull() ?: 0
                val hintH = resolutionFromHint(null, abs)
                val effH = if (h > 0) h else hintH
                val codecs = codecsAttrRegex.find(inf)?.groupValues?.getOrNull(1)?.lowercase().orEmpty()
                val hasVideoCodec = codecs.isEmpty() || codecs.split(',').any { c ->
                    val t = c.trim()
                    t.startsWith("avc") || t.startsWith("hvc") || t.startsWith("hev") ||
                        t.startsWith("dvh") || t.startsWith("dva") || t.startsWith("av01") ||
                        t.startsWith("vp09") || t.startsWith("vp9") || t.startsWith("vp8") ||
                        t.startsWith("mp4v")
                }
                val isAudioOnly = w == 0 && h == 0 && hintH == 0 && codecs.isNotEmpty() && !hasVideoCodec
                val bw = bandwidthAttrRegex.find(inf)?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                val avgBw = avgBandwidthAttrRegex.find(inf)?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                val effBw = if (avgBw > 0L) avgBw else bw
                val fps = frameRateAttrRegex.find(inf)?.groupValues?.getOrNull(1)?.toDoubleOrNull() ?: 0.0
                val rankH = when {
                    effH > 0 -> effH
                    isAudioOnly -> 0
                    effBw >= 8_000_000L -> 2160
                    effBw >= 2_500_000L -> 1080
                    effBw >= 1_000_000L -> 720
                    else -> 0
                }
                val effPixels = if (w > 0 && h > 0) {
                    w.toLong() * h.toLong()
                } else if (rankH > 0) {
                    (rankH.toLong() * 16L / 9L) * rankH.toLong()
                } else {
                    0L
                }
                variants.add(MasterVariant(inf, abs, isAudioOnly, effH, rankH, effPixels, effBw, fps))
            }
        }
        if (variants.isEmpty()) return emptyList()
        val videoVariants = variants.filterNot { it.isAudioOnly }.ifEmpty { variants }
        return videoVariants.sortedWith(
            compareByDescending<MasterVariant> { it.rankHeight }
                .thenByDescending { it.effectivePixels }
                .thenByDescending { it.effectiveBandwidth }
                .thenByDescending { it.effectiveHeight > 0 }
                .thenByDescending { it.frameRate }
        )
    }

    private fun rewritePlaylist(
        session: PlaylistSession,
        rawText: String,
        finalUrl: String,
        overrideHeaders: Map<String, String>? = null,
        overrideUsingFallback: Boolean? = null
    ): RewriteResult {
        val cleanText = rawText.removePrefix("\uFEFF")
        val effHeaders = overrideHeaders ?: session.activePrimaryHeaders
        val effUsingFallback = overrideUsingFallback ?: session.usingFallbackPlaylist
        val baseUrl = finalUrl.toHttpUrlOrNull()
        val lines = cleanText.lines()
        val port = listenPort

        // 1. Master playlist (#EXT-X-STREAM-INF)
        if (cleanText.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
            val headerLines = ArrayList<String>(lines.size)
            var pendingInfLine: String? = null
            for (rawLine in lines) {
                val line = rawLine.trim()
                if (line.isEmpty()) continue
                if (line.startsWith("#EXT-X-SESSION-KEY:", ignoreCase = true) ||
                    line.startsWith("#EXT-X-I-FRAME-STREAM-INF:", ignoreCase = true)
                ) {
                    continue
                }
                if (line.startsWith("#EXT-X-MEDIA:", ignoreCase = true) && line.contains("URI=\"", ignoreCase = true)) {
                    val replaced = keyOrMapUriRegex.replace(line) { m ->
                        val abs = resolveUri(baseUrl, m.groupValues[1])
                        if (!abs.startsWith("http://", ignoreCase = true) &&
                            !abs.startsWith("https://", ignoreCase = true)
                        ) {
                            m.value
                        } else {
                            val childSid = registerSession(abs, effHeaders)
                            if (childSid == session.id || sessions[childSid]?.childSessionIds?.contains(session.id) == true) {
                                m.value
                            } else {
                                session.childSessionIds.add(childSid)
                                "URI=\"http://127.0.0.1:$port/p/$childSid/index.m3u8\""
                            }
                        }
                    }
                    headerLines.add(replaced)
                    continue
                }
                if (line.startsWith("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    pendingInfLine = line
                    continue
                }
                if (pendingInfLine != null && !line.startsWith("#")) {
                    pendingInfLine = null
                    continue
                }
                headerLines.add(line)
            }
            // Ưu tiên độ phân giải thực tế (tránh bản 480p gắn nhãn đè lên bản thiếu nhãn 8Mbps), dùng AVERAGE-BANDWIDTH và FRAME-RATE khi bằng nhau
            val ranked = rankMasterVariants(lines, baseUrl)
            if (ranked.isEmpty()) {
                return RewriteResult(headerLines.joinToString("\n"), media = null)
            }

            val best = ranked.firstOrNull {
                !it.absUrl.equals(finalUrl, ignoreCase = true) &&
                    !it.absUrl.equals(session.upstreamUrl, ignoreCase = true)
            } ?: return RewriteResult(headerLines.joinToString("\n"), media = null)

            val bestSid = registerSession(best.absUrl, effHeaders)
            if (bestSid == session.id || sessions[bestSid]?.childSessionIds?.contains(session.id) == true) {
                return RewriteResult(headerLines.joinToString("\n"), media = null)
            }
            session.childSessionIds.add(bestSid)
            val fallbacks = ranked.map { it.absUrl }
                .filter {
                    it != best.absUrl &&
                        !it.equals(finalUrl, ignoreCase = true) &&
                        !it.equals(session.upstreamUrl, ignoreCase = true)
                }
                .distinct()
            sessions[bestSid]?.let { child ->
                child.variantFallbackUrls = fallbacks
                val validMasterFb = !effUsingFallback &&
                    !session.fallbackUpstreamUrl.isNullOrBlank() &&
                    session.fallbackUpstreamUrl != session.upstreamUrl &&
                    session.fallbackUpstreamUrl != finalUrl &&
                    session.fallbackUpstreamUrl != best.absUrl
                if (validMasterFb) {
                    child.masterFallbackUrl = session.fallbackUpstreamUrl
                    child.masterFallbackHeaders = session.fallbackHeaders
                } else {
                    child.masterFallbackUrl = null
                    child.masterFallbackHeaders = emptyMap()
                }
            }

            val out = ArrayList<String>(headerLines.size + 2)
            out.addAll(headerLines)
            out.add(best.infLine)
            out.add("http://127.0.0.1:$port/p/$bestSid/index.m3u8")

            return RewriteResult(
                text = out.joinToString("\n"),
                media = MediaSnapshot(isVod = false, isMaster = true),
                prewarmChildSid = bestSid
            )
        }

        // 2. Media playlist (#EXTINF:)
        return rewriteMediaPlaylist(session, lines, baseUrl)
    }

    private data class SegmentEntry(
        val resolvedUri: String,
        val durationSec: Double,
        val tags: List<String>,
        val byteRange: Pair<Long, Long>? = null
    )

    private class MediaSection {
        val segments = ArrayList<SegmentEntry>()
        val postTags = ArrayList<String>()
        var totalDuration = 0.0
    }

    private data class ParsedMediaPlaylist(
        val headerLines: List<String>,
        val survivingSections: List<MediaSection>,
        val hasEndList: Boolean,
        val hasMapTag: Boolean
    )

    private data class ParsedFallbackPlaylist(
        val segUrls: List<String>,
        val segByteRanges: List<Pair<Long, Long>?>,
        val auxEntries: List<AuxEntry>,
        val hasEncryption: Boolean = false,
        val hasMapTag: Boolean = false,
        val isFmp4: Boolean = false
    )

    private fun isFallbackCompatible(media: MediaSnapshot, fb: ParsedFallbackPlaylist): Boolean =
        fb.segUrls.size == media.segUrls.size &&
            fb.hasEncryption == media.hasEncryption &&
            fb.hasMapTag == media.hasMapTag &&
            fb.isFmp4 == media.isFmp4 &&
            fb.auxEntries.size == media.auxEntries.size &&
            fb.auxEntries.indices.all { i -> fb.auxEntries[i].isMap == media.auxEntries[i].isMap }

    private fun parseByteRangeSpec(spec: String, defaultStart: Long?): Pair<Long, Long>? {
        val clean = spec.trim().trim('"')
        if (clean.isEmpty()) return null
        val lenStr = clean.substringBefore('@').trim()
        val length = lenStr.toLongOrNull()?.takeIf { it > 0L } ?: return null
        val start = if (clean.contains('@')) {
            clean.substringAfter('@').trim().toLongOrNull()?.takeIf { it >= 0L } ?: return null
        } else {
            defaultStart?.takeIf { it >= 0L } ?: return null
        }
        if (length - 1L > Long.MAX_VALUE - start) return null
        return start to (start + length - 1L)
    }

    private fun segmentExtension(url: String, isFmp4Hint: Boolean): String {
        val path = url.substringBefore('?').substringBefore('#').lowercase()
        return when {
            path.endsWith(".m4s") -> "m4s"
            path.endsWith(".mp4") -> "mp4"
            path.endsWith(".m4a") -> "m4a"
            path.endsWith(".m4v") -> "m4v"
            path.endsWith(".cmfv") -> "cmfv"
            path.endsWith(".cmfa") -> "cmfa"
            path.endsWith(".aac") -> "aac"
            path.endsWith(".vtt") -> "vtt"
            path.endsWith(".ts") -> "ts"
            isFmp4Hint -> "m4s"
            else -> "ts"
        }
    }

    private fun segmentContentType(extOrUrl: String, isFmp4Hint: Boolean = false): String {
        val ext = if (extOrUrl.contains('/') || extOrUrl.contains('.')) {
            segmentExtension(extOrUrl, isFmp4Hint)
        } else {
            extOrUrl.lowercase()
        }
        return when (ext) {
            "m4s", "mp4", "m4v", "cmfv" -> "video/mp4"
            "m4a", "cmfa" -> "audio/mp4"
            "aac" -> "audio/aac"
            "vtt" -> "text/vtt; charset=utf-8"
            else -> if (isFmp4Hint) "video/mp4" else "video/mp2t"
        }
    }

    private fun auxContentType(url: String, isMap: Boolean): String {
        val path = url.substringBefore('?').substringBefore('#').lowercase()
        return when {
            path.endsWith(".m4a") || path.endsWith(".cmfa") -> "audio/mp4"
            isMap || path.endsWith(".mp4") || path.endsWith(".m4s") ||
                path.endsWith(".m4v") || path.endsWith(".cmfv") -> "video/mp4"
            path.endsWith(".vtt") -> "text/vtt; charset=utf-8"
            else -> "application/octet-stream"
        }
    }

    private fun auxExtension(url: String, isMap: Boolean): String {
        val path = url.substringBefore('?').substringBefore('#').lowercase()
        return when {
            isMap && path.endsWith(".mp4") -> ".mp4"
            isMap && path.endsWith(".m4s") -> ".m4s"
            isMap -> ".mp4"
            path.endsWith(".vtt") -> ".vtt"
            else -> ""
        }
    }

    private fun keyFormatOf(keyTag: String): String =
        keyFormatAttrRegex.find(keyTag)?.groupValues?.getOrNull(1)?.trim()?.lowercase().orEmpty()
            .ifEmpty { "identity" }

    private fun isUnsupportedLlHlsTag(line: String): Boolean =
        line.startsWith("#EXT-X-PART:", ignoreCase = true) ||
            line.startsWith("#EXT-X-PRELOAD-HINT:", ignoreCase = true) ||
            line.startsWith("#EXT-X-PART-INF:", ignoreCase = true) ||
            line.startsWith("#EXT-X-RENDITION-REPORT:", ignoreCase = true) ||
            line.startsWith("#EXT-X-SERVER-CONTROL:", ignoreCase = true)

    private fun parseAndFilterMediaPlaylist(lines: List<String>, baseUrl: HttpUrl?): ParsedMediaPlaylist {
        val headerLines = ArrayList<String>()
        val sections = ArrayList<MediaSection>()
        var currentSection = MediaSection()
        val pendingTags = ArrayList<String>()
        val carryStickyKeys = LinkedHashMap<String, String>()
        var carryStickyMap: String? = null
        val byteRangeCursorByUri = HashMap<String, Long>()
        var hasEndList = false
        var startedBody = false

        for (rawLine in lines) {
            val line = rawLine.trim()
            if (line.isEmpty() || isUnsupportedLlHlsTag(line)) continue
            if (line.equals("#EXT-X-ENDLIST", ignoreCase = true)) {
                hasEndList = true
                continue
            }
            if (!startedBody &&
                !line.startsWith("#EXTINF", ignoreCase = true) &&
                !line.equals("#EXT-X-DISCONTINUITY", ignoreCase = true) &&
                !line.startsWith("#EXT-X-KEY", ignoreCase = true) &&
                !line.startsWith("#EXT-X-MAP", ignoreCase = true) &&
                !line.startsWith("#EXT-X-BYTERANGE", ignoreCase = true)
            ) {
                headerLines.add(line)
                continue
            }
            startedBody = true

            if (line.equals("#EXT-X-DISCONTINUITY", ignoreCase = true)) {
                if (currentSection.segments.isNotEmpty()) {
                    currentSection.postTags.addAll(pendingTags)
                    pendingTags.clear()
                    sections.add(currentSection)
                    currentSection = MediaSection()
                } else if (pendingTags.isNotEmpty()) {
                    // Carry stateful KEY (per KEYFORMAT) and MAP tags declared in an empty section across discontinuity
                    for (t in pendingTags) {
                        if (t.startsWith("#EXT-X-KEY", ignoreCase = true)) {
                            carryStickyKeys[keyFormatOf(t)] = t
                        } else if (t.startsWith("#EXT-X-MAP", ignoreCase = true)) {
                            carryStickyMap = t
                        }
                    }
                    pendingTags.clear()
                }
                continue
            }

            if (line.startsWith("#")) {
                pendingTags.add(line)
            } else {
                val abs = resolveUri(baseUrl, line)
                val dur = pendingTags.lastOrNull { it.startsWith("#EXTINF:", ignoreCase = true) }
                    ?.substringAfter(':')
                    ?.substringBefore(',')
                    ?.toDoubleOrNull() ?: 0.0
                val brTag = pendingTags.lastOrNull { it.startsWith("#EXT-X-BYTERANGE:", ignoreCase = true) }
                val byteRange = brTag?.let { tag ->
                    val spec = tag.substringAfter(':').trim()
                    val parsed = parseByteRangeSpec(spec, byteRangeCursorByUri[abs])
                    if (parsed != null) {
                        byteRangeCursorByUri[abs] = parsed.second + 1L
                    }
                    parsed
                }
                val segTags = ArrayList<String>(carryStickyKeys.size + 1 + pendingTags.size)
                if (carryStickyKeys.isNotEmpty() || carryStickyMap != null) {
                    val presentKeyFormats = HashSet<String>()
                    var hasMap = false
                    for (t in pendingTags) {
                        if (t.startsWith("#EXT-X-KEY", ignoreCase = true)) {
                            presentKeyFormats.add(keyFormatOf(t))
                        } else if (t.startsWith("#EXT-X-MAP", ignoreCase = true)) {
                            hasMap = true
                        }
                    }
                    for ((fmt, ct) in carryStickyKeys) {
                        if (fmt !in presentKeyFormats) segTags.add(ct)
                    }
                    val sm = carryStickyMap
                    if (sm != null && !hasMap) segTags.add(sm)
                    carryStickyKeys.clear()
                    carryStickyMap = null
                }
                for (t in pendingTags) {
                    if (!t.startsWith("#EXT-X-BYTERANGE:", ignoreCase = true)) {
                        segTags.add(t)
                    }
                }
                currentSection.segments.add(SegmentEntry(abs, dur, segTags, byteRange))
                currentSection.totalDuration += dur
                pendingTags.clear()
            }
        }
        if (currentSection.segments.isNotEmpty() || pendingTags.isNotEmpty()) {
            currentSection.postTags.addAll(pendingTags)
            sections.add(currentSection)
        }

        val nonEmptySections = sections.filter { it.segments.isNotEmpty() }
        val surviving = filterAdSections(sections)
        val adjustedHeaders = if (nonEmptySections.isNotEmpty() && surviving.isNotEmpty() && surviving[0] !== nonEmptySections[0]) {
            var droppedLeading = 0
            for (sec in nonEmptySections) {
                if (sec === surviving[0]) break
                droppedLeading += sec.segments.size
            }
            if (droppedLeading > 0) {
                headerLines.map { h ->
                    if (h.startsWith("#EXT-X-MEDIA-SEQUENCE:", ignoreCase = true)) {
                        val seqVal = h.substringAfter(':').trim().toLongOrNull()
                        if (seqVal != null) "#EXT-X-MEDIA-SEQUENCE:${seqVal + droppedLeading.toLong()}" else h
                    } else {
                        h
                    }
                }
            } else {
                headerLines
            }
        } else {
            headerLines
        }
        val hasMapTag = surviving.any { sec ->
            sec.segments.any { seg ->
                seg.tags.any { it.startsWith("#EXT-X-MAP", ignoreCase = true) }
            }
        }
        return ParsedMediaPlaylist(adjustedHeaders, surviving, hasEndList, hasMapTag)
    }

    private fun parseMediaFallback(rawText: String, baseUrl: HttpUrl?): ParsedFallbackPlaylist {
        val cleanText = rawText.trimStart { it.isWhitespace() || it == '\uFEFF' }
        val firstLine = cleanText.lineSequence().map { it.trim() }.firstOrNull { it.isNotEmpty() }
        if (firstLine == null || !firstLine.startsWith("#EXTM3U", ignoreCase = true) ||
            cleanText.contains("#ENC-AESGCM", ignoreCase = true) ||
            cleanText.contains("#EXT-X-STREAM-INF", ignoreCase = true)
        ) {
            return ParsedFallbackPlaylist(emptyList(), emptyList(), emptyList())
        }
        val parsed = parseAndFilterMediaPlaylist(cleanText.lines(), baseUrl)
        val total = parsed.survivingSections.sumOf { it.segments.size }
        val urls = ArrayList<String>(total)
        val ranges = ArrayList<Pair<Long, Long>?>(total)
        val auxList = ArrayList<AuxEntry>()
        val auxIndexMap = HashMap<String, Int>()
        var anyFmp4 = parsed.hasMapTag
        for (sec in parsed.survivingSections) {
            for (seg in sec.segments) {
                urls.add(seg.resolvedUri)
                ranges.add(seg.byteRange)
                val ext = segmentExtension(seg.resolvedUri, parsed.hasMapTag)
                if (ext == "m4s" || ext == "mp4" || ext == "m4a" || ext == "m4v" || ext == "cmfv" || ext == "cmfa") {
                    anyFmp4 = true
                }
                for (tag in seg.tags) {
                    rewriteAuxTagUri(tag, baseUrl, auxList, auxIndexMap, 0, 0)
                }
            }
        }
        return ParsedFallbackPlaylist(
            segUrls = urls,
            segByteRanges = ranges,
            auxEntries = auxList,
            hasEncryption = rawTextHasKey(parsed.survivingSections),
            hasMapTag = parsed.hasMapTag,
            isFmp4 = anyFmp4
        )
    }

    private fun rewriteMediaPlaylist(
        session: PlaylistSession,
        lines: List<String>,
        baseUrl: HttpUrl?
    ): RewriteResult {
        val parsed = parseAndFilterMediaPlaylist(lines, baseUrl)
        val survivingSections = parsed.survivingSections
        val segList = ArrayList<String>()
        val brList = ArrayList<Pair<Long, Long>?>()
        val ctList = ArrayList<String>()
        val fmp4List = ArrayList<Boolean>()
        val auxList = ArrayList<AuxEntry>()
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
                brList.add(seg.byteRange)
                val ext = segmentExtension(seg.resolvedUri, parsed.hasMapTag)
                val ct = segmentContentType(ext, parsed.hasMapTag)
                val segFmp4 = parsed.hasMapTag || ext == "m4s" || ext == "mp4" || ext == "m4a" || ext == "m4v" || ext == "cmfv" || ext == "cmfa"
                ctList.add(ct)
                fmp4List.add(segFmp4)
                for (tag in seg.tags) {
                    out.add(rewriteAuxTagUri(tag, baseUrl, auxList, auxIndexMap, session.id, port))
                }
                out.add("http://127.0.0.1:$port/s/${session.id}/$segIndex.$ext")
            }
        }
        if (parsed.hasEndList) {
            out.add("#EXT-X-ENDLIST")
        }

        val media = if (segList.isNotEmpty()) {
            MediaSnapshot(
                isVod = parsed.hasEndList,
                isMaster = false,
                hasMapTag = parsed.hasMapTag,
                isFmp4 = parsed.hasMapTag || fmp4List.any { it },
                hasEncryption = rawTextHasKey(survivingSections),
                auxEntries = auxList,
                segUrls = segList,
                segByteRanges = brList,
                segContentTypes = ctList,
                segIsFmp4 = fmp4List
            )
        } else {
            null
        }
        return RewriteResult(out.joinToString("\n"), media)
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

    private fun isImplicitIvIdentityKey(keyTag: String): Boolean {
        if (keyFormatOf(keyTag) != "identity") return false
        if (keyTag.contains("METHOD=NONE", ignoreCase = true)) return false
        return !keyIvAttrRegex.containsMatchIn(keyTag)
    }

    private fun filterAdSections(sections: List<MediaSection>): List<MediaSection> {
        val nonEmpty = sections.filter { it.segments.isNotEmpty() }
        if (nonEmpty.size < 2) return nonEmpty

        val isAdSection = BooleanArray(nonEmpty.size) { i ->
            nonEmpty[i].segments.all { adUrlRegex.containsMatchIn(it.resolvedUri) }
        }
        // RFC 8216: dropping a section before a kept segment encrypted without an explicit IV shifts its implicit media-sequence IV
        var maxKeptImplicitIvIdx = -1
        var scanIdentityKey: String? = null
        for ((idx, sec) in nonEmpty.withIndex()) {
            for (seg in sec.segments) {
                for (t in seg.tags) {
                    if (t.startsWith("#EXT-X-KEY:", ignoreCase = true) && keyFormatOf(t) == "identity") {
                        scanIdentityKey = t
                    }
                }
                if (!isAdSection[idx]) {
                    val key = scanIdentityKey
                    if (key != null && isImplicitIvIdentityKey(key)) {
                        maxKeptImplicitIvIdx = idx
                    }
                }
            }
        }

        // Chỉ cắt các cụm khớp rõ ràng đường dẫn quảng cáo để tránh xóa nhầm đoạn phim thật
        val kept = ArrayList<MediaSection>(nonEmpty.size)
        val activeKeys = LinkedHashMap<String, String>()
        var activeMap: String? = null
        var droppedSinceLastKept = false
        for ((idx, sec) in nonEmpty.withIndex()) {
            if (isAdSection[idx] && idx > maxKeptImplicitIvIdx) {
                // RFC 8216: KEY/MAP state persists across discontinuity even if this ad section is dropped
                for (seg in sec.segments) {
                    for (t in seg.tags) {
                        if (t.startsWith("#EXT-X-KEY:", ignoreCase = true)) {
                            activeKeys[keyFormatOf(t)] = t
                        } else if (t.startsWith("#EXT-X-MAP:", ignoreCase = true)) {
                            activeMap = t
                        }
                    }
                }
                droppedSinceLastKept = true
                continue
            }
            if (droppedSinceLastKept && (activeKeys.isNotEmpty() || activeMap != null)) {
                val first = sec.segments[0]
                val presentKeyFormats = HashSet<String>()
                var hasMap = false
                for (t in first.tags) {
                    if (t.startsWith("#EXT-X-KEY:", ignoreCase = true)) {
                        presentKeyFormats.add(keyFormatOf(t))
                    } else if (t.startsWith("#EXT-X-MAP:", ignoreCase = true)) {
                        hasMap = true
                    }
                }
                val prepend = ArrayList<String>()
                for ((fmt, kt) in activeKeys) {
                    if (fmt !in presentKeyFormats) prepend.add(kt)
                }
                val am = activeMap
                if (am != null && !hasMap) prepend.add(am)
                if (prepend.isNotEmpty()) {
                    prepend.addAll(first.tags)
                    sec.segments[0] = first.copy(tags = prepend)
                }
            }
            droppedSinceLastKept = false
            for (seg in sec.segments) {
                for (t in seg.tags) {
                    if (t.startsWith("#EXT-X-KEY:", ignoreCase = true)) {
                        activeKeys[keyFormatOf(t)] = t
                    } else if (t.startsWith("#EXT-X-MAP:", ignoreCase = true)) {
                        activeMap = t
                    }
                }
            }
            kept.add(sec)
        }
        return if (kept.isNotEmpty()) kept else nonEmpty
    }

    private fun rewriteAuxTagUri(
        tag: String,
        baseUrl: HttpUrl?,
        auxList: MutableList<AuxEntry>,
        auxIndexMap: MutableMap<String, Int>,
        sid: Int,
        port: Int
    ): String {
        val isKey = tag.startsWith("#EXT-X-KEY", ignoreCase = true)
        val isMap = tag.startsWith("#EXT-X-MAP", ignoreCase = true)
        if ((!isKey && !isMap) || !tag.contains("URI=\"", ignoreCase = true)) {
            return tag
        }
        val mapByteRange = if (isMap) {
            byteRangeAttrRegex.find(tag)?.groupValues?.getOrNull(1)?.let { spec ->
                // RFC 8216: #EXT-X-MAP BYTERANGE without @offset defaults to offset 0
                parseByteRangeSpec(spec, defaultStart = 0L)
            }
        } else {
            null
        }
        var rewritten = keyOrMapUriRegex.replace(tag) { m ->
            val abs = resolveUri(baseUrl, m.groupValues[1])
            if (!abs.startsWith("http://", ignoreCase = true) &&
                !abs.startsWith("https://", ignoreCase = true)
            ) {
                return@replace m.value
            }
            val mapKey = if (mapByteRange != null) "$abs|${mapByteRange.first}-${mapByteRange.second}" else abs
            val auxIdx = auxIndexMap[mapKey] ?: auxList.size.also { idx ->
                auxList.add(AuxEntry(abs, mapByteRange, isMap))
                auxIndexMap[mapKey] = idx
            }
            val ext = auxExtension(abs, isMap)
            "URI=\"http://127.0.0.1:$port/u/$sid/$auxIdx$ext\""
        }
        if (mapByteRange != null) {
            rewritten = stripByteRangeAttrRegex.replace(rewritten, "")
        }
        return rewritten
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
        val total = session.media.segUrls.size
        if (total == 0 || maxToSchedule <= 0) return
        if (currentIdx < 0 && session.media.auxEntries.isNotEmpty()) {
            prewarmAuxEntries(session)
        }
        val lookahead = lookaheadFor(session)
        trimSessionState(session, currentIdx, lookahead)
        // Với allowParkWhenPrefetch=false, prefetch segment vượt trần cache luôn bị hủy sau khi nhận header/tràn ngưỡng
        // gây xả băng thông, reset stream HTTP/2 và race ngủ 150ms trên mọi phân đoạn 1080p/4K lớn (vd. 5.8-17.9MB)
        if (session.avgSegBytes.get() > MAX_CACHE_SINGLE_SEGMENT_BYTES) return
        val skipBefore = session.skipPrefetchBeforeIdx
        if (skipBefore >= 0 && currentIdx + 1 < skipBefore) return

        val start = (currentIdx + 1).coerceAtLeast(0)
        val end = minOf(total - 1, start + lookahead - 1)
        var scheduled = 0
        for (idx in start..end) {
            if (scheduled >= maxToSchedule) break
            if (session.segCache.containsKey(idx) || session.inFlight.containsKey(idx)) continue
            if (totalCachedBytes.get() + totalInFlightBytes.get() >= MAX_TOTAL_CACHE_BYTES) {
                val reserve = maxOf(session.avgSegBytes.get(), 1_500_000L).coerceAtMost(MAX_TOTAL_CACHE_BYTES)
                val inFlight = totalInFlightBytes.get().coerceAtLeast(0L)
                val needed = if (reserve > Long.MAX_VALUE - inFlight) MAX_TOTAL_CACHE_BYTES else reserve + inFlight
                ensureCacheBudget(needed, preferOtherSessionId = session.id)
                if (totalCachedBytes.get() + totalInFlightBytes.get() >= MAX_TOTAL_CACHE_BYTES) break
            }
            scheduleSegmentFetch(session, idx)
            scheduled++
        }
    }

    private fun scheduleSegmentFetch(session: PlaylistSession, idx: Int): PendingSegment {
        session.inFlight[idx]?.let { return it }
        // Không park prefetch vượt trần cache để tránh giữ chết thread prefetchPool (4 luồng) và HTTP/2 stream tới 10s
        val pending = PendingSegment(allowParkWhenPrefetch = false).apply { isPrefetchOnly = true }
        val prev = session.inFlight.putIfAbsent(idx, pending)
        if (prev != null) return prev

        prefetchPool.execute {
            if (!pending.claimedByWorker.compareAndSet(false, true)) return@execute
            try {
                if (session.cleared || pending.cancelled.get()) {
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

    private fun parseContentRangeStart(resp: okhttp3.Response): Long? {
        val cr = resp.header("Content-Range")?.trim() ?: return null
        if (!cr.startsWith("bytes ", ignoreCase = true)) return null
        val rangePart = cr.substring(6).trim().substringBefore('/').trim()
        if (rangePart.startsWith("*")) return null
        return rangePart.substringBefore('-').trim().toLongOrNull()?.takeIf { it >= 0L }
    }

    private fun parseContentRangeEnd(resp: okhttp3.Response): Long? {
        val cr = resp.header("Content-Range")?.trim() ?: return null
        if (!cr.startsWith("bytes ", ignoreCase = true)) return null
        val rangePart = cr.substring(6).trim().substringBefore('/').trim()
        if (rangePart.startsWith("*") || !rangePart.contains('-')) return null
        return rangePart.substringAfter('-').trim().toLongOrNull()?.takeIf { it >= 0L }
    }

    private fun readBoxSize(bytes: ByteArray, length: Int, off: Int): Long {
        if (off < 0 || off + 8 > length) return -1L
        val s = ((bytes[off].toLong() and 0xFFL) shl 24) or
            ((bytes[off + 1].toLong() and 0xFFL) shl 16) or
            ((bytes[off + 2].toLong() and 0xFFL) shl 8) or
            (bytes[off + 3].toLong() and 0xFFL)
        if (s >= 8L) return s
        if (s == 1L && off + 16 <= length) {
            var ext = 0L
            for (i in 8 until 16) ext = (ext shl 8) or (bytes[off + i].toLong() and 0xFFL)
            return if (ext >= 16L) ext else -1L
        }
        return -1L
    }

    private fun isKnownFmp4TypeAt(bytes: ByteArray, off: Int): Boolean {
        val t0 = bytes[off + 4].toInt() and 0xFF
        val t1 = bytes[off + 5].toInt() and 0xFF
        val t2 = bytes[off + 6].toInt() and 0xFF
        val t3 = bytes[off + 7].toInt() and 0xFF
        return (t0 == 'f'.code && t1 == 't'.code && t2 == 'y'.code && t3 == 'p'.code) ||
            (t0 == 's'.code && t1 == 't'.code && t2 == 'y'.code && t3 == 'p'.code) ||
            (t0 == 'm'.code && t1 == 'o'.code && t2 == 'o'.code && t3 == 'f'.code) ||
            (t0 == 'm'.code && t1 == 'o'.code && t2 == 'o'.code && t3 == 'v'.code) ||
            (t0 == 's'.code && t1 == 'i'.code && t2 == 'd'.code && t3 == 'x'.code) ||
            (t0 == 'e'.code && t1 == 'm'.code && t2 == 's'.code && t3 == 'g'.code)
    }

    private fun isFmp4BoxAt(bytes: ByteArray, length: Int, off: Int, strict: Boolean = false): Boolean {
        if (off < 0 || off + 8 > length) return false
        val size = readBoxSize(bytes, length, off)
        if (size < 8L || !isKnownFmp4TypeAt(bytes, off)) return false
        if (!strict) return true
        val isFtyp = bytes[off + 4] == 'f'.code.toByte() && bytes[off + 5] == 't'.code.toByte() &&
            bytes[off + 6] == 'y'.code.toByte() && bytes[off + 7] == 'p'.code.toByte()
        if (isFtyp && size in 16L..256L) return true
        // Nếu không phải ftyp rõ ràng thì kiểm tra hộp kế tiếp ngay sau box hiện tại để tránh khớp giả trong metadata ảnh
        if (size > (length - off - 8).toLong()) return false
        val nextOff = off + size.toInt()
        val nextSize = readBoxSize(bytes, length, nextOff)
        if (nextSize < 8L) return false
        val nextIsMdat = bytes[nextOff + 4] == 'm'.code.toByte() && bytes[nextOff + 5] == 'd'.code.toByte() &&
            bytes[nextOff + 6] == 'a'.code.toByte() && bytes[nextOff + 7] == 't'.code.toByte()
        return nextIsMdat || isKnownFmp4TypeAt(bytes, nextOff)
    }

    private fun isWebVttHeader(bytes: ByteArray, length: Int): Boolean {
        if (length < 6) return false
        val sample = String(bytes, 0, minOf(length, 16), Charsets.US_ASCII)
        return sample.startsWith("WEBVTT")
    }

    private fun readPrefixScan(
        session: PlaylistSession,
        bodyStream: java.io.InputStream,
        upstreamLen: Long,
        isFmp4Hint: Boolean = false,
        allowImageStrip: Boolean = true
    ): PrefixScan {
        val firstBuf = ByteArray(4096)
        var prefixLen = 0
        while (prefixLen < 512) {
            val n = bodyStream.read(firstBuf, prefixLen, firstBuf.size - prefixLen)
            if (n < 0) break
            prefixLen += n
            val isRawTs = prefixLen >= 16 && firstBuf[0] == 0x47.toByte() && !hasImageHeader(firstBuf, prefixLen)
            val isFmp4 = prefixLen >= 8 && isFmp4BoxAt(firstBuf, prefixLen, 0)
            val isVtt = prefixLen >= 6 && isWebVttHeader(firstBuf, prefixLen)
            val isId3 = prefixLen >= 3 && firstBuf[0] == 'I'.code.toByte() && firstBuf[1] == 'D'.code.toByte() && firstBuf[2] == '3'.code.toByte()
            if ((prefixLen >= 64 || isRawTs || isFmp4 || isVtt || isId3) && (!allowImageStrip || !hasImageHeader(firstBuf, prefixLen))) break
        }
        if (prefixLen <= 0) {
            return PrefixScan(firstBuf, 0, 0, dummyImage = false, textError = false)
        }

        val isEncrypted = session.media.hasEncryption
        if (!allowImageStrip || isEncrypted) {
            val isImgEnc = isEncrypted && hasImageHeader(firstBuf, prefixLen)
            // firstBuf tối đa 4KB nên chỉ coi là ảnh rỗng nếu tổng length nhỏ hoặc EOF < 512B khi chưa rõ length
            val dummyEnc = isImgEnc && ((upstreamLen in 1L..32768L) || (upstreamLen <= 0L && prefixLen < 512))
            val textErr = prefixLen >= 7 && isTextErrorPayload(firstBuf, prefixLen, 0)
            return PrefixScan(firstBuf, prefixLen, 0, dummyImage = dummyEnc, textError = textErr)
        }

        val prefixBytes: ByteArray
        var offset = 0
        var hitEof = false
        val firstIsImg = hasImageHeader(firstBuf, prefixLen)
        val rawMediaAtZeroEarly = (!firstIsImg && isTsSyncAt(firstBuf, prefixLen, 0)) ||
            isFmp4BoxAt(firstBuf, prefixLen, 0) ||
            isWebVttHeader(firstBuf, prefixLen)
        if (!rawMediaAtZeroEarly && firstIsImg) {
            offset = findMediaOffset(firstBuf, prefixLen, isFmp4Hint, atEof = false)
            if (offset > 0) {
                prefixBytes = firstBuf
            } else {
                val maxCap = if (upstreamLen < 0L || upstreamLen > 65536L) MAX_IMAGE_PREFIX_SCAN_BYTES else 65536
                var cap = ByteArray(65536)
                System.arraycopy(firstBuf, 0, cap, 0, prefixLen)
                var totalPrefix = prefixLen
                var nextCheck = maxOf(1024, totalPrefix)
                while (totalPrefix < maxCap) {
                    if (totalPrefix >= cap.size) {
                        cap = cap.copyOf(minOf(cap.size * 2, maxCap))
                    }
                    val stepRead = if (totalPrefix >= 65536) 16384 else 8192
                    val n = bodyStream.read(cap, totalPrefix, minOf(stepRead, cap.size - totalPrefix))
                    if (n < 0) {
                        hitEof = true
                        break
                    }
                    totalPrefix += n
                    if (totalPrefix >= nextCheck) {
                        offset = findMediaOffset(cap, totalPrefix, isFmp4Hint, atEof = false)
                        if (offset > 0) break
                        nextCheck = totalPrefix + stepRead
                    }
                }
                if (offset == 0) offset = findMediaOffset(cap, totalPrefix, isFmp4Hint, atEof = hitEof)
                prefixBytes = cap
                prefixLen = totalPrefix
            }
        } else {
            prefixBytes = firstBuf
        }

        val prefixIsImg = hasImageHeader(prefixBytes, prefixLen)
        val rawMediaAtZero = offset == 0 && (
            (!prefixIsImg && isTsSyncAt(prefixBytes, prefixLen, 0)) ||
                isFmp4BoxAt(prefixBytes, prefixLen, 0) ||
                isWebVttHeader(prefixBytes, prefixLen)
            )
        val isImg = !rawMediaAtZero && prefixIsImg
        val dummyImage = offset == 0 && isImg
        val textError = isTextErrorPayload(prefixBytes, prefixLen, offset)
        return PrefixScan(prefixBytes, prefixLen, offset, dummyImage, textError)
    }

    private fun write416(socket: Socket, totalLen: Long) {
        val hdr = "HTTP/1.1 416 Range Not Satisfiable\r\n" +
            "Content-Range: bytes */${maxOf(totalLen, 0L)}\r\n" +
            "Content-Length: 0\r\n" +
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
        isPartial: Boolean,
        contentType: String = "video/mp2t"
    ) {
        val hdr = if (isPartial && actualLen > 0L) {
            val totalStr = if (payloadLen > 0L) payloadLen.toString() else "*"
            "HTTP/1.1 206 Partial Content\r\n" +
                "Content-Type: $contentType\r\n" +
                "Content-Length: $actualLen\r\n" +
                "Content-Range: bytes $start-${start + actualLen - 1L}/$totalStr\r\n" +
                "Accept-Ranges: bytes\r\n" +
                "Cache-Control: no-store\r\n" +
                "Connection: close\r\n\r\n"
        } else {
            buildString {
                append("HTTP/1.1 200 OK\r\n")
                append("Content-Type: ").append(contentType).append("\r\n")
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
        headers: Map<String, String>,
        isFmp4Hint: Boolean = false
    ): Triple<Int, Long, AttemptOutcome> {
        val now = System.currentTimeMillis()
        session.probeCache[url]?.let { cached ->
            if ((now - cached.probedAt) in 0L until PROBE_CACHE_TTL_MS) {
                return Triple(cached.offset, cached.upstreamTotal, AttemptOutcome.SUCCESS)
            }
        }
        val activeProbeClient = probeClient ?: client
        val ranges = arrayOf("bytes=0-4095", "bytes=0-65535", "bytes=0-${MAX_IMAGE_PREFIX_SCAN_BYTES - 1}")
        var lastOffset = 0
        var lastTotal = -1L
        for ((step, rangeSpec) in ranges.withIndex()) {
            var widen = false
            val reqBuilder = Request.Builder()
                .url(url)
                .header("Accept-Encoding", "identity")
                .header("Range", rangeSpec)
            applyUpstreamHeaders(reqBuilder, headers, skipEncodingAndRange = true)
            activeProbeClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) {
                    val code = resp.code
                    if (code == 429 || code == 502 || code == 503 || code == 504) {
                        val penalty = if (code == 429) parseRetryAfterMs(resp) ?: HOST_PENALTY_MS else HOST_PENALTY_MS
                        hostHealthFor(url)?.penalize(penalty, isRateLimit = (code == 429))
                    }
                    val isPerm = code == 401 || code == 403 || code == 404 || code == 410
                    return Triple(0, -1L, if (isPerm) AttemptOutcome.PERMANENT_BEFORE_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER)
                }
                val body = resp.body ?: return Triple(0, -1L, AttemptOutcome.TRANSIENT_BEFORE_HEADER)
                val upstreamTotal = parseUpstreamTotalLength(resp, body.contentLength())
                val scan = readPrefixScan(session, body.byteStream(), upstreamTotal, isFmp4Hint = isFmp4Hint)
                if (scan.length <= 0) return Triple(0, -1L, AttemptOutcome.TRANSIENT_BEFORE_HEADER)
                // Header ảnh giả có thể dài hơn 4KB/64KB: mở rộng dần tới 256KB trước khi kết luận ảnh rỗng
                val needWiderScan = resp.code == 206 && scan.offset == 0 &&
                    hasImageHeader(scan.bytes, scan.length) &&
                    ((step == 0 && scan.length >= 4096) ||
                        (step == 1 && scan.length >= 65536 && (upstreamTotal < 0L || upstreamTotal > 65536L)))
                if (needWiderScan) {
                    widen = true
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
            if (!widen || step == ranges.lastIndex) break
        }
        if (lastTotal < 0L) {
            val headBuilder = Request.Builder().url(url).header("Accept-Encoding", "identity").head()
            applyUpstreamHeaders(headBuilder, headers, skipEncodingAndRange = true)
            runCatching {
                activeProbeClient.newCall(headBuilder.build()).execute().use { resp ->
                    if (resp.isSuccessful) {
                        resp.header("Content-Length")?.trim()?.toLongOrNull()?.let { lastTotal = it }
                    }
                }
            }
        }
        if (lastTotal >= 0L) {
            if (session.probeCache.size >= 512) {
                for ((k, v) in session.probeCache.entries.toList()) {
                    if (now < v.probedAt || now - v.probedAt >= PROBE_CACHE_TTL_MS) {
                        session.probeCache.remove(k, v)
                    }
                }
                if (session.probeCache.size >= 512) session.probeCache.clear()
            }
            session.probeCache[url] = PlaylistSession.ProbeMeta(lastOffset, lastTotal, now)
        }
        return Triple(lastOffset, lastTotal, AttemptOutcome.SUCCESS)
    }

    private fun streamRangeOrHeadSegment(
        socket: Socket,
        session: PlaylistSession,
        idx: Int,
        rangeHeader: String?,
        isHead: Boolean,
        contentType: String,
        allowPartial: Boolean = true
    ) {
        val snap = session.media
        val primaryUrl = snap.segUrls.getOrNull(idx) ?: run {
            writeError(socket, 404, "Segment Not Found")
            return
        }
        val primaryByteRange = snap.segByteRanges.getOrNull(idx)
        val isFmp4 = snap.segIsFmp4.getOrNull(idx) ?: snap.isFmp4
        val reqRange = parseRangeRequest(rangeHeader)
        if (!isHead && reqRange == null) {
            writeError(socket, 400, "Invalid Range")
            return
        }
        val canUseMirror = !session.usingFallbackPlaylist && !session.fallbackUpstreamUrl.isNullOrBlank()
        val useFallbackFirst = canUseMirror && session.preferFallback.get()
        val existingFbUrl = if (useFallbackFirst) ensureFallbackSegUrls(session).getOrNull(idx) else null
        val existingFbBr = if (useFallbackFirst) session.fallbackSegByteRanges.getOrNull(idx) else null

        val firstUrl: String
        val firstHeaders: Map<String, String>
        val firstBr: Pair<Long, Long>?
        val firstIsPrimary: Boolean
        if (useFallbackFirst && existingFbUrl != null) {
            firstUrl = existingFbUrl
            firstHeaders = session.fallbackHeaders
            firstBr = existingFbBr
            firstIsPrimary = false
        } else {
            firstUrl = primaryUrl
            firstHeaders = session.activePrimaryHeaders
            firstBr = primaryByteRange
            firstIsPrimary = true
        }

        val firstOutcome = attemptRangeOrHeadUrl(
            socket, session, firstUrl, firstHeaders, firstBr, isFmp4, contentType, reqRange, isHead, allowPartial
        )
        if (firstOutcome == AttemptOutcome.SUCCESS) {
            if (firstIsPrimary) {
                session.consecutivePrimaryFailures.set(0)
                session.primaryReprobeFailures.set(0)
                session.primaryPermanentDead.set(false)
            }
            return
        }
        if (firstOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return

        var firstTransient = firstOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
        var secondUrl: String? = null
        var secondHeaders: Map<String, String> = emptyMap()
        var secondBr: Pair<Long, Long>? = null
        var secondTransient = false

        if (canUseMirror) {
            if (firstIsPrimary) {
                val fbUrl = ensureFallbackSegUrls(session).getOrNull(idx)
                if (fbUrl != null) {
                    val fbBr = session.fallbackSegByteRanges.getOrNull(idx)
                    secondUrl = fbUrl
                    secondHeaders = session.fallbackHeaders
                    secondBr = fbBr
                    val fbOutcome = attemptRangeOrHeadUrl(
                        socket, session, fbUrl, session.fallbackHeaders, fbBr, isFmp4, contentType, reqRange, isHead, allowPartial
                    )
                    if (fbOutcome == AttemptOutcome.SUCCESS) {
                        if (firstOutcome == AttemptOutcome.PERMANENT_BEFORE_HEADER) {
                            session.primaryPermanentDead.set(true)
                        }
                        if (firstOutcome == AttemptOutcome.PERMANENT_BEFORE_HEADER ||
                            session.consecutivePrimaryFailures.incrementAndGet() >= FALLBACK_AFTER_FAILS
                        ) {
                            session.lastPrimaryRetryAt.set(System.currentTimeMillis())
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
                secondBr = primaryByteRange
                val primaryOutcome = attemptRangeOrHeadUrl(
                    socket, session, primaryUrl, session.activePrimaryHeaders, primaryByteRange, isFmp4, contentType, reqRange, isHead, allowPartial
                )
                if (primaryOutcome == AttemptOutcome.SUCCESS) {
                    session.consecutivePrimaryFailures.set(0)
                    session.primaryReprobeFailures.set(0)
                    session.primaryPermanentDead.set(false)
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
            val retryBr = if (firstTransient) firstBr else secondBr
            if (retryUrl != null) {
                val retryOutcome = attemptRangeOrHeadUrl(
                    socket, session, retryUrl, retryHeaders, retryBr, isFmp4, contentType, reqRange, isHead, allowPartial
                )
                if (retryOutcome == AttemptOutcome.SUCCESS || retryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) {
                    if (retryOutcome == AttemptOutcome.SUCCESS) {
                        val hitPrimary = (firstTransient && firstIsPrimary) || (!firstTransient && !firstIsPrimary)
                        if (hitPrimary) {
                            session.consecutivePrimaryFailures.set(0)
                            session.primaryReprobeFailures.set(0)
                            session.primaryPermanentDead.set(false)
                            session.preferFallback.set(false)
                        } else if (firstIsPrimary && session.consecutivePrimaryFailures.incrementAndGet() >= FALLBACK_AFTER_FAILS) {
                            session.lastPrimaryRetryAt.set(System.currentTimeMillis())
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
        segByteRange: Pair<Long, Long>?,
        isFmp4: Boolean,
        contentType: String,
        reqRange: ParsedRange?,
        isHead: Boolean,
        allowPartial: Boolean = true
    ): AttemptOutcome {
        val client = streamClient ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
        val health = hostHealthFor(url)
        health?.acquireUrgent()
        var headerSent = false
        try {
            val baseStart = segByteRange?.first ?: 0L
            val segRangeTotal = segByteRange?.let { (it.second - it.first + 1L).coerceAtLeast(0L) } ?: -1L

            if (isHead) {
                if (reqRange?.start == -1L) {
                    write416(socket, 0L)
                    return AttemptOutcome.SUCCESS
                }
                val offset: Int
                val upstreamTotal: Long
                if (segByteRange != null) {
                    offset = 0
                    upstreamTotal = segRangeTotal
                } else {
                    val probed = probePrefixAndLength(client, session, url, headers, isFmp4Hint = isFmp4)
                    if (probed.third != AttemptOutcome.SUCCESS) return probed.third
                    offset = probed.first
                    upstreamTotal = probed.second
                }
                val payloadLen = if (upstreamTotal >= offset.toLong()) upstreamTotal - offset.toLong() else -1L
                val out = BufferedOutputStream(socket.getOutputStream(), 4096)
                if (allowPartial && reqRange != null && payloadLen >= 0L) {
                    val bounds = resolveRangeBounds(reqRange, payloadLen) ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    if (bounds.first == -1L) {
                        try {
                            write416(socket, payloadLen)
                        } catch (_: IOException) {
                            return AttemptOutcome.FAILED_AFTER_HEADER
                        }
                        return AttemptOutcome.SUCCESS
                    }
                    val actualLen = bounds.second - bounds.first + 1L
                    try {
                        writeRangeOrOkHeader(out, payloadLen, bounds.first, actualLen, useChunked = false, isPartial = true, contentType = contentType)
                    } catch (_: IOException) {
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                } else {
                    try {
                        writeRangeOrOkHeader(out, payloadLen, 0L, payloadLen, useChunked = false, isPartial = false, contentType = contentType)
                    } catch (_: IOException) {
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                }
                headerSent = true
                try {
                    out.flush()
                } catch (_: IOException) {
                    return AttemptOutcome.FAILED_AFTER_HEADER
                }
                health?.clearPenalty()
                return AttemptOutcome.SUCCESS
            }

            val range = reqRange ?: return AttemptOutcome.PERMANENT_BEFORE_HEADER
            if (range.start == -1L) {
                write416(socket, 0L)
                return AttemptOutcome.SUCCESS
            }

            val readBuf = ByteArray(STREAM_READ_BUF_BYTES)

            // dải bytes=0-E (khi không phải byte-range sub-segment) -> mở thẳng GET, bóc header ảnh giả rồi dừng đúng byte E
            if (segByteRange == null && range.start == 0L) {
                val reqBuilder = Request.Builder().url(url).header("Accept-Encoding", "identity")
                if (range.end != null) {
                    val nowProbe = System.currentTimeMillis()
                    val pad = session.probeCache[url]
                        ?.takeIf { (nowProbe - it.probedAt) in 0L until PROBE_CACHE_TTL_MS }
                        ?.offset?.toLong()
                        ?: MAX_IMAGE_PREFIX_SCAN_BYTES.toLong()
                    val baseEnd = if (range.end > Long.MAX_VALUE - pad) {
                        Long.MAX_VALUE
                    } else {
                        range.end + pad
                    }
                    val reqEnd = if (pad > 0L && pad < Long.MAX_VALUE - 1024L) {
                        maxOf(baseEnd, pad + 1024L)
                    } else {
                        baseEnd
                    }
                    reqBuilder.header("Range", "bytes=0-$reqEnd")
                }
                applyUpstreamHeaders(reqBuilder, headers, skipEncodingAndRange = true)
                client.newCall(reqBuilder.build()).execute().use { resp ->
                    if (resp.code == 416) {
                        write416(socket, 0L)
                        return AttemptOutcome.SUCCESS
                    }
                    if (!resp.isSuccessful) {
                        val code = resp.code
                        if (code == 429 || code == 503 || code == 502 || code == 504) {
                            val penalty = if (code == 429) parseRetryAfterMs(resp) ?: HOST_PENALTY_MS else HOST_PENALTY_MS
                            health?.penalize(penalty, isRateLimit = (code == 429))
                        }
                        val isPerm = code == 401 || code == 403 || code == 404 || code == 410
                        return if (isPerm) AttemptOutcome.PERMANENT_BEFORE_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    }
                    val body = resp.body ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    val bodyStream = body.byteStream()
                    val bodyContentLen = body.contentLength()
                    val upstreamTotal = parseUpstreamTotalLength(resp, bodyContentLen)
                    val scan = readPrefixScan(session, bodyStream, upstreamTotal, isFmp4Hint = isFmp4)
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
                    var wantLen = if (bounds.second >= 0L) bounds.second + 1L else -1L
                    if (wantLen > 0L && resp.code == 206) {
                        val capped = if (bodyContentLen >= 0L) {
                            (bodyContentLen - scan.offset.toLong()).coerceAtLeast(0L)
                        } else {
                            parseContentRangeEnd(resp)?.let { (it + 1L - scan.offset.toLong()).coerceAtLeast(0L) } ?: -1L
                        }
                        if (capped == 0L) {
                            return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                        }
                        if (capped in 1L until wantLen) {
                            wantLen = capped
                        }
                    }
                    val isPartial = allowPartial && wantLen > 0L && (payloadLen > 0L || range.end != null)
                    val useChunked = wantLen < 0L
                    val out = BufferedOutputStream(socket.getOutputStream(), STREAM_READ_BUF_BYTES)
                    try {
                        writeRangeOrOkHeader(out, payloadLen, 0L, wantLen, useChunked = useChunked, isPartial = isPartial, contentType = contentType)
                    } catch (_: IOException) {
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                    headerSent = true

                    var remaining = wantLen
                    var written = 0L
                    val firstAvail = scan.length - scan.offset
                    if (firstAvail > 0) {
                        val take = if (remaining >= 0L) minOf(firstAvail.toLong(), remaining).toInt() else firstAvail
                        try {
                            if (useChunked) {
                                writeChunkedBytes(out, scan.bytes, scan.offset, take)
                            } else {
                                out.write(scan.bytes, scan.offset, take)
                            }
                        } catch (_: IOException) {
                            return AttemptOutcome.FAILED_AFTER_HEADER
                        }
                        written += take.toLong()
                        if (remaining >= 0L) remaining -= take.toLong()
                    }
                    while (remaining != 0L) {
                        val maxRead = if (remaining > 0L) minOf(readBuf.size.toLong(), remaining).toInt() else readBuf.size
                        val n = bodyStream.read(readBuf, 0, maxRead)
                        if (n < 0) break
                        if (n > 0) {
                            try {
                                if (useChunked) {
                                    writeChunkedBytes(out, readBuf, 0, n)
                                } else {
                                    out.write(readBuf, 0, n)
                                }
                            } catch (_: IOException) {
                                return AttemptOutcome.FAILED_AFTER_HEADER
                            }
                            written += n.toLong()
                            if (remaining >= 0L) remaining -= n.toLong()
                        }
                    }
                    if (wantLen > 0L && written < wantLen) {
                        health?.penalize()
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                    try {
                        if (useChunked) out.write(END_CHUNK_BYTES)
                        out.flush()
                    } catch (_: IOException) {
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                    health?.clearPenalty()
                    return AttemptOutcome.SUCCESS
                }
            }

            // dải start > 0, suffix (-N), hoặc #EXT-X-BYTERANGE -> tính offset & chuyển tiếp Range sang CDN
            val offset: Int
            val upstreamTotal: Long
            if (segByteRange != null) {
                offset = 0
                upstreamTotal = segRangeTotal
            } else {
                val probed = probePrefixAndLength(client, session, url, headers, isFmp4Hint = isFmp4)
                if (probed.third != AttemptOutcome.SUCCESS) return probed.third
                offset = probed.first
                upstreamTotal = probed.second
            }
            val payloadLen = if (upstreamTotal >= offset.toLong()) upstreamTotal - offset.toLong() else -1L
            val bounds = resolveRangeBounds(range, payloadLen) ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
            if (bounds.first == -1L) {
                write416(socket, payloadLen)
                return AttemptOutcome.SUCCESS
            }
            val start = bounds.first
            val end = bounds.second
            val upstreamStart = baseStart + start + offset.toLong()
            val upstreamEnd = if (end >= 0L) baseStart + end + offset.toLong() else segByteRange?.second
            val reqBuilder = Request.Builder()
                .url(url)
                .header("Accept-Encoding", "identity")
                .header("Range", "bytes=$upstreamStart-${upstreamEnd ?: ""}")
            applyUpstreamHeaders(reqBuilder, headers, skipEncodingAndRange = true)
            client.newCall(reqBuilder.build()).execute().use { resp ->
                if (resp.code == 416) {
                    write416(socket, payloadLen)
                    return AttemptOutcome.SUCCESS
                }
                if (!resp.isSuccessful) {
                    val code = resp.code
                    if (code == 429 || code == 503 || code == 502 || code == 504) {
                        val penalty = if (code == 429) parseRetryAfterMs(resp) ?: HOST_PENALTY_MS else HOST_PENALTY_MS
                        health?.penalize(penalty, isRateLimit = (code == 429))
                    }
                    val isPerm = code == 401 || code == 403 || code == 404 || code == 410
                    return if (isPerm) AttemptOutcome.PERMANENT_BEFORE_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER
                }
                val body = resp.body ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                val bodyStream = body.byteStream()
                val bodyContentLen = body.contentLength()
                var skipBytes = if (resp.code == 206) {
                    val respStart = parseContentRangeStart(resp)
                    if (respStart != null && respStart > upstreamStart) {
                        return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    }
                    if (respStart != null) upstreamStart - respStart else 0L
                } else {
                    upstreamStart
                }
                var effectivePayloadLen = payloadLen
                var actualLen = if (end >= start && end >= 0L) {
                    end - start + 1L
                } else if (effectivePayloadLen > start) {
                    effectivePayloadLen - start
                } else {
                    -1L
                }
                var sendFromZero = false
                if (actualLen > 0L && resp.code == 206) {
                    val remain = if (bodyContentLen >= 0L) {
                        bodyContentLen - skipBytes
                    } else {
                        parseContentRangeEnd(resp)?.let { crEnd ->
                            if (crEnd >= upstreamStart) crEnd - upstreamStart + 1L else 0L
                        } ?: -1L
                    }
                    if (remain == 0L) {
                        return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    }
                    if (remain in 1L until actualLen) {
                        actualLen = remain
                    }
                } else if (actualLen < 0L) {
                    if (resp.code == 200 && bodyContentLen >= 0L) {
                        if (segByteRange == null && bodyContentLen >= offset.toLong()) {
                            effectivePayloadLen = bodyContentLen - offset.toLong()
                        }
                        val remain = bodyContentLen - skipBytes
                        if (remain <= 0L) {
                            write416(socket, maxOf(effectivePayloadLen, 0L))
                            return AttemptOutcome.SUCCESS
                        }
                        actualLen = remain
                    } else if (resp.code == 206) {
                        val remain = if (bodyContentLen >= 0L) {
                            bodyContentLen - skipBytes
                        } else {
                            parseContentRangeEnd(resp)?.let { crEnd ->
                                if (crEnd >= upstreamStart) crEnd - upstreamStart + 1L else 0L
                            } ?: -1L
                        }
                        if (remain == 0L) {
                            write416(socket, maxOf(effectivePayloadLen, 0L))
                            return AttemptOutcome.SUCCESS
                        }
                        if (remain > 0L) {
                            actualLen = remain
                        }
                    }
                }
                if (actualLen < 0L && start > 0L) {
                    if (resp.code == 200) {
                        // Upstream returned chunked 200 OK with unknown length: skip only baseStart + offset so ExoPlayer skips `start` itself without double-skipping
                        skipBytes = baseStart + offset.toLong()
                        sendFromZero = true
                    } else {
                        // Cannot emit a valid RFC 7233 206 Content-Range or a byte-0 200 OK for a mid-segment chunked 206 with unknown end/length
                        return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    }
                }
                while (skipBytes > 0L) {
                    val n = bodyStream.read(readBuf, 0, minOf(readBuf.size.toLong(), skipBytes).toInt())
                    if (n < 0) return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                    skipBytes -= n.toLong()
                }
                val isPartial = !sendFromZero && allowPartial && actualLen > 0L && (effectivePayloadLen > 0L || start > 0L)
                val useChunked = actualLen < 0L
                val out = BufferedOutputStream(socket.getOutputStream(), STREAM_READ_BUF_BYTES)
                try {
                    writeRangeOrOkHeader(out, effectivePayloadLen, if (sendFromZero) 0L else start, actualLen, useChunked = useChunked, isPartial = isPartial, contentType = contentType)
                } catch (_: IOException) {
                    return AttemptOutcome.FAILED_AFTER_HEADER
                }
                headerSent = true

                var remaining = actualLen
                var written = 0L
                while (remaining != 0L) {
                    val maxRead = if (remaining > 0L) minOf(readBuf.size.toLong(), remaining).toInt() else readBuf.size
                    val n = bodyStream.read(readBuf, 0, maxRead)
                    if (n < 0) break
                    if (n > 0) {
                        try {
                            if (useChunked) {
                                writeChunkedBytes(out, readBuf, 0, n)
                            } else {
                                out.write(readBuf, 0, n)
                            }
                        } catch (_: IOException) {
                            return AttemptOutcome.FAILED_AFTER_HEADER
                        }
                        written += n.toLong()
                        if (remaining >= 0L) remaining -= n.toLong()
                    }
                }
                if (actualLen > 0L && written < actualLen) {
                    health?.penalize()
                    return AttemptOutcome.FAILED_AFTER_HEADER
                }
                try {
                    if (useChunked) out.write(END_CHUNK_BYTES)
                    out.flush()
                } catch (_: IOException) {
                    return AttemptOutcome.FAILED_AFTER_HEADER
                }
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
        val snap = session.media
        if (fbUrl == session.upstreamUrl || snap.segUrls.isEmpty()) return emptyList()
        if (session.fallbackLookupAttempted) return session.fallbackSegUrls
        val now = System.currentTimeMillis()
        val nextRetry = session.fallbackNextRetryAt
        if (nextRetry > now && nextRetry - now <= 15_000L) return session.fallbackSegUrls

        synchronized(session.fallbackLock) {
            if (session.fallbackLookupAttempted) return session.fallbackSegUrls
            val nowLocked = System.currentTimeMillis()
            val nextRetryLocked = session.fallbackNextRetryAt
            if (nextRetryLocked > nowLocked && nextRetryLocked - nowLocked <= 15_000L) return session.fallbackSegUrls
            val currentMedia = session.media
            val res = fetchRawBytes(fbUrl, session.fallbackHeaders)
            var txt = res.bytes?.toString(Charsets.UTF_8)
            var baseUrlStr = res.finalUrl
            if (isUsableM3u8(txt)) {
                val cleanTxt = txt.orEmpty().removePrefix("\uFEFF")
                if (cleanTxt.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    val fbVariants = rankMasterVariants(cleanTxt.lines(), baseUrlStr.toHttpUrlOrNull())
                    val bestVar = fbVariants.firstOrNull()
                    if (bestVar != null) {
                        val mvRes = fetchRawBytes(bestVar.absUrl, session.fallbackHeaders)
                        val mvTxt = mvRes.bytes?.toString(Charsets.UTF_8)
                        if (isUsableM3u8(mvTxt)) {
                            txt = mvTxt
                            baseUrlStr = mvRes.finalUrl
                        } else if (!mvRes.permanentError) {
                            session.fallbackNextRetryAt = System.currentTimeMillis() + 15_000L
                            return session.fallbackSegUrls
                        }
                    }
                }
                session.fallbackLookupAttempted = true
                session.fallbackNextRetryAt = 0L
                val parsed = parseMediaFallback(txt.orEmpty(), baseUrlStr.toHttpUrlOrNull())
                if (isFallbackCompatible(currentMedia, parsed)) {
                    session.fallbackSegUrls = parsed.segUrls
                    session.fallbackSegByteRanges = parsed.segByteRanges
                    session.fallbackAuxEntries = parsed.auxEntries
                }
            } else if (res.permanentError) {
                session.fallbackLookupAttempted = true
                session.fallbackNextRetryAt = 0L
            } else {
                session.fallbackNextRetryAt = System.currentTimeMillis() + 15_000L
            }
            return session.fallbackSegUrls
        }
    }

    private fun primaryReprobeIntervalMs(session: PlaylistSession): Long {
        val shift = minOf(session.primaryReprobeFailures.get(), 3)
        val exp = minOf(MAX_PRIMARY_REPROBE_INTERVAL_MS, PRIMARY_REPROBE_INTERVAL_MS shl shift)
        return if (session.primaryPermanentDead.get()) maxOf(PRIMARY_PERMANENT_REPROBE_MS, exp) else exp
    }

    private fun streamOrDownloadSegment(
        session: PlaylistSession,
        idx: Int,
        pending: PendingSegment,
        isUrgent: Boolean
    ) {
        if (session.cleared || pending.cancelled.get()) {
            pending.finishFailure()
            return
        }
        session.segCache[idx]?.let { cached ->
            pending.markCachedHit(cached)
            return
        }

        val snap = session.media
        val primaryUrl = snap.segUrls.getOrNull(idx) ?: run {
            pending.finishFailure(permanent = true)
            return
        }
        val primaryBr = snap.segByteRanges.getOrNull(idx)
        val isFmp4 = snap.segIsFmp4.getOrNull(idx) ?: snap.isFmp4
        val canUseMirror = !session.usingFallbackPlaylist && !session.fallbackUpstreamUrl.isNullOrBlank()
        val nowMs = System.currentTimeMillis()
        val prevRetryAt = session.lastPrimaryRetryAt.get()
        val reprobeIntervalMs = primaryReprobeIntervalMs(session)
        val lastServed = session.lastServedIdx
        val isOffCriticalPath = lastServed < 0 || idx >= lastServed + 2
        val reprobePrimary = !isUrgent && isOffCriticalPath && canUseMirror && session.preferFallback.get() &&
            (nowMs < prevRetryAt || nowMs - prevRetryAt >= reprobeIntervalMs) &&
            session.lastPrimaryRetryAt.compareAndSet(prevRetryAt, nowMs)
        val useFallbackFirst = canUseMirror && session.preferFallback.get() && !reprobePrimary
        val existingFbUrl = if (useFallbackFirst) ensureFallbackSegUrls(session).getOrNull(idx) else null
        val existingFbBr = if (useFallbackFirst) session.fallbackSegByteRanges.getOrNull(idx) else null

        val firstUrl: String
        val firstHeaders: Map<String, String>
        val firstBr: Pair<Long, Long>?
        val firstIsPrimary: Boolean
        if (useFallbackFirst && existingFbUrl != null) {
            firstUrl = existingFbUrl
            firstHeaders = session.fallbackHeaders
            firstBr = existingFbBr
            firstIsPrimary = false
        } else {
            firstUrl = primaryUrl
            firstHeaders = session.activePrimaryHeaders
            firstBr = primaryBr
            firstIsPrimary = true
        }

        val startedAtMs = System.currentTimeMillis()
        val firstOutcome = attemptStreamUrl(session, idx, firstUrl, firstHeaders, firstBr, isFmp4, pending, isUrgent)
        if (firstOutcome == AttemptOutcome.SUCCESS) {
            if (firstIsPrimary) {
                session.consecutivePrimaryFailures.set(0)
                session.primaryReprobeFailures.set(0)
                session.primaryPermanentDead.set(false)
                if (reprobePrimary) session.preferFallback.set(false)
            }
            return
        }
        if (pending.cancelled.get()) {
            pending.finishFailure()
            return
        }

        var firstTransient = firstOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
        var secondUrl: String? = null
        var secondHeaders: Map<String, String> = emptyMap()
        var secondBr: Pair<Long, Long>? = null
        var secondTransient = false

        // Chuyển đổi qua lại giữa nguồn chính và mirror dự phòng nếu nguồn thử đầu tiên thất bại trước khi gửi header
        if (canUseMirror && firstOutcome != AttemptOutcome.FAILED_AFTER_HEADER) {
            if (firstIsPrimary) {
                val fbUrl = ensureFallbackSegUrls(session).getOrNull(idx)
                if (fbUrl != null && !pending.cancelled.get()) {
                    val fbBr = session.fallbackSegByteRanges.getOrNull(idx)
                    secondUrl = fbUrl
                    secondHeaders = session.fallbackHeaders
                    secondBr = fbBr
                    val fbOutcome = attemptStreamUrl(session, idx, fbUrl, session.fallbackHeaders, fbBr, isFmp4, pending, isUrgent)
                    if (fbOutcome == AttemptOutcome.SUCCESS) {
                        if (firstOutcome == AttemptOutcome.PERMANENT_BEFORE_HEADER) {
                            session.primaryPermanentDead.set(true)
                        }
                        if (reprobePrimary) {
                            val prevFails = session.primaryReprobeFailures.get()
                            if (prevFails < 10) session.primaryReprobeFailures.incrementAndGet()
                            session.lastPrimaryRetryAt.set(System.currentTimeMillis())
                            session.preferFallback.set(true)
                        } else if (firstOutcome == AttemptOutcome.PERMANENT_BEFORE_HEADER ||
                            session.consecutivePrimaryFailures.incrementAndGet() >= FALLBACK_AFTER_FAILS
                        ) {
                            session.lastPrimaryRetryAt.set(System.currentTimeMillis())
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
                secondBr = primaryBr
                val primaryOutcome = attemptStreamUrl(session, idx, primaryUrl, session.activePrimaryHeaders, primaryBr, isFmp4, pending, isUrgent)
                if (primaryOutcome == AttemptOutcome.SUCCESS) {
                    session.consecutivePrimaryFailures.set(0)
                    session.primaryReprobeFailures.set(0)
                    session.primaryPermanentDead.set(false)
                    session.preferFallback.set(false)
                    return
                }
                if (primaryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                secondTransient = primaryOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
            }
        }

        // Thử lại tối đa 2 lần (150ms, 400ms) cho lỗi nhanh trước header; bỏ retry nếu đã chờ quá 8s (5s cho prefetch)
        val retryBudgetMs = if (isUrgent) 8_000L else 5_000L
        val backoffs = longArrayOf(150L, 400L)
        for (delayMs in backoffs) {
            if (pending.cancelled.get() || (!firstTransient && !secondTransient)) break
            if (System.currentTimeMillis() - startedAtMs >= retryBudgetMs) break
            runCatching { Thread.sleep(delayMs) }
            if (pending.cancelled.get()) break
            val secUrl = secondUrl
            if (firstTransient && !reprobePrimary) {
                val retryOutcome = attemptStreamUrl(session, idx, firstUrl, firstHeaders, firstBr, isFmp4, pending, isUrgent)
                if (retryOutcome == AttemptOutcome.SUCCESS) {
                    if (firstIsPrimary) {
                        session.consecutivePrimaryFailures.set(0)
                        session.primaryReprobeFailures.set(0)
                        session.primaryPermanentDead.set(false)
                    }
                    return
                }
                if (retryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                firstTransient = retryOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
            } else if (secUrl != null && secondTransient) {
                val retryOutcome = attemptStreamUrl(session, idx, secUrl, secondHeaders, secondBr, isFmp4, pending, isUrgent)
                if (retryOutcome == AttemptOutcome.SUCCESS) {
                    if (!firstIsPrimary) {
                        session.consecutivePrimaryFailures.set(0)
                        session.primaryReprobeFailures.set(0)
                        session.primaryPermanentDead.set(false)
                        session.preferFallback.set(false)
                    } else if (reprobePrimary) {
                        val prevFails = session.primaryReprobeFailures.get()
                        if (prevFails < 10) session.primaryReprobeFailures.incrementAndGet()
                        session.lastPrimaryRetryAt.set(System.currentTimeMillis())
                        session.preferFallback.set(true)
                    } else if (session.consecutivePrimaryFailures.incrementAndGet() >= FALLBACK_AFTER_FAILS) {
                        session.lastPrimaryRetryAt.set(System.currentTimeMillis())
                        session.preferFallback.set(true)
                    }
                    return
                }
                if (retryOutcome == AttemptOutcome.FAILED_AFTER_HEADER) return
                secondTransient = retryOutcome == AttemptOutcome.TRANSIENT_BEFORE_HEADER
            }
        }

        pending.internalRetryExhausted.set(true)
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
        byteRange: Pair<Long, Long>?,
        isFmp4: Boolean,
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
            val reqBuilder = Request.Builder().url(url).header("Accept-Encoding", "identity")
            if (byteRange != null) {
                reqBuilder.header("Range", "bytes=${byteRange.first}-${byteRange.second}")
            }
            applyUpstreamHeaders(reqBuilder, headers, skipEncodingAndRange = true)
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
                    if (code == 429 || code == 503 || code == 502 || code == 504) {
                        val penalty = if (code == 429) parseRetryAfterMs(resp) ?: HOST_PENALTY_MS else HOST_PENALTY_MS
                        health?.penalize(penalty, isRateLimit = (code == 429))
                    }
                    val isPerm = code == 401 || code == 403 || code == 404 || code == 410
                    return if (isPerm) AttemptOutcome.PERMANENT_BEFORE_HEADER else AttemptOutcome.TRANSIENT_BEFORE_HEADER
                }
                val body = resp.body ?: return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                val bodyStream = body.byteStream()
                val readBuf = ByteArray(STREAM_READ_BUF_BYTES)

                val expectedRangeLen = byteRange?.let { (it.second - it.first + 1L).coerceAtLeast(0L) }
                if (byteRange != null) {
                    var skipBytes = if (resp.code == 206) {
                        val respStart = parseContentRangeStart(resp)
                        if (respStart != null && respStart > byteRange.first) {
                            return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                        }
                        if (respStart != null) byteRange.first - respStart else 0L
                    } else {
                        byteRange.first
                    }
                    while (skipBytes > 0L) {
                        if (pending.cancelled.get()) return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                        val n = bodyStream.read(readBuf, 0, minOf(readBuf.size.toLong(), skipBytes).toInt())
                        if (n < 0) return AttemptOutcome.TRANSIENT_BEFORE_HEADER
                        skipBytes -= n.toLong()
                    }
                }

                val upstreamLen = expectedRangeLen ?: parseUpstreamTotalLength(resp, body.contentLength())
                val allowImageStrip = byteRange == null || byteRange.first == 0L

                // Đọc phần đầu tối thiểu: dừng sớm khi chắc chắn là TS/fMP4/VTT thuần, hoặc tối đa 256KB nếu có header ảnh giả (PNG/JPG/GIF/WebP)
                val scan = readPrefixScan(session, bodyStream, upstreamLen, isFmp4Hint = isFmp4, allowImageStrip = allowImageStrip)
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
                val maxFirstBytes = if (expectedRangeLen != null) {
                    minOf((prefixLen - offset).toLong(), payloadLen).coerceAtLeast(0L).toInt()
                } else {
                    (prefixLen - offset).coerceAtLeast(0)
                }
                val firstSlice = if (maxFirstBytes > 0) {
                    prefixBytes.copyOfRange(offset, offset + maxFirstBytes)
                } else {
                    ByteArray(0)
                }
                if (!pending.publishHeader(firstSlice, payloadLen)) {
                    if (pending.abortedOversizePrefetch.get()) {
                        val nextSkip = idx + 4
                        if (nextSkip > session.skipPrefetchBeforeIdx) {
                            session.skipPrefetchBeforeIdx = nextSkip
                        }
                    }
                    pending.finishFailure()
                    return AttemptOutcome.FAILED_AFTER_HEADER
                }
                headerPublished = true

                var receivedBodyBytes = firstSlice.size.toLong()
                var remainingLimit = if (expectedRangeLen != null) {
                    (payloadLen - receivedBodyBytes).coerceAtLeast(0L)
                } else {
                    -1L
                }
                while (remainingLimit != 0L) {
                    if (pending.cancelled.get()) {
                        pending.finishFailure()
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                    val maxTotal = if (remainingLimit > 0L) minOf(readBuf.size.toLong(), remainingLimit).toInt() else readBuf.size
                    var filled = 0
                    while (filled < maxTotal) {
                        val n = bodyStream.read(readBuf, filled, maxTotal - filled)
                        if (n < 0) break
                        if (n > 0) {
                            filled += n
                            if (filled >= maxTotal || pending.cancelled.get()) break
                            val curMinBatch = if (pending.activeReaders.get() == 0) {
                                maxTotal
                            } else if (receivedBodyBytes >= 64 * 1024L) {
                                minOf(maxTotal, 32 * 1024)
                            } else {
                                0
                            }
                            if (filled >= curMinBatch) {
                                val avail = try {
                                    bodyStream.available()
                                } catch (_: IOException) {
                                    0
                                }
                                if (avail <= 0) break
                            }
                        } else {
                            break
                        }
                    }
                    if (filled == 0) break
                    if (pending.cancelled.get()) {
                        pending.finishFailure()
                        return AttemptOutcome.FAILED_AFTER_HEADER
                    }
                    receivedBodyBytes += filled.toLong()
                    if (remainingLimit > 0L) remainingLimit -= filled.toLong()
                    if (!pending.appendChunk(readBuf.copyOf(filled))) {
                        if (pending.abortedOversizePrefetch.get()) {
                            val nextSkip = idx + 4
                            if (nextSkip > session.skipPrefetchBeforeIdx) {
                                session.skipPrefetchBeforeIdx = nextSkip
                            }
                        }
                        pending.finishFailure()
                        return AttemptOutcome.FAILED_AFTER_HEADER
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
        if (session.cleared || data.size.toLong() > MAX_TOTAL_CACHE_BYTES - 2L * 1024L * 1024L) return entry
        ensureCacheBudget(data.size.toLong(), preferOtherSessionId = session.id)
        if (session.cleared) return entry
        val prev = session.segCache.put(idx, entry)
        val delta = data.size.toLong() - (prev?.data?.size?.toLong() ?: 0L)
        totalCachedBytes.addAndGet(delta)
        if (session.cleared && session.segCache.remove(idx, entry)) {
            totalCachedBytes.addAndGet(-entry.data.size.toLong())
        }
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
        // Ưu tiên xả session khác -> segment đã phát (< lastServedIdx) -> segment đang phát -> segment sắp phát (xa nhất trước)
        candidates.sortWith(
            compareBy<Triple<PlaylistSession, Int, Long>> { it.first.id == preferOtherSessionId }
                .thenBy { (s, idx, _) ->
                    val ref = s.lastServedIdx
                    when {
                        ref < 0 -> 1
                        idx < ref -> 0
                        idx == ref -> 1
                        else -> 2
                    }
                }
                .thenBy { (s, idx, cachedAt) ->
                    val ref = s.lastServedIdx
                    if (ref >= 0 && idx > ref) -idx.toLong() else cachedAt
                }
        )
        for ((s, idx, _) in candidates) {
            if (totalCachedBytes.get() + incomingBytes <= MAX_TOTAL_CACHE_BYTES) break
            s.segCache.remove(idx)?.let {
                totalCachedBytes.addAndGet(-it.data.size.toLong())
            }
        }
    }

    private fun isTextErrorPayload(bytes: ByteArray, length: Int = bytes.size, offset: Int = 0): Boolean {
        var start = offset
        if (start + 3 <= length &&
            bytes[start] == 0xEF.toByte() &&
            bytes[start + 1] == 0xBB.toByte() &&
            bytes[start + 2] == 0xBF.toByte()
        ) {
            start += 3
        }
        if (start >= length) return true
        val sampleLen = minOf(length - start, 64)
        val prefix = String(bytes, start, sampleLen, Charsets.US_ASCII).trimStart().lowercase()
        return prefix.startsWith("<!doctype") ||
            prefix.startsWith("<html") ||
            prefix.startsWith("<head") ||
            prefix.startsWith("<?xml") ||
            prefix.startsWith("#extm3u") ||
            prefix.startsWith("{\"error") ||
            prefix.startsWith("{\"message") ||
            prefix.startsWith("{\"status") ||
            prefix.startsWith("{\"code")
    }

    private fun hasImageHeader(bytes: ByteArray, length: Int = bytes.size): Boolean {
        if (length < 4) return false
        val b0 = bytes[0].toInt() and 0xFF
        val b1 = bytes[1].toInt() and 0xFF
        val b2 = bytes[2].toInt() and 0xFF
        val b3 = bytes[3].toInt() and 0xFF
        val isRiffWebp = b0 == 0x52 && b1 == 0x49 && b2 == 0x46 && b3 == 0x46 &&
            (length < 12 || (bytes[8].toInt() and 0xFF == 0x57 &&
                bytes[9].toInt() and 0xFF == 0x45 &&
                bytes[10].toInt() and 0xFF == 0x42 &&
                bytes[11].toInt() and 0xFF == 0x50))
        val isGif = b0 == 0x47 && b1 == 0x49 && b2 == 0x46 && b3 == 0x38 &&
            (length < 6 || ((bytes[4].toInt() and 0xFF == 0x37 || bytes[4].toInt() and 0xFF == 0x39) &&
                bytes[5].toInt() and 0xFF == 0x61))
        val isBmp = length >= 14 &&
            b0 == 0x42 && b1 == 0x4D &&
            bytes[6] == 0.toByte() && bytes[7] == 0.toByte() &&
            bytes[8] == 0.toByte() && bytes[9] == 0.toByte() &&
            run {
                val offBits = (bytes[10].toLong() and 0xFFL) or
                    ((bytes[11].toLong() and 0xFFL) shl 8) or
                    ((bytes[12].toLong() and 0xFFL) shl 16) or
                    ((bytes[13].toLong() and 0xFFL) shl 24)
                offBits in 14L..MAX_IMAGE_PREFIX_SCAN_BYTES.toLong()
            }
        return (b0 == 0x89 && b1 == 0x50 && b2 == 0x4E && b3 == 0x47) || // PNG
            (b0 == 0xFF && b1 == 0xD8 && b2 == 0xFF) || // JPEG
            isGif ||
            isRiffWebp ||
            isBmp
    }

    private fun isTsSyncAt(bytes: ByteArray, length: Int, off: Int, requireThree: Boolean = false): Boolean {
        if (requireThree) {
            if (off + 564 >= length) return false
            return bytes[off] == 0x47.toByte() &&
                bytes[off + 188] == 0x47.toByte() &&
                bytes[off + 376] == 0x47.toByte() &&
                bytes[off + 564] == 0x47.toByte()
        }
        if (off + 188 >= length) return false
        if (bytes[off] != 0x47.toByte() || bytes[off + 188] != 0x47.toByte()) return false
        val ok3 = off + 376 >= length || bytes[off + 376] == 0x47.toByte()
        val ok4 = off + 564 >= length || bytes[off + 564] == 0x47.toByte()
        return ok3 && ok4
    }

    /**
     * Tìm vị trí bắt đầu luồng MPEG-TS hoặc fMP4 thật sau header ảnh giả (PNG/GIF/JPG/WebP/BMP) mà không copy mảng byte.
     */
    private fun findMediaOffset(
        bytes: ByteArray,
        length: Int = bytes.size,
        isFmp4Hint: Boolean = false,
        atEof: Boolean = false
    ): Int {
        if (length < 384 || !hasImageHeader(bytes, length)) return 0

        val requireThree = !atEof || length >= 800
        val tsLimit = if (requireThree) minOf(MAX_IMAGE_PREFIX_SCAN_BYTES, length - 564 - 1) else minOf(MAX_IMAGE_PREFIX_SCAN_BYTES, length - 188 - 1)
        val fmp4Limit = minOf(MAX_IMAGE_PREFIX_SCAN_BYTES, length - 16)
        val maxLimit = maxOf(tsLimit, if (isFmp4Hint) fmp4Limit else 0)
        for (off in 8..maxLimit) {
            if (off <= tsLimit && isTsSyncAt(bytes, length, off, requireThree = requireThree)) {
                return off
            }
            if (isFmp4Hint && off <= fmp4Limit && isFmp4BoxAt(bytes, length, off, strict = true)) {
                return off
            }
        }
        return 0
    }

    private fun fetchRawBytes(url: String, headers: Map<String, String>): FetchResult {
        val client = metaClient ?: streamClient ?: return FetchResult(url, null)
        val maxBytes = 8 * 1024 * 1024
        return try {
            val reqBuilder = Request.Builder().url(url)
            applyUpstreamHeaders(reqBuilder, headers, skipEncodingAndRange = true)
            client.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) {
                    val isPerm = resp.code == 401 || resp.code == 403 || resp.code == 404 || resp.code == 410
                    return FetchResult(resp.request.url.toString(), null, permanentError = isPerm)
                }
                val body = resp.body ?: return FetchResult(resp.request.url.toString(), null)
                val finalUrl = resp.request.url.toString()
                val cl = body.contentLength()
                if (cl > maxBytes.toLong()) {
                    return FetchResult(finalUrl, null, permanentError = true)
                }
                val stream = body.byteStream()
                val initCap = if (cl in 1..maxBytes.toLong()) cl.toInt() else 16 * 1024
                val out = java.io.ByteArrayOutputStream(initCap)
                val buf = ByteArray(16 * 1024)
                var total = 0
                while (true) {
                    val n = stream.read(buf)
                    if (n < 0) break
                    total += n
                    if (total > maxBytes) {
                        return FetchResult(finalUrl, null, permanentError = true)
                    }
                    out.write(buf, 0, n)
                }
                if (cl > 0L && total.toLong() < cl) {
                    return FetchResult(finalUrl, null)
                }
                val bodyBytes = out.toByteArray().takeIf { it.isNotEmpty() }
                    ?: return FetchResult(finalUrl, null)
                FetchResult(finalUrl, bodyBytes)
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
        if (!spec.contains('-')) return null
        val startStr = spec.substringBefore('-').trim()
        val endStr = spec.substringAfter('-', "").trim()
        val totalLong = total.toLong()
        return if (startStr.isEmpty()) {
            val suffix = endStr.toLongOrNull()?.takeIf { it > 0L } ?: return null
            val start = (totalLong - suffix).coerceAtLeast(0L).toInt()
            start to (total - 1)
        } else {
            val start = startStr.toLongOrNull()?.takeIf { it >= 0L } ?: return null
            val end = if (endStr.isEmpty()) {
                totalLong - 1L
            } else {
                endStr.toLongOrNull()?.takeIf { it >= start }?.coerceAtMost(totalLong - 1L) ?: return -1 to -1
            }
            if (start >= totalLong || end < start) return -1 to -1
            start.toInt() to end.toInt()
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
                "Content-Length: 0\r\n" +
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
