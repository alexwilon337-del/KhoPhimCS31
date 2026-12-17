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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/**
 * Proxy HTTP cục bộ trên 127.0.0.1 giúp phát HLS (.m3u8) mượt mà hơn:
 * 1. Tải trước song song nhiều phân đoạn kế tiếp (tăng tốc ~4x trên CDN bị bóp băng thông đơn luồng).
 * 2. Lọc bỏ các cụm quảng cáo chèn qua #EXT-X-DISCONTINUITY (convertv9, /v9/.../segment_).
 * 3. Loại bỏ header ảnh giả mạo (PNG/GIF/JPG/WebP) bọc ngoài phân đoạn MPEG-TS.
 * 4. Dùng DohDns (IPv4-first + cache) và giữ kết nối HTTP/2 ấm cho mọi phân đoạn.
 */
object HlsStreamProxy {
    private const val MAX_SESSIONS = 48
    private const val MAX_TOTAL_CACHE_BYTES = 32L * 1024L * 1024L
    private const val DEFAULT_SMALL_LOOKAHEAD = 6
    private const val DEFAULT_MEDIUM_LOOKAHEAD = 3
    private const val DEFAULT_LARGE_LOOKAHEAD = 2

    private val adUrlRegex = Regex(
        """(?:/convertv\d+/|/v\d+/[0-9a-f]{12,}/segment_|/ads?/|/promo/|/preroll/|/midroll/)""",
        RegexOption.IGNORE_CASE
    )
    private val keyOrMapUriRegex = Regex("URI=\"([^\"]+)\"")

    private val sessionSeq = AtomicInteger(1)
    private val sessions = ConcurrentHashMap<Int, PlaylistSession>()
    private val sessionOrder = java.util.ArrayDeque<Int>()
    private val totalCachedBytes = AtomicLong(0L)

    @Volatile
    private var proxyClient: OkHttpClient? = null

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

    private val prefetchPool: ExecutorService by lazy {
        Executors.newFixedThreadPool(5) { r ->
            Thread(r, "hls-proxy-fetch").apply { isDaemon = true }
        }
    }

    private data class CachedSegment(
        val data: ByteArray,
        val offset: Int,
        val cachedAt: Long
    )

    private class PendingSegment {
        val latch = CountDownLatch(1)
        @Volatile
        var data: CachedSegment? = null
        val cancelled = AtomicBoolean(false)
        val permanentFailure = AtomicBoolean(false)
        val activeCall = AtomicReference<Call?>(null)

        fun complete(seg: CachedSegment?) {
            activeCall.set(null)
            data = seg
            latch.countDown()
        }

        fun cancel() {
            cancelled.set(true)
            activeCall.getAndSet(null)?.cancel()
            latch.countDown()
        }

        fun awaitSegment(): CachedSegment? {
            return try {
                latch.await(24, TimeUnit.SECONDS)
                if (cancelled.get()) null else data
            } catch (_: InterruptedException) {
                null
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
        var auxUrls: List<String> = emptyList()

        @Volatile
        var lastAccessAt: Long = System.currentTimeMillis()

        val segCache = ConcurrentHashMap<Int, CachedSegment>()
        val auxCache = ConcurrentHashMap<Int, ByteArray>()
        val inFlight = ConcurrentHashMap<Int, PendingSegment>()
        val avgSegBytes = AtomicLong(0L)
        val playlistLock = Any()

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
     * Đăng ký URL .m3u8 với proxy cục bộ. Trả về URL localhost nếu khởi động thành công,
     * hoặc trả về nguyên URL gốc nếu có lỗi.
     */
    fun wrapM3u8(
        upstreamUrl: String,
        headers: Map<String, String>,
        baseClient: OkHttpClient,
        prewarm: Boolean = false,
        prefetchedPlaylist: String? = null
    ): String {
        if (!upstreamUrl.startsWith("http", ignoreCase = true)) return upstreamUrl
        return try {
            ensureClient(baseClient)
            ensureStarted()
            val port = listenPort
            if (port <= 0) return upstreamUrl
            val sid = registerSession(upstreamUrl, headers)
            val session = sessions[sid]
            if (session != null && !prefetchedPlaylist.isNullOrBlank() && prefetchedPlaylist.contains("#EXTM3U")) {
                synchronized(session.playlistLock) {
                    if (session.rewrittenPlaylist == null) {
                        seedPlaylistLocked(session, upstreamUrl, prefetchedPlaylist)
                    }
                }
            }
            if (prewarm) {
                // Hủy tải trước và dọn cache RAM của các luồng cũ để dành toàn bộ băng thông + 32MB cho luồng mới
                for ((otherId, otherSession) in sessions) {
                    if (otherId != sid) {
                        otherSession.clearAll()
                    }
                }
                prefetchPool.execute {
                    sessions[sid]?.let { loadAndRewritePlaylist(it) }
                }
            }
            "http://127.0.0.1:$port/p/$sid/index.m3u8"
        } catch (_: Exception) {
            upstreamUrl
        }
    }

    private fun ensureClient(baseClient: OkHttpClient) {
        if (proxyClient != null) return
        synchronized(this) {
            if (proxyClient == null) {
                proxyClient = DohDns.buildOptimizedClient(
                    baseClient,
                    connectTimeoutSec = 4L,
                    readTimeoutSec = 6L,
                    maxRequestsPerHost = 12
                ).newBuilder()
                    .callTimeout(22, TimeUnit.SECONDS)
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

    private fun registerSession(upstreamUrl: String, headers: Map<String, String>): Int {
        val headerSig = headers.entries.sortedBy { it.key.lowercase() }
            .joinToString("&") { "${it.key.lowercase()}=${it.value}" }
        val key = "$upstreamUrl|$headerSig"

        synchronized(sessionOrder) {
            val now = System.currentTimeMillis()
            val idleCutoff = now - 2 * 60 * 60 * 1000L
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
            sessions[sid] = PlaylistSession(sid, upstreamUrl, headers, key)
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
            runCatching { socket.sendBufferSize = 128 * 1024 }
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

    private fun seedPlaylistLocked(session: PlaylistSession, finalUrl: String, rawText: String): ByteArray {
        val prevUrls = session.segUrls
        val rewritten = rewritePlaylist(session, rawText, finalUrl)
        if (!session.isVod && !session.isMaster && prevUrls.isNotEmpty() && prevUrls != session.segUrls) {
            session.clearAll()
        }
        val bytes = rewritten.toByteArray(Charsets.UTF_8)
        if (session.isVod || session.isMaster) {
            session.rewrittenPlaylist = bytes
        }
        return bytes
    }

    private fun loadAndRewritePlaylist(session: PlaylistSession, prefetchLimit: Int = Int.MAX_VALUE): ByteArray? {
        session.rewrittenPlaylist?.let { cached ->
            if (session.isVod || session.isMaster) {
                if (session.segUrls.isNotEmpty() && prefetchLimit > 0) {
                    triggerPrefetch(session, -1, minOf(prefetchLimit, 2))
                }
                return cached
            }
        }
        val outBytes = synchronized(session.playlistLock) {
            session.rewrittenPlaylist?.let { cached ->
                if (session.isVod || session.isMaster) return@synchronized cached
            }
            var fetched: FetchResult? = null
            for (attempt in 0 until 2) {
                val res = fetchRaw(session.upstreamUrl, session.headers)
                fetched = res
                if (res.bytes != null || res.permanentError) break
                if (attempt == 0) {
                    runCatching { Thread.sleep(120L) }
                }
            }
            val finalResult = fetched ?: return null
            val rawBytes = finalResult.bytes ?: return null
            val rawText = rawBytes.toString(Charsets.UTF_8)
            if (!rawText.contains("#EXTM3U")) return null
            seedPlaylistLocked(session, finalResult.finalUrl, rawText)
        }
        if (session.segUrls.isNotEmpty() && prefetchLimit > 0) {
            triggerPrefetch(session, -1, minOf(prefetchLimit, 2))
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

        val isCacheOrFlightHit = session.segCache.containsKey(idx) || session.inFlight.containsKey(idx)
        if (isCacheOrFlightHit) {
            // Nếu đoạn 0 chưa tải xong thì giữ tối đa 2 luồng tải song song (0 và 1) để đoạn 0 lên hình nhanh nhất
            if (idx != 0 || session.segCache.containsKey(0)) {
                triggerPrefetch(session, idx)
            } else {
                val room = (2 - session.inFlight.size).coerceAtLeast(0)
                if (room > 0) triggerPrefetch(session, idx, maxToSchedule = room)
            }
        } else {
            // Miss (mới mở phim hoặc tua): dọn các phân đoạn ngoài vùng tua trước, ưu tiên tải idx trước rồi mới mở rộng prefetch
            trimSessionState(session, idx, lookaheadFor(session))
            if (idx + 1 < session.segUrls.size) {
                triggerPrefetch(session, idx, maxToSchedule = 1)
            }
        }

        val seg = getOrFetchSegment(session, idx, registerInFlight = !isCacheOrFlightHit) ?: run {
            writeError(socket, 502, "Segment Fetch Failed")
            return
        }
        if (!isCacheOrFlightHit) {
            triggerPrefetch(session, idx)
        }
        writeBytes(socket, seg.data, seg.offset, "video/mp2t", rangeHeader, isHead)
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
            val fetched = fetchRaw(session.auxUrls[idx], session.headers)
            val bytes = fetched.bytes ?: run {
                writeError(socket, 502, "Aux Fetch Failed")
                return
            }
            if (bytes.size <= 2 * 1024 * 1024) {
                session.auxCache[idx] = bytes
            }
            bytes
        }
        writeBytes(socket, body, 0, "application/octet-stream", rangeHeader, isHead)
    }

    private fun rewritePlaylist(session: PlaylistSession, rawText: String, finalUrl: String): String {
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
                        val childSid = registerSession(abs, session.headers)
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
                    val childSid = registerSession(abs, session.headers)
                    variantSids.add(childSid)
                    if (bestVariantSid == -1 || (pendingBandwidth in (bestBandwidth + 1)..8_000_000L)) {
                        bestVariantSid = childSid
                        bestBandwidth = pendingBandwidth
                    }
                    out.add("http://127.0.0.1:$port/p/$childSid/index.m3u8")
                    continue
                }
                out.add(line)
            }
            // Làm ấm playlist con ưu tiên độ phân giải cao nhất (<= 8Mbps) để khớp track ExoPlayer hay chọn
            if (variantSids.isNotEmpty()) {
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

    private fun rewriteMediaPlaylist(
        session: PlaylistSession,
        lines: List<String>,
        baseUrl: HttpUrl?
    ): String {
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

        val survivingSections = filterAdSections(sections)
        val segList = ArrayList<String>()
        val auxList = ArrayList<String>()
        val port = listenPort
        val out = ArrayList<String>(headerLines.size + survivingSections.sumOf { it.segments.size * 2 } + 4)
        out.addAll(headerLines)

        for ((secIdx, section) in survivingSections.withIndex()) {
            if (secIdx > 0) {
                out.add("#EXT-X-DISCONTINUITY")
            }
            for (seg in section.segments) {
                val segIndex = segList.size
                segList.add(seg.resolvedUri)
                for (tag in seg.tags) {
                    out.add(rewriteAuxTagUri(tag, baseUrl, auxList, session.id, port))
                }
                out.add("http://127.0.0.1:$port/s/${session.id}/$segIndex.ts")
            }
        }
        if (hasEndList) {
            out.add("#EXT-X-ENDLIST")
        }

        session.isVod = hasEndList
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
            val auxIdx = auxList.size
            auxList.add(abs)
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
        // Dọn các phân đoạn đã phát xong; với phân đoạn lớn (> 2MB) giải phóng ngay để dành RAM cho tải trước
        val keepBehind = if (session.avgSegBytes.get() > 2_000_000L) currentIdx else currentIdx - 1
        for (cachedIdx in session.segCache.keys.toList()) {
            if (cachedIdx < keepBehind) {
                session.segCache.remove(cachedIdx)?.let {
                    totalCachedBytes.addAndGet(-it.data.size.toLong())
                }
            }
        }
        for ((inFlightIdx, pending) in session.inFlight.entries.toList()) {
            if (inFlightIdx < currentIdx || inFlightIdx > currentIdx + lookahead + 4) {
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
            if (totalCachedBytes.get() >= MAX_TOTAL_CACHE_BYTES) {
                val reserve = maxOf(session.avgSegBytes.get(), 1_500_000L)
                ensureCacheBudget(reserve, preferOtherSessionId = session.id)
                if (totalCachedBytes.get() >= MAX_TOTAL_CACHE_BYTES) break
            }
            scheduleSegmentFetch(session, idx)
            scheduled++
        }
    }

    private fun scheduleSegmentFetch(session: PlaylistSession, idx: Int): PendingSegment {
        session.inFlight[idx]?.let { return it }
        val pending = PendingSegment()
        val prev = session.inFlight.putIfAbsent(idx, pending)
        if (prev != null) return prev

        prefetchPool.execute {
            try {
                if (pending.cancelled.get()) {
                    pending.complete(null)
                    return@execute
                }
                val seg = downloadSegmentWithRetry(session, idx, pending)
                pending.complete(seg)
            } catch (_: Throwable) {
                pending.complete(null)
            } finally {
                session.inFlight.remove(idx, pending)
            }
        }
        return pending
    }

    private fun getOrFetchSegment(
        session: PlaylistSession,
        idx: Int,
        registerInFlight: Boolean = false
    ): CachedSegment? {
        session.segCache[idx]?.let { return it }
        val startWaitMs = System.currentTimeMillis()
        session.inFlight[idx]?.let { pending ->
            val res = pending.awaitSegment()
            if (res != null) return res
            if (pending.permanentFailure.get()) return null
            if (!pending.cancelled.get()) {
                val waitedMs = System.currentTimeMillis() - startWaitMs
                if (waitedMs < 20_000L) {
                    return downloadSegmentWithRetry(session, idx, maxAttempts = 1)
                }
                return null
            }
        }
        if (registerInFlight) {
            val ownPending = PendingSegment()
            val prev = session.inFlight.putIfAbsent(idx, ownPending)
            if (prev != null) {
                val res = prev.awaitSegment()
                if (res != null) return res
                if (prev.permanentFailure.get()) return null
            } else {
                try {
                    val seg = downloadSegmentWithRetry(session, idx, ownPending)
                    ownPending.complete(seg)
                    return seg
                } catch (_: Throwable) {
                    ownPending.complete(null)
                    return null
                } finally {
                    session.inFlight.remove(idx, ownPending)
                }
            }
        }
        return downloadSegmentWithRetry(session, idx)
    }

    private fun downloadSegmentWithRetry(
        session: PlaylistSession,
        idx: Int,
        pending: PendingSegment? = null,
        maxAttempts: Int = 2
    ): CachedSegment? {
        session.segCache[idx]?.let { return it }
        val url = session.segUrls.getOrNull(idx) ?: return null
        val backoffs = longArrayOf(150L)
        for (attempt in 0 until maxAttempts) {
            if (pending?.cancelled?.get() == true) return null
            val res = fetchRaw(url, session.headers, pending)
            if (res.bytes != null) {
                if (pending?.cancelled?.get() == true) return null
                val raw = res.bytes
                val offset = findMediaOffset(raw)
                val dummyImage = offset == 0 && hasImageHeader(raw)
                if (!dummyImage && !isTextErrorPayload(raw, offset)) {
                    return cacheSegment(session, idx, raw, offset)
                }
                if (dummyImage && raw.size < 1024) {
                    pending?.permanentFailure?.set(true)
                    return null
                }
            }
            if (res.permanentError) {
                pending?.permanentFailure?.set(true)
                return null
            }
            if (pending?.cancelled?.get() == true) return null
            if (attempt < backoffs.size && attempt + 1 < maxAttempts) {
                try {
                    Thread.sleep(backoffs[attempt])
                } catch (_: InterruptedException) {
                    return null
                }
            }
        }
        return null
    }

    private fun cacheSegment(session: PlaylistSession, idx: Int, data: ByteArray, offset: Int): CachedSegment {
        val payloadLen = (data.size - offset).coerceAtLeast(0).toLong()
        val prevAvg = session.avgSegBytes.get()
        val nextAvg = if (prevAvg == 0L) payloadLen else (prevAvg * 3L + payloadLen) / 4L
        session.avgSegBytes.set(nextAvg)

        val entry = CachedSegment(data, offset, System.currentTimeMillis())
        if (data.size.toLong() > MAX_TOTAL_CACHE_BYTES - 4L * 1024L * 1024L) return entry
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

    private fun isTextErrorPayload(bytes: ByteArray, offset: Int = 0): Boolean {
        if (offset >= bytes.size) return true
        val sampleLen = minOf(bytes.size - offset, 64)
        val prefix = String(bytes, offset, sampleLen, Charsets.US_ASCII).trimStart().lowercase()
        return prefix.startsWith("<!doctype") ||
            prefix.startsWith("<html") ||
            prefix.startsWith("<head") ||
            prefix.startsWith("<?xml") ||
            prefix.startsWith("{\"error") ||
            prefix.startsWith("{\"message") ||
            prefix.startsWith("{\"status")
    }

    private fun hasImageHeader(bytes: ByteArray): Boolean {
        if (bytes.size < 4) return false
        val b0 = bytes[0].toInt() and 0xFF
        val b1 = bytes[1].toInt() and 0xFF
        val b2 = bytes[2].toInt() and 0xFF
        val b3 = bytes[3].toInt() and 0xFF
        return (b0 == 0x89 && b1 == 0x50 && b2 == 0x4E && b3 == 0x47) || // PNG
            (b0 == 0xFF && b1 == 0xD8 && b2 == 0xFF) || // JPEG
            (b0 == 0x47 && b1 == 0x49 && b2 == 0x46 && b3 == 0x38) || // GIF
            (b0 == 0x52 && b1 == 0x49 && b2 == 0x46 && b3 == 0x46) // RIFF/WebP
    }

    /**
     * Tìm vị trí bắt đầu luồng MPEG-TS thật sau header ảnh giả (PNG/GIF/JPG/WebP) mà không copy mảng byte.
     */
    private fun findMediaOffset(bytes: ByteArray): Int {
        if (bytes.size < 384 || !hasImageHeader(bytes)) return 0

        val limit = minOf(65536, bytes.size - 188 - 1)
        for (off in 8..limit) {
            if (bytes[off] == 0x47.toByte() && bytes[off + 188] == 0x47.toByte()) {
                val ok3 = off + 376 >= bytes.size || bytes[off + 376] == 0x47.toByte()
                val ok4 = off + 564 >= bytes.size || bytes[off + 564] == 0x47.toByte()
                if (ok3 && ok4) {
                    return off
                }
            }
        }
        return 0
    }

    private fun fetchRaw(
        url: String,
        headers: Map<String, String>,
        pending: PendingSegment? = null
    ): FetchResult {
        val client = proxyClient ?: return FetchResult(url, null)
        return try {
            val reqBuilder = Request.Builder().url(url)
            for ((k, v) in headers) {
                if (v.isNotEmpty()) reqBuilder.header(k, v)
            }
            val call = client.newCall(reqBuilder.build())
            if (pending != null) {
                pending.activeCall.set(call)
                if (pending.cancelled.get()) {
                    call.cancel()
                    pending.activeCall.compareAndSet(call, null)
                    return FetchResult(url, null)
                }
            }
            try {
                call.execute().use { resp ->
                    if (!resp.isSuccessful) {
                        val isPerm = resp.code == 401 || resp.code == 403 || resp.code == 404 || resp.code == 410
                        return FetchResult(resp.request.url.toString(), null, permanentError = isPerm)
                    }
                    val bodyBytes = resp.body?.bytes()?.takeIf { it.isNotEmpty() }
                        ?: return FetchResult(resp.request.url.toString(), null)
                    FetchResult(resp.request.url.toString(), bodyBytes)
                }
            } finally {
                pending?.activeCall?.compareAndSet(call, null)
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
        val out = BufferedOutputStream(socket.getOutputStream(), 64 * 1024)
        val totalLen = (bytes.size - offset).coerceAtLeast(0)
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
