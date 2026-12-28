package com.xiaophim

import com.khophim.common.AnimeMappingHelper
import com.khophim.common.CHROME_UA
import com.khophim.common.DohDns
import com.khophim.common.DomainUpdater
import com.khophim.common.EpisodeProgressHelper
import com.khophim.common.HlsStreamProxy
import com.khophim.common.PageDeduplicator
import com.khophim.common.StreamcDecryptor
import com.khophim.common.TmdbCreditsHelper
import com.khophim.common.applySkipSyncIds
import com.khophim.common.is4kHint
import com.khophim.common.resolutionFromHint
import com.khophim.common.str
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONArray
import org.json.JSONObject
import org.jsoup.nodes.Element
import java.io.InputStream
import java.net.ConnectException
import java.net.URLEncoder
import java.net.UnknownHostException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class XiaoPhimProvider : MainAPI() {

    override var mainUrl = "https://xiaophim.site"
    override var name = "XiaoPhim"
    override var lang = "vi"
    override val hasMainPage = true
    override val supportedTypes = setOf(
        TvType.Movie,
        TvType.TvSeries,
        TvType.Anime,
        TvType.AsianDrama
    )

    private val domainUpdater = DomainUpdater("xiaophim")

    private val optimizedClient: OkHttpClient by lazy {
        DohDns.buildOptimizedClient(app.baseClient)
    }

    private val probeClient: OkHttpClient by lazy {
        optimizedClient.newBuilder()
            .connectTimeout(2000, TimeUnit.MILLISECONDS)
            .readTimeout(2500, TimeUnit.MILLISECONDS)
            .callTimeout(3500, TimeUnit.MILLISECONDS)
            .build()
    }

    private data class ProbeResult(
        val alive: Boolean,
        val prefetchedPlaylist: String? = null,
        val hostDead: Boolean = false,
        val timedOut: Boolean = false,
        val httpCode: Int = 0,
        val detectedLinkType: ExtractorLinkType? = null,
        val effectiveHeaders: Map<String, String>? = null
    )

    private data class HealthCacheEntry(
        val expiresAt: Long,
        val alive: Boolean,
        val headerMode: Int = 0 // 0 = default, 1 = bare, 2 = ownOrigin
    )

    private data class SpecialMeta(
        val kind: String,
        val kindRank: Int,
        val num: Int?,
        val subFraction: Int,
        val mergeKey: String,
        val displayLabel: String
    )

    private val streamVsmovHealth = ConcurrentHashMap<String, Pair<Long, Boolean>>()
    private val streamVsmovUrlHealth = ConcurrentHashMap<String, HealthCacheEntry>()
    private val streamBandwidthRegex = Regex("""(?:^|[,:\s])(?:AVERAGE-)?BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)
    private val mapUriRegex = Regex("URI=\"([^\"]+)\"", RegexOption.IGNORE_CASE)
    private val xiaophimDomainRegex = Regex(
        """^https?://(?:www\.)?xiaophim\.[a-z0-9-]+(?:\.[a-z]{2,4})?(?::\d+)?(?=$|[/?#])""",
        RegexOption.IGNORE_CASE
    )
    private val dubTmRegex = Regex("""\btm\b""")
    private val epLeadStripRegex = Regex("""^(?:tập|tap|ep(?:isode)?)\s*\.?\s*""", RegexOption.IGNORE_CASE)
    private val epPrefixNumRegex = Regex("""(?:tập|tap|ep(?:isode)?)\s*\.?\s*(\d+(?:\.\d+)?)""", RegexOption.IGNORE_CASE)
    private val epDecimalNumRegex = Regex("""\b(\d+\.\d+)\b""")
    private val epNumRegex = Regex("""\b(\d+)\b""")
    private val specialLabelRegex = Regex(
        """(?<![\p{L}])(ngoại\s*truyện|ngoai\s*truyen|phim\s*ngắn|phim\s*ngan|special|bonus|extra|recap|movie|ova|ona|oad|sp|pv)(?![\p{L}])""",
        RegexOption.IGNORE_CASE
    )
    private val specialAfterNumRegex = Regex("""^[\s.:#_\-/]*(\d+(?:\.\d+)?)(?![\p{L}\d.])""")
    private val specialBeforeNumRegex = Regex("""(?<![\p{L}\d.])(\d+(?:\.\d+)?)[\s.:#_\-/]*$""")
    private val specialAnyNumRegex = Regex("""(?<![\p{L}\d.])(\d+(?:\.\d+)?)(?![\p{L}\d.])""")
    private val multiSpaceRegex = Regex("""\s+""")
    private val queryUrlRegex = Regex("""[?&]url=([^&#]+)""", RegexOption.IGNORE_CASE)
    private val streamVsmovVideoRegex = Regex(
        """^https?://(?:[^/?#]*\.)?streamvsmov\.[^/?#]+/video/""",
        RegexOption.IGNORE_CASE
    )
    private val nextPushCallRegex = Regex(
        """(?:self\.__next_f|\(self\.__next_f\s*=\s*self\.__next_f\s*\|\|\s*\[\]\))\s*\.push\s*\(""",
        RegexOption.IGNORE_CASE
    )

    private suspend fun <T, R> List<T>.mapBounded(
        maxConcurrency: Int,
        transform: suspend (T) -> R
    ): List<R> {
        if (isEmpty()) return emptyList()
        if (size == 1) return listOf(transform(first()))
        val limit = maxConcurrency.coerceAtLeast(1)
        val sem = Semaphore(limit)
        return coroutineScope {
            map { item ->
                async {
                    sem.withPermit { transform(item) }
                }
            }.awaitAll()
        }
    }

    private fun putHealthCache(
        map: ConcurrentHashMap<String, Pair<Long, Boolean>>,
        key: String,
        alive: Boolean,
        now: Long,
        maxSize: Int = 120
    ) {
        if (map.size >= maxSize) {
            for ((k, v) in map) {
                if (v.first <= now) map.remove(k)
            }
            if (map.size >= maxSize) {
                val dropCount = (map.size - maxSize) + (maxSize / 4).coerceAtLeast(1)
                map.entries.sortedBy { it.value.first }.take(dropCount).forEach { map.remove(it.key) }
            }
        }
        val ttlMs = if (alive) 5 * 60 * 1000L else 45 * 1000L
        map[key] = (now + ttlMs) to alive
    }

    private fun putUrlHealthCache(
        map: ConcurrentHashMap<String, HealthCacheEntry>,
        key: String,
        alive: Boolean,
        headerMode: Int,
        now: Long,
        maxSize: Int = 120
    ) {
        if (map.size >= maxSize) {
            for ((k, v) in map) {
                if (v.expiresAt <= now) map.remove(k)
            }
            if (map.size >= maxSize) {
                val dropCount = (map.size - maxSize) + (maxSize / 4).coerceAtLeast(1)
                map.entries.sortedBy { it.value.expiresAt }.take(dropCount).forEach { map.remove(it.key) }
            }
        }
        val ttlMs = if (alive) 5 * 60 * 1000L else 45 * 1000L
        map[key] = HealthCacheEntry(now + ttlMs, alive, headerMode)
    }

    private fun stripTruncatedTrailingLine(text: String, hitEof: Boolean): String {
        if (hitEof) return text
        val lastNl = text.lastIndexOf('\n')
        return if (lastNl >= 0) text.substring(0, lastNl) else ""
    }

    private fun hasMediaPlaylistEntries(text: String): Boolean {
        for (raw in text.lineSequence()) {
            val line = raw.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-MAP", ignoreCase = true)) return true
            } else {
                return true
            }
        }
        return false
    }

    private fun readPrefixBytes(stream: InputStream, maxBytes: Int = 16 * 1024): Pair<ByteArray, Boolean> {
        val out = ByteArray(maxBytes)
        var total = 0
        var hitEof = false
        while (total < maxBytes) {
            val n = stream.read(out, total, maxBytes - total)
            if (n < 0) {
                hitEof = true
                break
            }
            if (n == 0) continue
            total += n
        }
        if (!hitEof && total == maxBytes) {
            hitEof = stream.read() < 0
        }
        return (if (total == out.size) out else out.copyOf(total)) to hitEof
    }

    private fun readPrefixUtf8(stream: InputStream, maxBytes: Int = 16 * 1024): Pair<String, Boolean> {
        val (bytes, hitEof) = readPrefixBytes(stream, maxBytes)
        val text = if (bytes.isNotEmpty()) String(bytes, Charsets.UTF_8) else ""
        return text to hitEof
    }

    private fun sniffBinaryVideo(bytes: ByteArray): Boolean {
        if (bytes.size >= 8 &&
            bytes[4] == 'f'.code.toByte() && bytes[5] == 't'.code.toByte() &&
            bytes[6] == 'y'.code.toByte() && bytes[7] == 'p'.code.toByte()
        ) return true
        if (bytes.size >= 4 &&
            (bytes[0].toInt() and 0xFF) == 0x1A && (bytes[1].toInt() and 0xFF) == 0x45 &&
            (bytes[2].toInt() and 0xFF) == 0xDF && (bytes[3].toInt() and 0xFF) == 0xA3
        ) return true
        if (bytes.size >= 3 &&
            bytes[0] == 'F'.code.toByte() && bytes[1] == 'L'.code.toByte() && bytes[2] == 'V'.code.toByte()
        ) return true
        if (bytes.size >= 189 &&
            (bytes[0].toInt() and 0xFF) == 0x47 && (bytes[188].toInt() and 0xFF) == 0x47
        ) return true
        return false
    }

    private fun extractVariantUrls(masterText: String, baseUrl: HttpUrl): List<String> {
        val variants = ArrayList<Pair<Long, String>>()
        val seen = HashSet<String>()
        var expectVariant = false
        var lastBandwidth = 0L
        for (rawLine in masterText.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    expectVariant = true
                    lastBandwidth = streamBandwidthRegex.find(line)
                        ?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                }
                continue
            }
            if (expectVariant) {
                val resolved = baseUrl.resolve(line)?.toString()
                if (!resolved.isNullOrBlank() && seen.add(resolved)) {
                    variants.add(lastBandwidth to resolved)
                }
                expectVariant = false
                lastBandwidth = 0L
            }
        }
        variants.sortByDescending { it.first }
        return variants.map { it.second }.take(2)
    }

    private fun extractFirstMediaUrl(mediaText: String, baseUrl: HttpUrl): String? {
        var mapFallback: String? = null
        var expectSeg = false
        for (rawLine in mediaText.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-MAP", ignoreCase = true) && mapFallback == null) {
                    val uri = mapUriRegex.find(line)?.groupValues?.getOrNull(1)
                    if (!uri.isNullOrBlank()) {
                        mapFallback = baseUrl.resolve(uri)?.toString()
                    }
                } else if (line.startsWith("#EXTINF", ignoreCase = true)) {
                    expectSeg = true
                }
                continue
            }
            if (expectSeg) {
                return baseUrl.resolve(line)?.toString() ?: mapFallback
            }
        }
        return mapFallback
    }

    private fun probeFirstSegment(
        segUrl: String,
        reqHeaders: Map<String, String>,
        playlistHost: String? = null
    ): ProbeResult {
        val segHost = segUrl.toHttpUrlOrNull()?.host?.lowercase()
        val sameHostAsPlaylist = playlistHost == null || segHost == null || segHost == playlistHost
        return try {
            val reqBuilder = Request.Builder()
                .url(segUrl)
                .header("Range", "bytes=0-511")
            for ((k, v) in reqHeaders) reqBuilder.header(k, v)
            probeClient.newCall(reqBuilder.build()).execute().use { resp ->
                when (resp.code) {
                    404, 410, 403 -> ProbeResult(alive = false, hostDead = false, httpCode = resp.code)
                    408, 429 -> ProbeResult(alive = false, hostDead = false, timedOut = true, httpCode = resp.code)
                    400, 405, 416 -> ProbeResult(alive = true, httpCode = resp.code)
                    in 500..599 -> ProbeResult(alive = false, hostDead = false, timedOut = true, httpCode = resp.code)
                    in 200..299 -> {
                        val contentType = resp.header("Content-Type")?.lowercase().orEmpty()
                        val stream = resp.body?.byteStream() ?: return@use ProbeResult(alive = false, hostDead = false)
                        val buf = ByteArray(64)
                        var read = 0
                        while (read < buf.size) {
                            val n = stream.read(buf, read, buf.size - read)
                            if (n <= 0) break
                            read += n
                        }
                        if (read <= 0) return@use ProbeResult(alive = false, hostDead = false)
                        val isTextLike = contentType.contains("text/html") ||
                            contentType.contains("application/json") ||
                            contentType.contains("text/plain")
                        if (isTextLike) {
                            val head = String(buf, 0, read, Charsets.UTF_8).trimStart()
                            if (contentType.contains("text/html") || head.startsWith("<") || head.startsWith("{")) {
                                return@use ProbeResult(alive = false, hostDead = false)
                            }
                        }
                        ProbeResult(alive = true)
                    }
                    else -> ProbeResult(alive = false, hostDead = false, httpCode = resp.code)
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: UnknownHostException) {
            ProbeResult(alive = false, hostDead = sameHostAsPlaylist)
        } catch (_: ConnectException) {
            ProbeResult(alive = false, hostDead = sameHostAsPlaylist)
        } catch (_: Exception) {
            // Do not falsely demote slow 4K CDNs on segment read timeout alone
            ProbeResult(alive = true)
        }
    }

    private suspend fun probeM3u8(
        m3u8Url: String,
        reqHeaders: Map<String, String>,
        checkFirstSegment: Boolean = true
    ): ProbeResult = withContext(Dispatchers.IO) {
        fun classifyHttpFailure(code: Int): ProbeResult = when {
            code in 500..599 -> ProbeResult(alive = false, hostDead = false, timedOut = true, httpCode = code)
            code == 403 || code == 405 || code == 408 || code == 429 ->
                ProbeResult(alive = false, hostDead = false, timedOut = true, httpCode = code)
            else -> ProbeResult(alive = false, hostDead = false, httpCode = code)
        }

        fun classifyException(e: Exception): ProbeResult {
            val isUnreachable = e is UnknownHostException || e is ConnectException
            return ProbeResult(alive = false, hostDead = isUnreachable, timedOut = !isUnreachable)
        }

        val originalHttpUrl = m3u8Url.toHttpUrlOrNull() ?: return@withContext ProbeResult(alive = false, hostDead = false)
        val playlistHost = originalHttpUrl.host.lowercase()
        try {
            val reqBuilder = Request.Builder().url(m3u8Url)
            for ((k, v) in reqHeaders) reqBuilder.header(k, v)
            probeClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) {
                    return@use classifyHttpFailure(resp.code)
                }
                val contentType = resp.header("Content-Type")?.lowercase().orEmpty()
                if (contentType.contains("video/mp4") ||
                    contentType.contains("video/webm") ||
                    contentType.contains("video/x-matroska") ||
                    contentType.contains("video/quicktime")
                ) {
                    return@use ProbeResult(alive = true, detectedLinkType = ExtractorLinkType.VIDEO)
                }
                val finalUrl = resp.request.url
                val wasRedirected = (finalUrl != originalHttpUrl)
                val stream = resp.body?.byteStream() ?: return@use ProbeResult(alive = false, hostDead = false)
                val (rawBytes, hitEof) = readPrefixBytes(stream)
                if (!contentType.contains("mpegurl") && sniffBinaryVideo(rawBytes)) {
                    return@use ProbeResult(alive = true, detectedLinkType = ExtractorLinkType.VIDEO)
                }
                val rawText = if (rawBytes.isNotEmpty()) String(rawBytes, Charsets.UTF_8) else ""
                val trimmed = rawText.removePrefix("\uFEFF").trimStart()
                if (!trimmed.startsWith("#EXTM3U", ignoreCase = true)) {
                    return@use ProbeResult(alive = false, hostDead = false)
                }
                val safePrefetch = if (!wasRedirected && hitEof) trimmed else null
                val parseableText = stripTruncatedTrailingLine(trimmed, hitEof)
                if (trimmed.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    val variants = extractVariantUrls(parseableText, finalUrl)
                    if (variants.isEmpty()) {
                        return@use ProbeResult(alive = !hitEof, hostDead = false)
                    }
                    var anyHostDead = false
                    var allHostDead = true
                    var anyTimedOut = false
                    var firstAuthCode = 0
                    for (variantUrl in variants) {
                        val varReq = Request.Builder().url(variantUrl)
                        for ((k, v) in reqHeaders) varReq.header(k, v)
                        val varResult = try {
                            probeClient.newCall(varReq.build()).execute().use { vResp ->
                                if (!vResp.isSuccessful) {
                                    return@use classifyHttpFailure(vResp.code)
                                }
                                val vFinalUrl = vResp.request.url
                                val vStream = vResp.body?.byteStream()
                                    ?: return@use ProbeResult(alive = false, hostDead = false)
                                val (vText, vHitEof) = readPrefixUtf8(vStream)
                                val vTrimmed = vText.removePrefix("\uFEFF").trimStart()
                                if (!vTrimmed.startsWith("#EXTM3U", ignoreCase = true)) {
                                    return@use ProbeResult(alive = false, hostDead = false)
                                }
                                val vIsMaster = vTrimmed.contains("#EXT-X-STREAM-INF", ignoreCase = true)
                                val vHasEntries = !vHitEof || vIsMaster || hasMediaPlaylistEntries(vTrimmed)
                                if (!vHasEntries) {
                                    return@use ProbeResult(alive = false, hostDead = false)
                                }
                                if (checkFirstSegment && !vIsMaster) {
                                    val vParseable = stripTruncatedTrailingLine(vTrimmed, vHitEof)
                                    val firstSeg = extractFirstMediaUrl(vParseable, vFinalUrl)
                                    if (firstSeg != null) {
                                        val segRes = probeFirstSegment(firstSeg, reqHeaders, playlistHost)
                                        if (!segRes.alive) return@use segRes
                                    }
                                }
                                ProbeResult(alive = true)
                            }
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            classifyException(e)
                        }
                        if (varResult.alive) {
                            return@use ProbeResult(alive = true, prefetchedPlaylist = safePrefetch)
                        }
                        if (firstAuthCode == 0 && (varResult.httpCode == 401 || varResult.httpCode == 403)) {
                            firstAuthCode = varResult.httpCode
                        }
                        if (varResult.timedOut) anyTimedOut = true
                        if (varResult.hostDead) anyHostDead = true else allHostDead = false
                    }
                    return@use ProbeResult(
                        alive = false,
                        hostDead = anyHostDead && allHostDead,
                        timedOut = anyTimedOut && !anyHostDead,
                        httpCode = firstAuthCode
                    )
                }

                val hasEntries = !hitEof || hasMediaPlaylistEntries(trimmed)
                if (!hasEntries) {
                    return@use ProbeResult(alive = false, hostDead = false)
                }
                if (checkFirstSegment) {
                    val firstSeg = extractFirstMediaUrl(parseableText, finalUrl)
                    if (firstSeg != null) {
                        val segRes = probeFirstSegment(firstSeg, reqHeaders, playlistHost)
                        if (!segRes.alive) return@use segRes
                    }
                }
                ProbeResult(alive = true, prefetchedPlaylist = safePrefetch)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            classifyException(e)
        }
    }

    private suspend fun probeM3u8WithHeaderFallback(
        m3u8Url: String,
        primaryHeaders: Map<String, String>,
        checkFirstSegment: Boolean
    ): Triple<ProbeResult, Map<String, String>, Int> {
        var result = probeM3u8(m3u8Url, primaryHeaders, checkFirstSegment = checkFirstSegment)
        var activeHeaders = primaryHeaders
        var headerMode = 0
        if (!result.alive && (result.httpCode == 401 || result.httpCode == 403)) {
            val bareHeaders = mapOf("User-Agent" to CHROME_UA)
            if (primaryHeaders != bareHeaders) {
                val bareProbe = probeM3u8(m3u8Url, bareHeaders, checkFirstSegment = checkFirstSegment)
                if (bareProbe.alive) {
                    return Triple(bareProbe.copy(effectiveHeaders = bareHeaders), bareHeaders, 1)
                }
                if (bareProbe.httpCode == 401 || bareProbe.httpCode == 403) {
                    result = bareProbe
                }
            }
            val ownOrigin = originOf(m3u8Url)
            if (!ownOrigin.isNullOrBlank()) {
                val ownHeaders = mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to "$ownOrigin/",
                    "Origin" to ownOrigin
                )
                if (ownHeaders != primaryHeaders) {
                    val ownProbe = probeM3u8(m3u8Url, ownHeaders, checkFirstSegment = checkFirstSegment)
                    if (ownProbe.alive) {
                        return Triple(ownProbe.copy(effectiveHeaders = ownHeaders), ownHeaders, 2)
                    }
                    result = ownProbe
                    activeHeaders = ownHeaders
                    headerMode = 2
                }
            }
        }
        return Triple(result, activeHeaders, headerMode)
    }

    private suspend fun probeStreamVsmov(m3u8Url: String): ProbeResult {
        val host = m3u8Url.toHttpUrlOrNull()?.host?.lowercase() ?: return ProbeResult(alive = true)
        val bareHeaders = mapOf("User-Agent" to CHROME_UA)
        val ownOrigin = originOf(m3u8Url)
        val ownHeaders = if (!ownOrigin.isNullOrBlank()) {
            mapOf(
                "User-Agent" to CHROME_UA,
                "Referer" to "$ownOrigin/",
                "Origin" to ownOrigin
            )
        } else {
            null
        }
        val now = System.currentTimeMillis()
        streamVsmovUrlHealth[m3u8Url]?.let { entry ->
            if (now < entry.expiresAt) {
                val cachedHeaders = when {
                    !entry.alive -> null
                    entry.headerMode == 1 -> bareHeaders
                    entry.headerMode == 2 -> ownHeaders
                    else -> null
                }
                return ProbeResult(
                    alive = entry.alive,
                    hostDead = false,
                    effectiveHeaders = cachedHeaders
                )
            }
            streamVsmovUrlHealth.remove(m3u8Url)
        }
        streamVsmovHealth[host]?.let { (expiresAt, alive) ->
            if (now < expiresAt) {
                if (!alive) return ProbeResult(alive = false, hostDead = true)
            } else {
                streamVsmovHealth.remove(host)
            }
        }
        val (result, _, headerMode) = probeM3u8WithHeaderFallback(m3u8Url, headers, checkFirstSegment = true)
        val storeNow = System.currentTimeMillis()
        if (!result.timedOut) {
            putUrlHealthCache(
                streamVsmovUrlHealth,
                m3u8Url,
                result.alive,
                if (result.alive) headerMode else 0,
                storeNow,
                maxSize = 120
            )
        }
        if (result.alive) {
            putHealthCache(streamVsmovHealth, host, true, storeNow, maxSize = 48)
        } else if (result.hostDead) {
            putHealthCache(streamVsmovHealth, host, false, storeNow, maxSize = 48)
        }
        return result
    }

    private val http: Requests by lazy {
        Requests(optimizedClient)
    }

    private val headers get() = mapOf(
        "User-Agent" to CHROME_UA,
        "Referer" to "${mainUrl.trimEnd('/')}/"
    )

    private fun normalizeDomainUrl(url: String): String {
        val cleanMain = mainUrl.trimEnd('/')
        val trimmed = url.trim()
        val abs = when {
            trimmed.startsWith("//") -> "https:$trimmed"
            trimmed.startsWith("/") -> "$cleanMain$trimmed"
            else -> trimmed
        }
        return abs.replace(xiaophimDomainRegex, cleanMain)
    }

    private fun updateMainUrlFromRedirect(finalUrl: String?) {
        val candidate = finalUrl?.trim().orEmpty()
        if (candidate.isEmpty()) return
        val matched = xiaophimDomainRegex.find(candidate)?.value?.trimEnd('/') ?: return
        val current = mainUrl.trimEnd('/')
        if (matched.startsWith("http://", ignoreCase = true) &&
            current.startsWith("https://", ignoreCase = true) &&
            matched.substringAfter("://").equals(current.substringAfter("://"), ignoreCase = true)
        ) {
            return
        }
        if (matched.isNotEmpty() && !matched.equals(current, ignoreCase = true)) {
            mainUrl = matched
        }
    }

    private fun normalizeMediaUrl(raw: String?): String {
        val trimmed = raw?.trim().orEmpty().replace("&amp;", "&")
        if (trimmed.isEmpty() || trimmed.equals("null", ignoreCase = true)) return ""
        val cleanMain = mainUrl.trimEnd('/')
        val abs = when {
            trimmed.startsWith("//") -> "https:$trimmed"
            trimmed.startsWith("/") -> "$cleanMain$trimmed"
            else -> trimmed
        }
        return if (abs.startsWith("http://", ignoreCase = true) || abs.startsWith("https://", ignoreCase = true)) {
            abs
        } else {
            ""
        }
    }

    private fun originOf(url: String): String? {
        val parsed = url.toHttpUrlOrNull() ?: return null
        val defaultPort = if (parsed.scheme.equals("https", ignoreCase = true)) 443 else 80
        val portPart = if (parsed.port != defaultPort) ":${parsed.port}" else ""
        return "${parsed.scheme}://${parsed.host}$portPart"
    }

    private fun isSecure4kUrl(url: String): Boolean {
        val cleanPath = url.substringBefore('?').substringBefore('#').lowercase()
        return url.contains("secure-play/media4k", ignoreCase = true) ||
            (cleanPath.contains("secure-play/") && cleanPath.contains("4k"))
    }

    private fun isDirectVideoPath(cleanUrl: String): Boolean {
        val lower = cleanUrl.lowercase()
        return lower.endsWith(".mp4") ||
            lower.endsWith(".mkv") ||
            lower.endsWith(".webm") ||
            lower.endsWith(".mov")
    }

    private fun isExplicitDirectMediaUrl(url: String): Boolean {
        val cleanPath = url.substringBefore('?').substringBefore('#').lowercase()
        return cleanPath.endsWith(".m3u8") ||
            cleanPath.endsWith(".mpd") ||
            isDirectVideoPath(cleanPath) ||
            streamVsmovVideoRegex.containsMatchIn(url) ||
            cleanPath.contains("/eyj")
    }

    private fun isDirectStreamCandidate(url: String?): Boolean {
        if (url.isNullOrBlank()) return false
        val cleanPath = url.substringBefore('?').substringBefore('#').lowercase()
        if (cleanPath.endsWith(".m3u8") ||
            cleanPath.endsWith(".mpd") ||
            isDirectVideoPath(cleanPath) ||
            streamVsmovVideoRegex.containsMatchIn(url) ||
            cleanPath.contains("/eyj")
        ) {
            return true
        }
        val host = url.toHttpUrlOrNull()?.host?.lowercase().orEmpty()
        if (host.contains("streamc") ||
            cleanPath.endsWith(".html") ||
            cleanPath.endsWith(".htm") ||
            (cleanPath.endsWith(".php") && !cleanPath.contains("m3u8") && !cleanPath.contains("hls")) ||
            cleanPath.contains("/embed.php") ||
            cleanPath.contains("/embed/") ||
            cleanPath.contains("/iframe/") ||
            cleanPath.contains("/player/") ||
            cleanPath.contains("/watch/") ||
            cleanPath.contains("/e/")
        ) {
            return false
        }
        return true
    }

    private fun inferLinkType(url: String): ExtractorLinkType {
        val cleanPath = url.substringBefore('?').substringBefore('#').lowercase()
        return when {
            cleanPath.endsWith(".mpd") -> ExtractorLinkType.DASH
            isDirectVideoPath(cleanPath) -> ExtractorLinkType.VIDEO
            else -> ExtractorLinkType.M3U8
        }
    }

    private suspend fun ensureDomain(force: Boolean = false) =
        domainUpdater.ensure(http, force) { mainUrl = it.trimEnd('/') }

    override val mainPage = mainPageOf(
        "/phim-bo" to "Phim Bộ",
        "/phim-le" to "Phim Lẻ",
        "/c/anime.anime" to "Anime",
        "/c/4k.4k" to "Phim 4K",
        "/c/top-tmdb.top-tmdb" to "Top TMDB",
        "/c/marvel.marvel" to "Marvel",
        "/c/the-gioi-phep-thuat.the-gioi-phep-thuat" to "Thế Giới Phép Thuật",
        "/c/chau-tinh-tri.chau-tinh-tri" to "Châu Tinh Trì"
    )

    private fun isValidHref(raw: String?): Boolean {
        val t = raw?.trim().orEmpty()
        return t.isNotEmpty() && t != "#" &&
            !t.startsWith("javascript:", ignoreCase = true) &&
            !t.startsWith("mailto:", ignoreCase = true) &&
            !t.startsWith("tel:", ignoreCase = true)
    }

    private fun fixImageUrl(raw: String?): String? {
        val t = raw?.trim().orEmpty()
        if (t.isEmpty() || t.startsWith("data:", ignoreCase = true)) return null
        return fixUrlNull(t)
    }

    private fun extractPosterUrl(img: Element?): String? {
        if (img == null) return null
        val attrs = arrayOf("data-src", "data-original", "data-lazy-src", "data-lazyload", "data-bg", "src")
        for (attr in attrs) {
            fixImageUrl(img.attr(attr))?.let { return it }
        }
        val srcsetFirst = img.attr("srcset").substringBefore(',').trim().substringBefore(' ')
        return fixImageUrl(srcsetFirst)
    }

    private fun toSearchResponse(el: Element, isMoviePage: Boolean = false): SearchResponse? {
        val link = el.selectFirst("h4.item-title a, a.v-thumbnail, a.item-title, a[href*='/phim/']") ?: return null
        val rawHref = link.attr("href").takeIf { isValidHref(it) } ?: return null
        val href = fixUrlNull(normalizeDomainUrl(rawHref)) ?: return null
        val title = el.selectFirst("h4.item-title a, a.item-title")?.attr("title")?.trim()?.ifBlank { null }
            ?: el.selectFirst("h4.item-title a, a.item-title")?.text()?.trim()?.ifBlank { null }
            ?: link.attr("title").trim().ifBlank { null }
            ?: link.text().trim().ifBlank { null }
            ?: return null
        val img = el.selectFirst("img")
        val poster = extractPosterUrl(img)
        val badgeText = el.selectFirst(".pin-new strong, .badge, .episode")?.text()?.trim() ?: ""
        val tvType = if (isMoviePage) TvType.Movie else TvType.TvSeries
        val epNum = EpisodeProgressHelper.parseEpCountFromBadge(badgeText, isMovie = isMoviePage)

        return newAnimeSearchResponse(title, href, tvType) {
            this.posterUrl = poster
            if (epNum != null && !isMoviePage) {
                addDubStatus(dubExist = false, subExist = true, subEpisodes = epNum)
            }
        }
    }

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        val sep = if (request.data.contains("?")) "&" else "?"
        val resp = try {
            http.get("${mainUrl.trimEnd('/')}${request.data}${sep}page=$page", headers = headers, timeout = 10L)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            ensureDomain(force = true)
            http.get("${mainUrl.trimEnd('/')}${request.data}${sep}page=$page", headers = headers, timeout = 10L)
        }
        updateMainUrlFromRedirect(resp.url)
        val doc = resp.document
        val isMoviePage = request.data == "/phim-le"
        val cards = doc.select(".sw-item").ifEmpty { doc.select(".movie-item, .film-item, article.item") }
        val rawItems = cards.mapNotNull { toSearchResponse(it, isMoviePage) }
        val items = PageDeduplicator.dedupePage("xiaophim|${request.data}", page, rawItems)
        val hasNext = page < 500 && items.isNotEmpty() && (
            doc.selectFirst("a[rel=next], .pagination .next a, a[aria-label~=next]") != null ||
                rawItems.size >= 20
            )
        return newHomePageResponse(request.name, items, hasNext)
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val trimmedQuery = query.trim()
        if (trimmedQuery.isEmpty()) return emptyList()
        val encoded = URLEncoder.encode(trimmedQuery, "UTF-8")
        // Dùng Accept */* để tránh lỗi 406 Not Acceptable từ Apache mod_negotiation trên /api/search
        val searchHeaders = headers + ("Accept" to "*/*")
        val resp = try {
            http.get(
                "${mainUrl.trimEnd('/')}/api/search?q=$encoded",
                headers = searchHeaders,
                timeout = 10L
            )
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            ensureDomain(force = true)
            http.get(
                "${mainUrl.trimEnd('/')}/api/search?q=$encoded",
                headers = headers + ("Accept" to "*/*"),
                timeout = 10L
            )
        }
        updateMainUrlFromRedirect(resp.url)
        val cleanText = resp.text.removePrefix("\uFEFF").trimStart()
        if (!cleanText.startsWith("{")) return emptyList()
        val json = try {
            JSONObject(cleanText)
        } catch (_: Exception) {
            return emptyList()
        }
        val movies = json.optJSONArray("movies")
            ?: json.optJSONArray("items")
            ?: json.optJSONArray("data")
            ?: json.optJSONObject("data")?.optJSONArray("items")
            ?: json.optJSONObject("data")?.optJSONArray("movies")
            ?: return emptyList()
        val cleanMain = mainUrl.trimEnd('/')
        val list = ArrayList<SearchResponse>(movies.length())
        for (i in 0 until movies.length()) {
            val m = movies.optJSONObject(i) ?: continue
            val rawSlug = m.str("slug")?.trimStart('/')
            val href = if (!rawSlug.isNullOrBlank()) {
                "$cleanMain/phim/$rawSlug"
            } else {
                m.str("url")?.takeIf { isValidHref(it) }?.let { fixUrlNull(normalizeDomainUrl(it)) }
            } ?: continue
            val title = m.str("name") ?: m.str("title") ?: continue
            val poster = fixImageUrl(m.str("thumb_url") ?: m.str("poster_url") ?: m.str("poster") ?: m.str("thumb"))
            val rawType = (m.str("type") ?: "").lowercase()
            val tvType = when {
                rawType == "single" || rawType == "1" || rawType == "movie" -> TvType.Movie
                rawType == "hoathinh" || rawType == "anime" -> TvType.Anime
                else -> TvType.TvSeries
            }
            val epCurr = m.str("episode_current") ?: ""
            val epNum = EpisodeProgressHelper.parseEpCountFromBadge(epCurr, isMovie = (tvType == TvType.Movie))

            list.add(
                newAnimeSearchResponse(title, href, tvType) {
                    this.posterUrl = poster
                    if (epNum != null && tvType != TvType.Movie) {
                        addDubStatus(dubExist = false, subExist = true, subEpisodes = epNum)
                    }
                }
            )
        }
        return PageDeduplicator.dedupeList(list)
    }

    private fun findNextPushStringLiterals(
        scriptData: String,
        onlyContainingSeasons: Boolean = true,
        onlyTagOne: Boolean = false
    ): List<String> {
        val result = ArrayList<String>(4)
        val len = scriptData.length
        var pos = 0
        while (pos < len) {
            val match = nextPushCallRegex.find(scriptData, pos) ?: break
            var p = match.range.last + 1
            while (p < len && scriptData[p].isWhitespace()) p++
            if (p >= len || scriptData[p] != '[') {
                pos = match.range.last + 1
                continue
            }
            p++
            while (p < len && scriptData[p].isWhitespace()) p++
            val digitStart = p
            while (p < len && scriptData[p].isDigit()) p++
            if (p == digitStart) {
                pos = p
                continue
            }
            val tag = scriptData.substring(digitStart, p)
            while (p < len && scriptData[p].isWhitespace()) p++
            if (p >= len || scriptData[p] != ',') {
                pos = p
                continue
            }
            p++
            while (p < len && scriptData[p].isWhitespace()) p++
            if (p >= len || scriptData[p] != '"') {
                pos = p
                continue
            }

            val strStart = p
            p++
            var escape = false
            var strEnd = -1
            while (p < len) {
                val c = scriptData[p]
                if (escape) {
                    escape = false
                } else if (c == '\\') {
                    escape = true
                } else if (c == '"') {
                    strEnd = p
                    break
                }
                p++
            }
            if (strEnd == -1) break
            // Lọc nhanh các chunk không chứa "seasons" để tránh giải mã JSON không cần thiết ở fast path
            if ((!onlyTagOne || tag == "1") &&
                (!onlyContainingSeasons || scriptData.indexOf("seasons", strStart) in strStart..strEnd)
            ) {
                result.add(scriptData.substring(strStart, strEnd + 1))
            }
            pos = strEnd + 1
        }
        return result
    }

    private fun hasSeasonsWithEpisodes(obj: JSONObject): Boolean {
        val seasons = obj.optJSONArray("seasons") ?: return false
        for (i in 0 until seasons.length()) {
            val s = seasons.optJSONObject(i) ?: continue
            val eps = s.optJSONArray("episodes") ?: s.optJSONArray("server_data")
            if (eps != null && eps.length() > 0) return true
        }
        return false
    }

    private fun findEnclosingObjectStart(text: String, scanFrom: Int, keyIdx: Int): Int? {
        val stack = ArrayDeque<Int>()
        var inStr = false
        var escape = false
        for (i in scanFrom until keyIdx) {
            val c = text[i]
            if (escape) {
                escape = false
                continue
            }
            if (c == '\\' && inStr) {
                escape = true
                continue
            }
            if (c == '"') {
                inStr = !inStr
                continue
            }
            if (!inStr) {
                if (c == '{') stack.addLast(i)
                else if (c == '}' && stack.isNotEmpty()) stack.removeLast()
            }
        }
        return stack.lastOrNull()
    }

    private fun findMatchingBraceEnd(text: String, startIdx: Int): Int {
        var depth = 0
        var inStr = false
        var escape = false
        val textLen = text.length
        for (i in startIdx until textLen) {
            val c = text[i]
            if (escape) {
                escape = false
                continue
            }
            if (c == '\\' && inStr) {
                escape = true
                continue
            }
            if (c == '"') {
                inStr = !inStr
                continue
            }
            if (!inStr) {
                if (c == '{') depth++
                else if (c == '}') {
                    depth--
                    if (depth == 0) return i
                }
            }
        }
        return -1
    }

    private fun parseMovieCandidateAt(text: String, scanFrom: Int, keyIdx: Int): JSONObject? {
        val startIdx = findEnclosingObjectStart(text, scanFrom, keyIdx) ?: return null
        val endIdx = findMatchingBraceEnd(text, startIdx)
        if (endIdx <= startIdx) return null
        val parsed = try {
            JSONObject(text.substring(startIdx, endIdx + 1))
        } catch (_: Exception) {
            null
        }
        return if (parsed != null && parsed.optJSONArray("seasons") != null) parsed else null
    }

    private fun extractMovieJsonFromUnescaped(unescaped: String): JSONObject? {
        if (!unescaped.contains("\"seasons\"")) return null
        var searchFrom = 0
        var fallback: JSONObject? = null
        val keyToken = "\"seasons\""
        val textLen = unescaped.length
        while (searchFrom < textLen) {
            val keyIdx = unescaped.indexOf(keyToken, searchFrom)
            if (keyIdx == -1) break
            var cursor = keyIdx + keyToken.length
            searchFrom = cursor
            while (cursor < textLen && unescaped[cursor].isWhitespace()) cursor++
            if (cursor >= textLen || unescaped[cursor] != ':') continue
            cursor++
            while (cursor < textLen && unescaped[cursor].isWhitespace()) cursor++
            if (cursor >= textLen || unescaped[cursor] != '[') continue

            // Quét từ đầu dòng RSC hiện tại trước để vừa nhanh vừa tránh quote/ngoặc lẻ ở chunk trước
            val lineStart = if (keyIdx > 0) unescaped.lastIndexOf('\n', keyIdx - 1) + 1 else 0
            val parsed = parseMovieCandidateAt(unescaped, lineStart, keyIdx)
                ?: if (lineStart > 0) parseMovieCandidateAt(unescaped, 0, keyIdx) else null
            if (parsed != null) {
                if (hasSeasonsWithEpisodes(parsed)) return parsed
                if (fallback == null) fallback = parsed
            }
        }
        return fallback
    }

    private fun extractMovieJsonFromText(source: String): JSONObject? {
        if (!source.contains("seasons")) return null
        var fallback: JSONObject? = null
        // Fast path: giải mã riêng các chunk chứa "seasons"
        for (rawLiteral in findNextPushStringLiterals(source, onlyContainingSeasons = true)) {
            val unescaped = try {
                JSONArray("[$rawLiteral]").getString(0)
            } catch (_: Exception) {
                continue
            }
            val parsed = extractMovieJsonFromUnescaped(unescaped) ?: continue
            if (hasSeasonsWithEpisodes(parsed)) return parsed
            if (fallback == null) fallback = parsed
        }
        // Fallback cho streaming RSC payload bị cắt ngang nhiều chunk self.__next_f.push(...); ưu tiên tag 1 trước
        val maxCombinedChars = 8 * 1024 * 1024
        for (onlyTagOne in booleanArrayOf(true, false)) {
            val allLiterals = findNextPushStringLiterals(
                source,
                onlyContainingSeasons = false,
                onlyTagOne = onlyTagOne
            )
            if (allLiterals.size <= 1) continue
            val sb = StringBuilder()
            for (rawLiteral in allLiterals) {
                val unescaped = try {
                    JSONArray("[$rawLiteral]").getString(0)
                } catch (_: Exception) {
                    continue
                }
                if (sb.length + unescaped.length > maxCombinedChars) break
                sb.append(unescaped)
            }
            if (sb.isNotEmpty()) {
                val parsed = extractMovieJsonFromUnescaped(sb.toString())
                if (parsed != null) {
                    if (hasSeasonsWithEpisodes(parsed)) return parsed
                    if (fallback == null) fallback = parsed
                }
            }
        }
        return fallback
    }

    /**
     * Trích xuất JSON object của phim (chứa mảng `seasons`) từ script `self.__next_f.push([1,"..."])` của Next.js
     * hoặc fallback `__NEXT_DATA__` nếu site đổi định dạng SSR.
     */
    private fun extractMovieJsonFromHtml(doc: org.jsoup.nodes.Document): JSONObject? {
        var fallback: JSONObject? = null
        doc.selectFirst("script#__NEXT_DATA__")?.data()?.takeIf { it.contains("seasons") }?.let { raw ->
            extractMovieJsonFromUnescaped(raw)?.let { parsed ->
                if (hasSeasonsWithEpisodes(parsed)) return parsed
                fallback = parsed
            }
        }
        val combined = StringBuilder()
        val maxCombinedChars = 8 * 1024 * 1024
        for (script in doc.select("script")) {
            val data = script.data()
            if (data.isBlank()) continue
            extractMovieJsonFromText(data)?.let { parsed ->
                if (hasSeasonsWithEpisodes(parsed)) return parsed
                if (fallback == null) fallback = parsed
            }
            if (data.contains("push") && combined.length + data.length <= maxCombinedChars) {
                combined.append(data).append('\n')
            }
        }
        if (combined.isNotEmpty() && combined.contains("seasons")) {
            extractMovieJsonFromText(combined.toString())?.let { parsed ->
                if (hasSeasonsWithEpisodes(parsed)) return parsed
                if (fallback == null) fallback = parsed
            }
        }
        return fallback
    }

    private val dubKeywords = listOf(
        "thuyết minh", "thuyet minh", "thuyetminh", "thuyết-minh", "thuyet-minh",
        "lồng tiếng", "long tieng", "longtieng", "lồng-tiếng", "long-tieng",
        "dubbed", "voice"
    )

    private fun isDubServer(label: String): Boolean {
        val lower = label.lowercase()
        return dubKeywords.any { lower.contains(it) } ||
            dubTmRegex.containsMatchIn(lower)
    }

    private fun is4kServer(hint: String, m3u8: String): Boolean =
        is4kHint(hint, m3u8) || m3u8.contains("media4k", ignoreCase = true)

    private fun JSONArray.addUniqueSource(
        seen: HashSet<String>,
        name: String,
        m3u8: String,
        embed: String,
        sub: String
    ) {
        val key = m3u8.ifBlank { embed }
        if (key.isBlank() || !seen.add(key)) return
        put(
            JSONObject().apply {
                put("name", name)
                put("m3u8", m3u8)
                put("embed", embed)
                put("sub", sub)
            }
        )
    }

    private data class FourGroupPayloads(
        val hdSub: String?,
        val hdDub: String?,
        val k4Sub: String?,
        val k4Dub: String?
    )

    private fun firstStr(obj: JSONObject, vararg keys: String): String? {
        for (k in keys) {
            obj.str(k)?.let { return it }
        }
        return null
    }

    private fun parseActorList(movie: JSONObject?): List<String> {
        if (movie == null) return emptyList()
        val arr = movie.optJSONArray("actors") ?: movie.optJSONArray("actor")
        if (arr != null) {
            val out = ArrayList<String>(arr.length())
            for (i in 0 until arr.length()) {
                val obj = arr.optJSONObject(i)
                val actorName = obj?.let { firstStr(it, "name", "original_name") }
                    ?: arr.optString(i).takeIf { it.isNotBlank() && !it.equals("null", true) }
                if (!actorName.isNullOrBlank()) out.add(actorName.trim())
            }
            if (out.isNotEmpty()) return out.distinct()
        }
        return firstStr(movie, "actor", "cast")
            ?.split(",")
            ?.mapNotNull { it.trim().takeIf { a -> a.isNotEmpty() } }
            ?.distinct()
            ?: emptyList()
    }

    private fun splitEpisodeFourGroups(ep: JSONObject): FourGroupPayloads {
        val hdSubArr = JSONArray()
        val hdDubArr = JSONArray()
        val k4SubArr = JSONArray()
        val k4DubArr = JSONArray()
        val seenHdSub = HashSet<String>()
        val seenHdDub = HashSet<String>()
        val seenK4Sub = HashSet<String>()
        val seenK4Dub = HashSet<String>()
        val seenEmbedsAll = HashSet<String>()

        fun normProto(raw: String?): String {
            val t = raw?.trim().orEmpty().replace("&amp;", "&")
            return if (t.startsWith("//")) "https:$t" else t
        }

        val epSubBase = normProto(firstStr(ep, "subtitle_url", "sub_url", "subtitle"))
        val versions = ep.optJSONArray("versions") ?: ep.optJSONArray("servers")
        val topM3u8 = normProto(firstStr(ep, "link_m3u8", "m3u8", "hls_url", "link_hls"))
        val topEmbed = normProto(firstStr(ep, "link_embed", "embed_url", "embed"))
        fun isNonSecurePlayable(m: String, e: String): Boolean {
            val hasM3u8 = m.isNotBlank() && !isSecure4kUrl(m)
            val hasEmbed = e.isNotBlank() && !isSecure4kUrl(e)
            return hasM3u8 || hasEmbed
        }

        val hasPlayableNon4k = isNonSecurePlayable(topM3u8, topEmbed) ||
            (versions != null && (0 until versions.length()).any { idx ->
                val v = versions.optJSONObject(idx) ?: return@any false
                isNonSecurePlayable(
                    normProto(firstStr(v, "link_m3u8", "m3u8", "hls_url", "link_hls")),
                    normProto(firstStr(v, "link_embed", "embed_url", "embed"))
                )
            })

        var fallbackSub = epSubBase
        if (versions != null && fallbackSub.isBlank()) {
            for (i in 0 until versions.length()) {
                val v = versions.optJSONObject(i) ?: continue
                val s = normProto(firstStr(v, "subtitle_url", "sub_url", "subtitle"))
                if (s.isNotBlank()) {
                    fallbackSub = s
                    break
                }
            }
        }

        if (versions != null) {
            for (i in 0 until versions.length()) {
                val v = versions.optJSONObject(i) ?: continue
                val vName = firstStr(v, "name", "display_name", "server_name", "label")
                    ?: "Server ${i + 1}"
                val hint = listOfNotNull(
                    v.str("name"),
                    v.str("display_name"),
                    v.str("server_name"),
                    v.str("server_key"),
                    v.str("label")
                ).joinToString(" ")
                val rawM3u8 = normProto(firstStr(v, "link_m3u8", "m3u8", "hls_url", "link_hls"))
                val embed = normProto(firstStr(v, "link_embed", "embed_url", "embed"))
                val hasCleanEmbed = embed.isNotBlank() && !isSecure4kUrl(embed)
                val m3u8 = if (hasPlayableNon4k && isSecure4kUrl(rawM3u8) && hasCleanEmbed) "" else rawM3u8
                val vIsSecure4k = isSecure4kUrl(m3u8) || (m3u8.isBlank() && isSecure4kUrl(embed))
                if (hasPlayableNon4k && vIsSecure4k && !hasCleanEmbed) {
                    continue
                }
                val sub = normProto(firstStr(v, "subtitle_url", "sub_url", "subtitle")).ifBlank { fallbackSub }
                if (embed.isNotBlank()) seenEmbedsAll.add(embed)

                val isDub = isDubServer(hint)
                val is4k = is4kServer(hint, m3u8.ifBlank { embed })
                when {
                    is4k && isDub -> k4DubArr.addUniqueSource(seenK4Dub, vName, m3u8, embed, "")
                    is4k && !isDub -> k4SubArr.addUniqueSource(seenK4Sub, vName, m3u8, embed, sub)
                    !is4k && isDub -> hdDubArr.addUniqueSource(seenHdDub, vName, m3u8, embed, "")
                    else -> hdSubArr.addUniqueSource(seenHdSub, vName, m3u8, embed, sub)
                }
            }
        }

        val topHasCleanEmbed = topEmbed.isNotBlank() && !isSecure4kUrl(topEmbed)
        val effTopM3u8 = if (hasPlayableNon4k && isSecure4kUrl(topM3u8) && topHasCleanEmbed) "" else topM3u8
        val topKey = effTopM3u8.ifBlank { topEmbed }
        val topIsSecure4k = isSecure4kUrl(effTopM3u8) || (effTopM3u8.isBlank() && isSecure4kUrl(topEmbed))
        if (topKey.isNotBlank() &&
            !(hasPlayableNon4k && topIsSecure4k && !topHasCleanEmbed) &&
            !seenHdSub.contains(topKey) &&
            !seenHdDub.contains(topKey) &&
            !seenK4Sub.contains(topKey) &&
            !seenK4Dub.contains(topKey) &&
            !seenEmbedsAll.contains(topKey)
        ) {
            if (is4kServer("", effTopM3u8.ifBlank { topEmbed })) {
                k4SubArr.addUniqueSource(seenK4Sub, "Server 4K", effTopM3u8, topEmbed, fallbackSub)
            } else {
                hdSubArr.addUniqueSource(seenHdSub, "Server Chính", effTopM3u8, topEmbed, fallbackSub)
            }
        }

        fun toJsonOrNull(arr: JSONArray): String? =
            if (arr.length() > 0) JSONObject().put("sources", arr).toString() else null

        return FourGroupPayloads(
            hdSub = toJsonOrNull(hdSubArr),
            hdDub = toJsonOrNull(hdDubArr),
            k4Sub = toJsonOrNull(k4SubArr),
            k4Dub = toJsonOrNull(k4DubArr)
        )
    }

    private val specialKindRank = mapOf(
        "ova" to 1,
        "ona" to 2,
        "oad" to 3,
        "sp" to 4,
        "ngoai_truyen" to 5,
        "extra" to 6,
        "bonus" to 7,
        "recap" to 8,
        "pv" to 9,
        "movie" to 10,
        "phim_ngan" to 11
    )

    private fun parseSpecialMeta(rawName: String): SpecialMeta? {
        val trimmed = rawName.trim()
        if (trimmed.isEmpty()) return null
        val cleaned = epLeadStripRegex.replace(trimmed, "").trim().ifEmpty { trimmed }
        val match = specialLabelRegex.find(cleaned) ?: return null
        val rawTag = match.groupValues[1].lowercase().replace(multiSpaceRegex, " ")
        val (kind, displayPrefix) = when {
            rawTag == "ova" -> "ova" to "OVA"
            rawTag == "ona" -> "ona" to "ONA"
            rawTag == "oad" -> "oad" to "OAD"
            rawTag == "special" -> "sp" to "Special"
            rawTag == "sp" -> "sp" to "SP"
            rawTag == "ngoại truyện" || rawTag == "ngoai truyen" -> "ngoai_truyen" to "Ngoại truyện"
            rawTag == "extra" -> "extra" to "Extra"
            rawTag == "bonus" -> "bonus" to "Bonus"
            rawTag == "recap" -> "recap" to "Recap"
            rawTag == "pv" -> "pv" to "PV"
            rawTag == "movie" -> "movie" to "Movie"
            rawTag == "phim ngắn" || rawTag == "phim ngan" -> "phim_ngan" to "Phim ngắn"
            else -> rawTag to match.groupValues[1].replaceFirstChar { it.uppercase() }
        }
        val after = cleaned.substring(match.range.last + 1)
        val before = cleaned.substring(0, match.range.first)
        val numToken = specialAfterNumRegex.find(after)?.groupValues?.getOrNull(1)
            ?: specialBeforeNumRegex.find(before)?.groupValues?.getOrNull(1)
            ?: specialAnyNumRegex.find(cleaned)?.groupValues?.getOrNull(1)
        val num = numToken?.substringBefore('.')?.toIntOrNull()
        val subFraction = if (numToken != null && numToken.contains('.')) {
            numToken.substringAfter('.').toIntOrNull() ?: 0
        } else {
            0
        }
        val rank = specialKindRank[kind] ?: 99
        val mergeKey = if (num != null) {
            if (subFraction > 0) "$kind:$num.$subFraction" else "$kind:$num"
        } else {
            "$kind:${cleaned.lowercase().replace(multiSpaceRegex, " ")}"
        }
        val displayLabel = if (num != null) {
            if (subFraction > 0) "$displayPrefix $num.$subFraction" else "$displayPrefix $num"
        } else {
            cleaned.replace(multiSpaceRegex, " ")
        }
        return SpecialMeta(
            kind = kind,
            kindRank = rank,
            num = num,
            subFraction = subFraction,
            mergeKey = mergeKey,
            displayLabel = displayLabel
        )
    }

    private fun mergeEpisodePayloads(baseData: String, extraData: String): String {
        if (baseData == extraData) return baseData
        return try {
            val baseArr = JSONObject(baseData).optJSONArray("sources") ?: return baseData
            val extraArr = JSONObject(extraData).optJSONArray("sources") ?: return baseData
            val seen = HashSet<String>(baseArr.length() + extraArr.length())
            for (i in 0 until baseArr.length()) {
                val obj = baseArr.optJSONObject(i) ?: continue
                val key = obj.str("m3u8").orEmpty().ifBlank { obj.str("embed").orEmpty() }
                if (key.isNotBlank()) seen.add(key)
            }
            var changed = false
            for (i in 0 until extraArr.length()) {
                val obj = extraArr.optJSONObject(i) ?: continue
                val key = obj.str("m3u8").orEmpty().ifBlank { obj.str("embed").orEmpty() }
                if (key.isNotBlank() && seen.add(key)) {
                    baseArr.put(obj)
                    changed = true
                }
            }
            if (changed) JSONObject().put("sources", baseArr).toString() else baseData
        } catch (_: Exception) {
            baseData
        }
    }

    private data class ParsedEpMeta(
        val label: String,
        val isSpecial: Boolean,
        val baseNum: Int?,
        val subFraction: Int,
        val sourceOrder: Int,
        val specialKindRank: Int = 0,
        val mergeKey: String? = null
    )

    private fun parseEpMeta(ep: JSONObject, fallbackIdx: Int): ParsedEpMeta {
        val epRawName = firstStr(ep, "name", "title", "slug").orEmpty().trim()
        val special = parseSpecialMeta(epRawName)
        if (special != null) {
            return ParsedEpMeta(
                label = special.displayLabel.ifEmpty { "Special" },
                isSpecial = true,
                baseNum = special.num,
                subFraction = special.subFraction,
                sourceOrder = fallbackIdx,
                specialKindRank = special.kindRank,
                mergeKey = special.mergeKey
            )
        }
        val explicitNum = ep.optInt("episode_number", 0).takeIf { it > 0 }
        val numToken = if (explicitNum != null) {
            explicitNum.toString()
        } else {
            epPrefixNumRegex.find(epRawName)?.groupValues?.getOrNull(1)
                ?: epDecimalNumRegex.find(epRawName)?.groupValues?.getOrNull(1)
                ?: epNumRegex.find(epRawName)?.groupValues?.getOrNull(1)
        }
        val baseNum = numToken?.substringBefore('.')?.toIntOrNull()
        val subFraction = if (numToken != null && numToken.contains('.')) {
            numToken.substringAfter('.').toIntOrNull() ?: 0
        } else {
            0
        }
        val epLabel = when {
            epRawName.equals("Full", ignoreCase = true) -> "Full"
            epRawName.isNotEmpty() && epRawName.all { it.isDigit() } -> "Tập $epRawName"
            epRawName.isNotEmpty() -> epRawName
            baseNum != null && subFraction > 0 -> "Tập $baseNum.$subFraction"
            baseNum != null -> "Tập $baseNum"
            else -> "Tập ${fallbackIdx + 1}"
        }
        return ParsedEpMeta(
            label = epLabel,
            isSpecial = false,
            baseNum = baseNum,
            subFraction = subFraction,
            sourceOrder = fallbackIdx
        )
    }

    private fun finalizeSortedEpisodes(items: List<Pair<ParsedEpMeta, Episode>>): Pair<List<Episode>, Int> {
        if (items.isEmpty()) return emptyList<Episode>() to 0
        // Merge duplicate normalized special entries (e.g. "20OVA" + "OVA 20") without losing sources
        val merged = ArrayList<Pair<ParsedEpMeta, Episode>>(items.size)
        val specialIdxByKey = HashMap<String, Int>()
        for (pair in items) {
            val (meta, ep) = pair
            val key = if (meta.isSpecial) meta.mergeKey else null
            if (key != null) {
                val existingIdx = specialIdxByKey[key]
                if (existingIdx != null) {
                    val (existingMeta, existingEp) = merged[existingIdx]
                    existingEp.data = mergeEpisodePayloads(existingEp.data, ep.data)
                    if (existingEp.name.isNullOrBlank() && !meta.label.isBlank()) {
                        existingEp.name = meta.label
                    }
                    merged[existingIdx] = existingMeta to existingEp
                    continue
                }
                specialIdxByKey[key] = merged.size
            }
            merged.add(pair)
        }
        val sorted = merged.sortedWith(
            compareBy<Pair<ParsedEpMeta, Episode>>(
                { it.first.isSpecial },
                { if (it.first.isSpecial) it.first.specialKindRank else 0 },
                { it.first.baseNum ?: Int.MAX_VALUE },
                { it.first.subFraction },
                { it.first.sourceOrder },
                { it.first.label }
            )
        )
        val maxRegular = sorted.filter { !it.first.isSpecial && it.first.baseNum != null }
            .maxOfOrNull { it.first.baseNum ?: 0 } ?: 0
        var nextSynthetic = maxRegular + 1
        val episodes = sorted.map { (meta, ep) ->
            val assigned = if (!meta.isSpecial && meta.baseNum != null && meta.subFraction == 0) {
                meta.baseNum
            } else {
                nextSynthetic++
            }
            ep.episode = assigned
            ep
        }
        return episodes to maxRegular
    }

    override suspend fun load(url: String): LoadResponse? {
        var targetUrl = normalizeDomainUrl(url)
        val resp = try {
            http.get(targetUrl, headers = headers, timeout = 8L)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            ensureDomain(force = true)
            targetUrl = normalizeDomainUrl(url)
            http.get(targetUrl, headers = headers, timeout = 8L)
        }
        updateMainUrlFromRedirect(resp.url)
        targetUrl = normalizeDomainUrl(url)
        val html = resp.text
        val doc by lazy { org.jsoup.Jsoup.parse(html) }
        val textMovie = extractMovieJsonFromText(html)
        val movie = if (textMovie != null && hasSeasonsWithEpisodes(textMovie)) {
            textMovie
        } else {
            extractMovieJsonFromHtml(doc)?.takeIf { hasSeasonsWithEpisodes(it) } ?: textMovie
        }
        val title = movie?.let { firstStr(it, "name", "title") }
            ?: doc.selectFirst("h1, h2.heading-md")?.text()?.trim()?.ifBlank { null }
            ?: doc.selectFirst("meta[property=og:title]")?.attr("content")?.trim()?.ifBlank { null }
            ?: return null

        val poster = fixImageUrl(
            movie?.let { firstStr(it, "thumb_url", "poster_url", "poster", "thumb", "image") }
                ?: doc.selectFirst("meta[property=og:image]")?.attr("content")
        )
        val background = fixImageUrl(
            movie?.let { firstStr(it, "poster_url", "tmdb_backdrop_url", "backdrop_url", "backdrop") }
        ) ?: poster

        val rawPlot = movie?.let { firstStr(it, "content", "description", "overview", "synopsis") }
            ?: doc.selectFirst("meta[name=description]")?.attr("content")?.trim()
        val plot = rawPlot?.let {
            if (it.contains('<') || it.contains('&')) org.jsoup.Jsoup.parse(it).text().trim() else it.trim()
        }?.takeIf { it.isNotEmpty() }

        val year = (movie?.optInt("year", 0)?.takeIf { it > 1900 }
            ?: movie?.str("year")?.take(4)?.toIntOrNull()?.takeIf { it > 1900 })
        val imdbId = movie?.str("imdb_id")?.takeIf { it.startsWith("tt") }
        val tmdbId = movie?.optInt("tmdb_id", 0) ?: 0
        val rawActors = parseActorList(movie)

        val allEpisodes = ArrayList<Episode>()
        val seasonNames = ArrayList<SeasonData>()
        val seasonsArr = movie?.optJSONArray("seasons")
        val seasonEntries = ArrayList<Pair<Int, JSONObject>>()
        if (seasonsArr != null) {
            for (sIdx in 0 until seasonsArr.length()) {
                val seasonObj = seasonsArr.optJSONObject(sIdx) ?: continue
                val seasonNum = seasonObj.optInt("season_number", -1).takeIf { it >= 0 }
                    ?: seasonObj.optInt("season", -1).takeIf { it >= 0 }
                    ?: seasonObj.optInt("number", -1).takeIf { it >= 0 }
                    ?: (sIdx + 1)
                seasonEntries.add(seasonNum to seasonObj)
            }
            seasonEntries.sortWith(compareBy({ it.first <= 0 }, { it.first }))
        }
        val multiSeason = seasonEntries.size > 1
        var nextSeasonIndex = 1
        var actualMaxEp = 0

        for ((seasonNum, seasonObj) in seasonEntries) {
            val epsArr = seasonObj.optJSONArray("episodes") ?: seasonObj.optJSONArray("server_data") ?: continue

            val hdSubEps = ArrayList<Pair<ParsedEpMeta, Episode>>()
            val hdDubEps = ArrayList<Pair<ParsedEpMeta, Episode>>()
            val k4SubEps = ArrayList<Pair<ParsedEpMeta, Episode>>()
            val k4DubEps = ArrayList<Pair<ParsedEpMeta, Episode>>()

            for (eIdx in 0 until epsArr.length()) {
                val ep = epsArr.optJSONObject(eIdx) ?: continue
                val meta = parseEpMeta(ep, eIdx)
                val groups = splitEpisodeFourGroups(ep)
                groups.hdSub?.let { payload ->
                    hdSubEps.add(meta to newEpisode(payload) { this.name = meta.label })
                }
                groups.hdDub?.let { payload ->
                    hdDubEps.add(meta to newEpisode(payload) { this.name = meta.label })
                }
                groups.k4Sub?.let { payload ->
                    k4SubEps.add(meta to newEpisode(payload) { this.name = meta.label })
                }
                groups.k4Dub?.let { payload ->
                    k4DubEps.add(meta to newEpisode(payload) { this.name = meta.label })
                }
            }

            val prefix = if (multiSeason) {
                if (seasonNum == 0) "Special • " else "Phần $seasonNum • "
            } else {
                ""
            }
            val groupList = listOf(
                "${prefix}4K Phụ Đề" to k4SubEps,
                "${prefix}4K Thuyết Minh" to k4DubEps,
                "${prefix}HD Phụ Đề" to hdSubEps,
                "${prefix}HD Thuyết Minh" to hdDubEps
            )
            for ((groupLabel, rawEps) in groupList) {
                if (rawEps.isEmpty()) continue
                val (eps, groupMaxRegular) = finalizeSortedEpisodes(rawEps)
                if (groupMaxRegular > actualMaxEp) actualMaxEp = groupMaxRegular
                val assignedSeason = nextSeasonIndex++
                eps.forEach { it.season = assignedSeason }
                allEpisodes.addAll(eps)
                seasonNames.add(SeasonData(assignedSeason, groupLabel))
            }
        }

        val rawType = (movie?.str("type") ?: "").lowercase()
        val isExplicitMovie = rawType == "single" || rawType == "1" || rawType == "movie"
        val isMovieForTmdb = isExplicitMovie ||
            (allEpisodes.isNotEmpty() && allEpisodes.all { it.name.equals("Full", ignoreCase = true) })
        val isSingle = isMovieForTmdb && !multiSeason && seasonNames.size <= 1
        val isAnimeType = rawType == "hoathinh" || rawType == "anime"
        val (actorList, animeIds) = coroutineScope {
            val castJob = async { TmdbCreditsHelper.fetchCast(http, tmdbId, isMovieForTmdb, rawActors) }
            val idJob = async {
                if (isAnimeType && tmdbId > 0) AnimeMappingHelper.fetchByTmdb(http, tmdbId) else null
            }
            castJob.await() to idJob.await()
        }

        if (isSingle && allEpisodes.size == 1) {
            return newMovieLoadResponse(title, targetUrl, TvType.Movie, allEpisodes[0].data) {
                this.posterUrl = poster
                this.backgroundPosterUrl = background
                this.plot = plot
                this.year = year
                if (actorList.isNotEmpty()) {
                    this.actors = actorList
                }
                applySkipSyncIds(tmdbId, imdbId, animeIds)
            }
        }

        if (actualMaxEp == 0 && allEpisodes.isNotEmpty()) {
            actualMaxEp = allEpisodes.maxOfOrNull { it.episode ?: 0 } ?: 0
        }
        val rawStatus = movie?.str("status")
        val rawCurrEp = movie?.str("episode_current")
        val rawTotalEp = EpisodeProgressHelper.parsePositiveInt(movie?.opt("episode_total"))
            ?: EpisodeProgressHelper.parsePositiveInt(movie?.opt("total_episodes"))
        val progress = EpisodeProgressHelper.resolve(
            rawStatus = rawStatus,
            rawCurrentText = rawCurrEp,
            rawTotal = rawTotalEp,
            actualMaxEp = actualMaxEp,
            isSingleMovie = isMovieForTmdb
        )

        val tvType = if (isAnimeType) TvType.Anime else TvType.TvSeries
        return newTvSeriesLoadResponse(title, targetUrl, tvType, allEpisodes) {
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = EpisodeProgressHelper.prependProgressToPlot(plot, progress.progressText)
            this.year = year
            this.showStatus = progress.showStatus
            progress.shortTag?.let { this.tags = listOf(it) }
            if (actorList.isNotEmpty()) {
                this.actors = actorList
            }
            applySkipSyncIds(tmdbId, imdbId, animeIds)
            if (seasonNames.isNotEmpty()) {
                addSeasonNames(seasonNames)
            }
        }
    }

    private fun qualityFor(label: String, url: String): Int {
        val qHint = resolutionFromHint(label, url)
        return when {
            qHint >= 2160 || is4kServer(label, url) -> Qualities.P2160.value
            qHint == 1440 -> 1440
            qHint == 1080 -> Qualities.P1080.value
            qHint == 720 -> Qualities.P720.value
            qHint == 480 -> Qualities.P480.value
            qHint == 360 -> Qualities.P360.value
            else -> Qualities.Unknown.value
        }
    }

    private fun resolutionSortRank(label: String, url: String): Int {
        val q = resolutionFromHint(label, url)
        if (is4kServer(label, url)) return maxOf(2160, q)
        return when (q) {
            0 -> 900
            else -> q
        }
    }

    private fun resolveStreamVsmovPath(url: String): String {
        if (!streamVsmovVideoRegex.containsMatchIn(url)) return url
        val qIdx = url.indexOfAny(charArrayOf('?', '#'))
        val base = (if (qIdx >= 0) url.substring(0, qIdx) else url).trimEnd('/')
        val tail = if (qIdx >= 0) url.substring(qIdx) else ""
        return if (base.endsWith(".m3u8", ignoreCase = true) ||
            base.endsWith(".mpd", ignoreCase = true) ||
            isDirectVideoPath(base)
        ) {
            url
        } else {
            "$base/master.m3u8$tail"
        }
    }

    private suspend fun emitDirectLink(
        label: String,
        streamUrl: String,
        refererUrl: String,
        reqHeaders: Map<String, String>,
        isCasting: Boolean,
        isSecure4k: Boolean,
        isDeadStream: Boolean,
        allowPrewarm: Boolean,
        prefetchedPlaylist: String? = null,
        linkTypeOverride: ExtractorLinkType? = null,
        emittedStreamUrls: HashSet<String>,
        prewarmed: AtomicBoolean,
        callbackLock: Any,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val added = synchronized(callbackLock) { emittedStreamUrls.add(streamUrl) }
        if (!added) return false
        val linkType = linkTypeOverride ?: inferLinkType(streamUrl)
        val useProxy = !isCasting && !isSecure4k && linkType == ExtractorLinkType.M3U8
        val shouldPrewarm = allowPrewarm && useProxy && !isDeadStream && !isSecure4k &&
            prewarmed.compareAndSet(false, true)
        val playUrl = if (useProxy) {
            HlsStreamProxy.wrapM3u8(
                upstreamUrl = streamUrl,
                headers = reqHeaders,
                baseClient = optimizedClient,
                prewarm = shouldPrewarm,
                prefetchedPlaylist = prefetchedPlaylist
            )
        } else {
            streamUrl
        }
        val link = newExtractorLink(
            source = name,
            name = "$name • $label",
            url = playUrl,
            type = linkType
        ) {
            this.referer = if (playUrl == streamUrl) refererUrl else ""
            this.quality = qualityFor(label, streamUrl)
            this.headers = if (playUrl == streamUrl) reqHeaders else emptyMap()
        }
        synchronized(callbackLock) {
            callback(link)
        }
        return true
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val sources = try {
            JSONObject(data).optJSONArray("sources")
        } catch (_: Exception) {
            null
        } ?: return false

        val cleanMainUrl = mainUrl.trimEnd('/')
        var found = false
        val prewarmed = AtomicBoolean(false)
        val anyExtractorLink = AtomicBoolean(false)
        val callbackLock = Any()
        val emittedSubs = HashSet<String>()
        val emittedStreamUrls = HashSet<String>()
        val safeSubtitleCallback: (SubtitleFile) -> Unit = { sub ->
            synchronized(callbackLock) { subtitleCallback(sub) }
        }
        val safeCallback: (ExtractorLink) -> Unit = { link ->
            synchronized(callbackLock) {
                if (emittedStreamUrls.add(link.url)) {
                    anyExtractorLink.set(true)
                    callback(link)
                }
            }
        }

        data class PreparedSource(
            val label: String,
            val m3u8: String,
            val embed: String,
            val sub: String,
            val host: String?,
            val isVsmov: Boolean,
            val isSecure4k: Boolean,
            val is4k: Boolean,
            val resScore: Int
        )

        data class DeferredLink(
            val label: String,
            val streamUrl: String,
            val refererUrl: String,
            val reqHeaders: Map<String, String>,
            val isSecure4k: Boolean,
            val isDeadStream: Boolean,
            val linkType: ExtractorLinkType? = null
        )

        data class EmbedCandidate(
            val label: String,
            val embedUrl: String
        )

        data class EmbedOutcome(
            val label: String = "",
            val embedUrl: String = "",
            val refererUrl: String = "",
            val streamUrl: String? = null,
            val reqHeaders: Map<String, String> = emptyMap(),
            val prefetchedPlaylist: String? = null,
            val linkType: ExtractorLinkType? = null,
            val alive: Boolean = false,
            val extractorEmitted: Boolean = false
        )

        val prepared = ArrayList<PreparedSource>(sources.length())
        for (i in 0 until sources.length()) {
            val src = sources.optJSONObject(i) ?: continue
            val label = src.str("name") ?: "Server ${i + 1}"
            val rawM3u8 = normalizeMediaUrl(src.str("m3u8"))
            val rawEmbed = normalizeMediaUrl(src.str("embed"))
            val sub = normalizeMediaUrl(src.str("sub"))
            val m3u8IsDirect = rawM3u8.isNotBlank() && isDirectStreamCandidate(rawM3u8)
            val embed = if (rawEmbed.isNotBlank()) rawEmbed else if (rawM3u8.isNotBlank() && !m3u8IsDirect) rawM3u8 else ""
            val m3u8 = if (m3u8IsDirect) {
                resolveStreamVsmovPath(rawM3u8)
            } else {
                val fromQuery = queryUrlRegex.find(embed)?.groupValues?.getOrNull(1)
                    ?.let { raw -> runCatching { java.net.URLDecoder.decode(raw.replace("+", "%2B"), "UTF-8") }.getOrNull() }
                    ?.let { normalizeMediaUrl(it) }
                    ?.takeIf { it.isNotBlank() }
                val embedPath = embed.substringBefore('?').substringBefore('#').lowercase()
                when {
                    fromQuery != null && isExplicitDirectMediaUrl(fromQuery) -> resolveStreamVsmovPath(fromQuery)
                    embed.isNotBlank() && (embedPath.endsWith(".m3u8") || embedPath.endsWith(".mpd") || isDirectVideoPath(embedPath)) -> embed
                    streamVsmovVideoRegex.containsMatchIn(embed) -> resolveStreamVsmovPath(embed)
                    else -> ""
                }
            }
            val primaryUrl = m3u8.ifBlank { embed }
            val primaryHost = primaryUrl.toHttpUrlOrNull()?.host?.lowercase()
            val isVsmov = primaryHost?.contains("streamvsmov") == true
            val host = if (isVsmov && m3u8.isNotBlank()) primaryHost else null
            val isSecure4k = isSecure4kUrl(primaryUrl)
            val is4k = is4kServer(label, primaryUrl)
            val resScore = resolutionFromHint(label, primaryUrl)
            prepared.add(
                PreparedSource(
                    label = label,
                    m3u8 = m3u8,
                    embed = embed,
                    sub = sub,
                    host = host,
                    isVsmov = isVsmov,
                    isSecure4k = isSecure4k,
                    is4k = is4k,
                    resScore = resScore
                )
            )
        }

        // Probe streamvsmov khi có server khác dự phòng hoặc có nhiều subdomain streamvsmov; chọn URL độ phân giải cao nhất mỗi host làm mẫu
        val hasAltSource = prepared.any { item ->
            val u = item.m3u8.ifBlank { item.embed }
            val hasPrimaryAlt = u.startsWith("http", ignoreCase = true) && !item.isVsmov && !item.isSecure4k
            val e = item.embed
            val hasEmbedAlt = e.startsWith("http", ignoreCase = true) &&
                !isSecure4kUrl(e) &&
                e.toHttpUrlOrNull()?.host?.lowercase()?.contains("streamvsmov") != true
            hasPrimaryAlt || hasEmbedAlt
        }
        val hostSamples = LinkedHashMap<String, String>()
        val hostSampleRanks = HashMap<String, Int>()
        val vsmovUrlsByHost = LinkedHashMap<String, MutableList<Pair<Int, String>>>()
        for (item in prepared) {
            val u = item.m3u8
            val host = item.host ?: continue
            if (u.isBlank() || !item.isVsmov) continue
            val rank = resolutionSortRank(item.label, u)
            if (!hostSamples.containsKey(host) || rank > (hostSampleRanks[host] ?: -1)) {
                hostSamples[host] = u
                hostSampleRanks[host] = rank
            }
            val list = vsmovUrlsByHost.getOrPut(host) { ArrayList() }
            if (list.none { it.second == u }) list.add(rank to u)
        }
        val deadVsmovHosts = HashSet<String>()
        val deadVsmovUrls = HashSet<String>()
        val probedPlaylists = HashMap<String, String>()
        val probedHeaders = HashMap<String, Map<String, String>>()
        val probedLinkTypes = HashMap<String, ExtractorLinkType>()
        if (hostSamples.isNotEmpty() && (hasAltSource || hostSamples.size > 1)) {
            val probeResults = hostSamples.entries.toList().mapBounded(4) { (host, url) ->
                Triple(host, url, probeStreamVsmov(url))
            }
            val retryUrls = ArrayList<Pair<String, String>>()
            for ((host, url, res) in probeResults) {
                if (res.alive) {
                    res.prefetchedPlaylist?.let { probedPlaylists[url] = it }
                    res.effectiveHeaders?.let { probedHeaders[url] = it }
                    res.detectedLinkType?.let { probedLinkTypes[url] = it }
                } else if (res.hostDead) {
                    deadVsmovHosts.add(host)
                    deadVsmovUrls.add(url)
                } else {
                    // Path-specific failure (e.g. 404/410): probe up to 3 highest-ranked alternate URLs on the same host
                    deadVsmovUrls.add(url)
                    val alts = vsmovUrlsByHost[host].orEmpty()
                        .filter { it.second != url }
                        .sortedByDescending { it.first }
                        .take(3)
                    for ((_, alt) in alts) retryUrls.add(host to alt)
                }
            }
            if (retryUrls.isNotEmpty()) {
                val altResults = retryUrls.mapBounded(4) { (host, url) ->
                    Triple(host, url, probeStreamVsmov(url))
                }
                for ((host, url, res) in altResults) {
                    if (res.alive) {
                        res.prefetchedPlaylist?.let { probedPlaylists[url] = it }
                        res.effectiveHeaders?.let { probedHeaders[url] = it }
                        res.detectedLinkType?.let { probedLinkTypes[url] = it }
                    } else {
                        deadVsmovUrls.add(url)
                        if (res.hostDead) deadVsmovHosts.add(host)
                    }
                }
            }
        }

        // Ưu tiên 4K khả dụng lên đầu, kế đến 2K/1440p / 1080p / streamvsmov còn sống / 720p; đẩy host treo & secure-play xuống cuối
        val sourceList = prepared.map { item ->
            val isDeadVsmov = item.isVsmov && (item.m3u8 in deadVsmovUrls || (item.host != null && item.host in deadVsmovHosts))
            val isPlayable4k = !item.isSecure4k && !isDeadVsmov && item.is4k
            val sortScore = when {
                isPlayable4k && item.isVsmov -> 260
                isPlayable4k -> 250
                item.isSecure4k -> 1
                isDeadVsmov && item.is4k -> 15
                isDeadVsmov -> 10
                item.resScore >= 1440 && item.isVsmov -> 235
                item.resScore >= 1440 -> 225
                item.resScore >= 1080 && item.isVsmov -> 210
                item.resScore >= 1080 -> 200
                item.resScore == 0 && item.isVsmov -> 190
                item.resScore == 0 -> 180
                item.resScore >= 720 && item.isVsmov -> 125
                item.resScore >= 720 -> 120
                item.resScore >= 480 -> 80
                else -> 40
            }
            sortScore to item
        }.sortedByDescending { it.first }.map { it.second }

        val embedOnly = ArrayList<EmbedCandidate>()
        val seenEmbeds = HashSet<String>()
        val deferredLinks = ArrayList<DeferredLink>()
        var hasHighResM3u8 = false

        for (item in sourceList) {
            val label = item.label
            val m3u8 = item.m3u8
            val embed = item.embed
            val sub = item.sub

            if (sub.isNotBlank() && emittedSubs.add(sub)) {
                safeSubtitleCallback(newSubtitleFile("Vietnamese", sub))
            }

            if (m3u8.isNotBlank()) {
                val isSecure4k = isSecure4kUrl(m3u8)
                val isDeadStream = m3u8 in deadVsmovUrls || (item.host != null && item.host in deadVsmovHosts)
                val defaultHeaders = if (isSecure4k) {
                    mapOf(
                        "User-Agent" to CHROME_UA,
                        "Referer" to "$cleanMainUrl/",
                        "Origin" to cleanMainUrl
                    )
                } else {
                    mapOf(
                        "User-Agent" to CHROME_UA,
                        "Referer" to "$cleanMainUrl/"
                    )
                }
                val reqHeaders = probedHeaders[m3u8] ?: defaultHeaders
                val effReferer = reqHeaders["Referer"].orEmpty()
                if (isSecure4k || isDeadStream) {
                    deferredLinks.add(
                        DeferredLink(
                            label = label,
                            streamUrl = m3u8,
                            refererUrl = effReferer,
                            reqHeaders = reqHeaders,
                            isSecure4k = isSecure4k,
                            isDeadStream = isDeadStream,
                            linkType = probedLinkTypes[m3u8]
                        )
                    )
                    if (embed.isNotBlank() && embed != m3u8 && !isSecure4kUrl(embed) && seenEmbeds.add(embed)) {
                        embedOnly.add(EmbedCandidate(label, embed))
                    }
                } else {
                    if (emitDirectLink(
                            label = label,
                            streamUrl = m3u8,
                            refererUrl = effReferer,
                            reqHeaders = reqHeaders,
                            isCasting = isCasting,
                            isSecure4k = false,
                            isDeadStream = false,
                            allowPrewarm = true,
                            prefetchedPlaylist = probedPlaylists[m3u8],
                            linkTypeOverride = probedLinkTypes[m3u8],
                            emittedStreamUrls = emittedStreamUrls,
                            prewarmed = prewarmed,
                            callbackLock = callbackLock,
                            callback = callback
                        )
                    ) {
                        found = true
                        if (is4kServer(label, m3u8) || resolutionFromHint(label, m3u8) >= 1080) {
                            hasHighResM3u8 = true
                        }
                    }
                }
            } else if (embed.isNotBlank() && !isSecure4kUrl(embed) && seenEmbeds.add(embed)) {
                embedOnly.add(EmbedCandidate(label, embed))
            }
        }

        if (!hasHighResM3u8 && embedOnly.isNotEmpty()) {
            val outcomes = embedOnly.mapBounded(5) { candidate ->
                val embedUrl = candidate.embedUrl
                val parsedEmbed = embedUrl.toHttpUrlOrNull()
                val embedHost = parsedEmbed?.host?.lowercase().orEmpty()
                val embedPath = parsedEmbed?.encodedPath?.lowercase().orEmpty()
                val isStreamcEmbed = (embedHost.contains("streamc") || embedPath.contains("/streamc")) &&
                    !embedPath.contains("/eyj") &&
                    !embedPath.endsWith(".m3u8") &&
                    !embedPath.endsWith(".mpd") &&
                    !isDirectVideoPath(embedPath)
                if (isStreamcEmbed) {
                    val embedOrigin = originOf(embedUrl)
                    val reqHeaders = buildMap {
                        put("User-Agent", CHROME_UA)
                        put("Referer", embedUrl)
                        if (!embedOrigin.isNullOrBlank()) put("Origin", embedOrigin)
                    }
                    var activeHeaders = reqHeaders
                    var activeReferer = embedUrl
                    var decUrl = withTimeoutOrNull(13_000L) {
                        try {
                            StreamcDecryptor.resolve(http, embedUrl, cleanMainUrl)
                        } catch (e: CancellationException) {
                            throw e
                        } catch (_: Exception) {
                            null
                        }
                    }?.let { normalizeMediaUrl(it) }?.takeIf { it.isNotBlank() }

                    var probeRes: ProbeResult? = null
                    if (decUrl != null && inferLinkType(decUrl) == ExtractorLinkType.M3U8) {
                        val (res, chosenHeaders, _) = probeM3u8WithHeaderFallback(
                            decUrl,
                            reqHeaders,
                            checkFirstSegment = true
                        )
                        probeRes = res
                        activeHeaders = chosenHeaders
                        activeReferer = chosenHeaders["Referer"].orEmpty()
                        val isAuthFail = probeRes.httpCode == 401 || probeRes.httpCode == 403
                        // Chỉ invalidate cache & retry khi lỗi cứng (401/403/404/410/non-M3U8), không hạ oan khi timeout
                        if (!probeRes.alive && (!probeRes.timedOut || isAuthFail)) {
                            StreamcDecryptor.invalidate(embedUrl)
                            val retried = withTimeoutOrNull(12_500L) {
                                try {
                                    StreamcDecryptor.resolve(http, embedUrl, cleanMainUrl)
                                } catch (e: CancellationException) {
                                    throw e
                                } catch (_: Exception) {
                                    null
                                }
                            }?.let { normalizeMediaUrl(it) }?.takeIf { it.isNotBlank() }
                            if (retried != null) {
                                val changed = retried != decUrl
                                decUrl = retried
                                if (changed && inferLinkType(retried) == ExtractorLinkType.M3U8) {
                                    val (retryProbe, retryHeaders, _) = probeM3u8WithHeaderFallback(
                                        retried,
                                        reqHeaders,
                                        checkFirstSegment = true
                                    )
                                    probeRes = retryProbe
                                    activeHeaders = retryHeaders
                                    activeReferer = retryHeaders["Referer"].orEmpty()
                                } else if (inferLinkType(retried) != ExtractorLinkType.M3U8) {
                                    probeRes = null
                                    activeHeaders = reqHeaders
                                    activeReferer = embedUrl
                                }
                            }
                        }
                    }

                    val hardAuthFail = probeRes != null && (probeRes.httpCode == 401 || probeRes.httpCode == 403)
                    if (decUrl != null && (probeRes == null || probeRes.alive || (probeRes.timedOut && !hardAuthFail))) {
                        return@mapBounded EmbedOutcome(
                            label = candidate.label.ifBlank { "StreamC" },
                            embedUrl = embedUrl,
                            refererUrl = activeReferer,
                            streamUrl = decUrl,
                            reqHeaders = activeHeaders,
                            prefetchedPlaylist = probeRes?.prefetchedPlaylist,
                            linkType = probeRes?.detectedLinkType,
                            alive = true
                        )
                    }
                    val emittedHere = AtomicBoolean(false)
                    val candidateCallback: (ExtractorLink) -> Unit = { link ->
                        emittedHere.set(true)
                        safeCallback(link)
                    }
                    val extOk = (withTimeoutOrNull(6_000L) {
                        try {
                            loadExtractor(embedUrl, "$cleanMainUrl/", safeSubtitleCallback, candidateCallback)
                        } catch (e: CancellationException) {
                            throw e
                        } catch (_: Exception) {
                            false
                        }
                    } ?: false) || emittedHere.get()
                    if (extOk) {
                        return@mapBounded EmbedOutcome(extractorEmitted = true)
                    }
                    if (decUrl != null) {
                        return@mapBounded EmbedOutcome(
                            label = candidate.label.ifBlank { "StreamC" },
                            embedUrl = embedUrl,
                            refererUrl = activeReferer,
                            streamUrl = decUrl,
                            reqHeaders = activeHeaders,
                            linkType = probeRes?.detectedLinkType,
                            alive = false
                        )
                    }
                    return@mapBounded EmbedOutcome()
                }
                val emittedHere = AtomicBoolean(false)
                val candidateCallback: (ExtractorLink) -> Unit = { link ->
                    emittedHere.set(true)
                    safeCallback(link)
                }
                val extOk = (withTimeoutOrNull(6_000L) {
                    try {
                        loadExtractor(embedUrl, "$cleanMainUrl/", safeSubtitleCallback, candidateCallback)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Exception) {
                        false
                    }
                } ?: false) || emittedHere.get()
                EmbedOutcome(extractorEmitted = extOk)
            }

            if (outcomes.any { it.extractorEmitted }) found = true

            val healthyEmbeds = outcomes
                .filter { it.alive && !it.streamUrl.isNullOrBlank() }
                .sortedByDescending { resolutionSortRank(it.label, it.streamUrl.orEmpty()) }
            for (o in healthyEmbeds) {
                val streamUrl = o.streamUrl ?: continue
                if (emitDirectLink(
                        label = o.label,
                        streamUrl = streamUrl,
                        refererUrl = o.refererUrl,
                        reqHeaders = o.reqHeaders,
                        isCasting = isCasting,
                        isSecure4k = false,
                        isDeadStream = false,
                        allowPrewarm = true,
                        prefetchedPlaylist = o.prefetchedPlaylist,
                        linkTypeOverride = o.linkType,
                        emittedStreamUrls = emittedStreamUrls,
                        prewarmed = prewarmed,
                        callbackLock = callbackLock,
                        callback = callback
                    )
                ) {
                    found = true
                }
            }

            for (o in outcomes.filter { !it.alive && !it.streamUrl.isNullOrBlank() }) {
                val streamUrl = o.streamUrl ?: continue
                val entry = DeferredLink(
                    label = o.label,
                    streamUrl = streamUrl,
                    refererUrl = o.refererUrl,
                    reqHeaders = o.reqHeaders,
                    isSecure4k = false,
                    isDeadStream = true,
                    linkType = o.linkType
                )
                val firstSecureIdx = deferredLinks.indexOfFirst { it.isSecure4k }
                if (firstSecureIdx >= 0) deferredLinks.add(firstSecureIdx, entry) else deferredLinks.add(entry)
            }
        }

        for (d in deferredLinks) {
            if (emitDirectLink(
                    label = d.label,
                    streamUrl = d.streamUrl,
                    refererUrl = d.refererUrl,
                    reqHeaders = d.reqHeaders,
                    isCasting = isCasting,
                    isSecure4k = d.isSecure4k,
                    isDeadStream = d.isDeadStream,
                    allowPrewarm = false,
                    linkTypeOverride = d.linkType,
                    emittedStreamUrls = emittedStreamUrls,
                    prewarmed = prewarmed,
                    callbackLock = callbackLock,
                    callback = callback
                )
            ) {
                found = true
            }
        }

        return found || anyExtractorLink.get()
    }
}
