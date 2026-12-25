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
import kotlinx.coroutines.coroutineScope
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
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.net.UnknownHostException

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
        val httpCode: Int = 0
    )

    private val streamVsmovHealth = ConcurrentHashMap<String, Pair<Long, Boolean>>()
    private val streamVsmovUrlHealth = ConcurrentHashMap<String, Pair<Long, Boolean>>()
    private val streamBandwidthRegex = Regex("""(?:^|[,:\s])(?:AVERAGE-)?BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)
    private val mapUriRegex = Regex("URI=\"([^\"]+)\"")

    private fun putHealthCache(
        map: ConcurrentHashMap<String, Pair<Long, Boolean>>,
        key: String,
        alive: Boolean,
        now: Long
    ) {
        if (map.size >= 32) {
            val it = map.entries.iterator()
            while (it.hasNext()) {
                if (it.next().value.first <= now) it.remove()
            }
            if (map.size >= 32) map.clear()
        }
        val ttlMs = if (alive) 5 * 60 * 1000L else 45 * 1000L
        map[key] = (now + ttlMs) to alive
    }

    private fun readPrefixUtf8(stream: InputStream, maxBytes: Int = 16 * 1024): Pair<String, Boolean> {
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
        val text = if (total > 0) String(out, 0, total, Charsets.UTF_8) else ""
        return text to hitEof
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

    private fun probeFirstSegment(segUrl: String, reqHeaders: Map<String, String>): ProbeResult {
        return try {
            val reqBuilder = Request.Builder()
                .url(segUrl)
                .header("Range", "bytes=0-511")
            for ((k, v) in reqHeaders) reqBuilder.header(k, v)
            probeClient.newCall(reqBuilder.build()).execute().use { resp ->
                when (resp.code) {
                    404, 410, 403 -> ProbeResult(alive = false, hostDead = false)
                    400, 405, 416 -> ProbeResult(alive = true)
                    in 500..599 -> ProbeResult(alive = false, hostDead = true)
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
                    else -> ProbeResult(alive = false, hostDead = false)
                }
            }
        } catch (_: UnknownHostException) {
            ProbeResult(alive = false, hostDead = true)
        } catch (_: ConnectException) {
            ProbeResult(alive = false, hostDead = true)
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
            code in 500..599 -> ProbeResult(alive = false, hostDead = true, httpCode = code)
            code == 403 || code == 405 || code == 429 -> ProbeResult(alive = false, hostDead = false, timedOut = true, httpCode = code)
            else -> ProbeResult(alive = false, hostDead = false, httpCode = code)
        }

        fun classifyException(e: Exception): ProbeResult {
            val isUnreachable = e is java.net.UnknownHostException || e is java.net.ConnectException
            return ProbeResult(alive = false, hostDead = isUnreachable, timedOut = !isUnreachable)
        }

        val originalHttpUrl = m3u8Url.toHttpUrlOrNull() ?: return@withContext ProbeResult(alive = false, hostDead = false)
        try {
            val reqBuilder = Request.Builder().url(m3u8Url)
            for ((k, v) in reqHeaders) reqBuilder.header(k, v)
            probeClient.newCall(reqBuilder.build()).execute().use { resp ->
                if (!resp.isSuccessful) {
                    return@use classifyHttpFailure(resp.code)
                }
                val finalUrl = resp.request.url
                val wasRedirected = (finalUrl != originalHttpUrl)
                val stream = resp.body?.byteStream() ?: return@use ProbeResult(alive = false, hostDead = false)
                val (rawText, hitEof) = readPrefixUtf8(stream)
                val trimmed = rawText.removePrefix("\uFEFF").trimStart()
                if (!trimmed.startsWith("#EXTM3U")) {
                    return@use ProbeResult(alive = false, hostDead = false)
                }
                val safePrefetch = if (!wasRedirected && hitEof) trimmed else null
                if (trimmed.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    val variants = extractVariantUrls(trimmed, finalUrl)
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
                                if (!vTrimmed.startsWith("#EXTM3U")) {
                                    return@use ProbeResult(alive = false, hostDead = false)
                                }
                                val vHasEntries = !vHitEof ||
                                    vTrimmed.contains("#EXTINF", ignoreCase = true) ||
                                    vTrimmed.contains("#EXT-X-MAP", ignoreCase = true) ||
                                    vTrimmed.contains("#EXT-X-TARGETDURATION", ignoreCase = true) ||
                                    vTrimmed.contains("#EXT-X-STREAM-INF", ignoreCase = true)
                                if (!vHasEntries) {
                                    return@use ProbeResult(alive = false, hostDead = false)
                                }
                                if (checkFirstSegment && !vTrimmed.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
                                    val firstSeg = extractFirstMediaUrl(vTrimmed, vFinalUrl)
                                    if (firstSeg != null) {
                                        val segRes = probeFirstSegment(firstSeg, reqHeaders)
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

                val hasEntries = !hitEof ||
                    trimmed.contains("#EXTINF", ignoreCase = true) ||
                    trimmed.contains("#EXT-X-MAP", ignoreCase = true) ||
                    trimmed.contains("#EXT-X-TARGETDURATION", ignoreCase = true)
                if (!hasEntries) {
                    return@use ProbeResult(alive = false, hostDead = false)
                }
                if (checkFirstSegment) {
                    val firstSeg = extractFirstMediaUrl(trimmed, finalUrl)
                    if (firstSeg != null) {
                        val segRes = probeFirstSegment(firstSeg, reqHeaders)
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

    private suspend fun probeStreamVsmov(m3u8Url: String): ProbeResult {
        val host = m3u8Url.toHttpUrlOrNull()?.host?.lowercase() ?: return ProbeResult(alive = true)
        val now = System.currentTimeMillis()
        streamVsmovUrlHealth[m3u8Url]?.let { (expiresAt, alive) ->
            if (now < expiresAt) return ProbeResult(alive = alive, hostDead = false)
        }
        streamVsmovHealth[host]?.let { (expiresAt, alive) ->
            if (now < expiresAt && !alive) return ProbeResult(alive = false, hostDead = true)
        }
        val result = probeM3u8(m3u8Url, headers, checkFirstSegment = true)
        if (!result.timedOut) {
            putHealthCache(streamVsmovUrlHealth, m3u8Url, result.alive, now)
        }
        if (result.alive) {
            putHealthCache(streamVsmovHealth, host, true, now)
        } else if (result.hostDead) {
            putHealthCache(streamVsmovHealth, host, false, now)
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
        return abs.replace(
            Regex("""^https?://(?:www\.)?xiaophim\.[^/?#]+""", RegexOption.IGNORE_CASE),
            cleanMain
        )
    }

    private fun normalizeMediaUrl(raw: String?): String {
        val trimmed = raw?.trim().orEmpty()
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

    private fun isSecure4kUrl(url: String): Boolean =
        url.contains("secure-play/media4k", ignoreCase = true)

    private fun isDirectVideoPath(cleanUrl: String): Boolean {
        val lower = cleanUrl.lowercase()
        return lower.endsWith(".mp4") ||
            lower.endsWith(".mkv") ||
            lower.endsWith(".webm") ||
            lower.endsWith(".mov")
    }

    private fun isDirectStreamCandidate(url: String?): Boolean {
        if (url.isNullOrBlank()) return false
        val cleanPath = url.substringBefore('?').substringBefore('#').lowercase()
        if (cleanPath.endsWith(".m3u8") || cleanPath.endsWith(".mpd") || isDirectVideoPath(cleanPath)) {
            return true
        }
        val lower = url.lowercase()
        if (lower.contains("streamc") ||
            cleanPath.endsWith(".html") ||
            cleanPath.endsWith(".htm") ||
            cleanPath.contains("/embed.php") ||
            cleanPath.contains("/embed/")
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

    private fun toSearchResponse(el: Element, isMoviePage: Boolean = false): SearchResponse? {
        val link = el.selectFirst("h4.item-title a, a.v-thumbnail") ?: return null
        val rawHref = link.attr("href").takeIf { isValidHref(it) } ?: return null
        val href = fixUrlNull(rawHref) ?: return null
        val title = el.selectFirst("h4.item-title a")?.attr("title")?.trim()?.ifBlank { null }
            ?: el.selectFirst("h4.item-title a")?.text()?.trim()?.ifBlank { null }
            ?: return null
        val img = el.selectFirst("img")
        val poster = fixImageUrl(img?.attr("data-src")) ?: fixImageUrl(img?.attr("src"))
        val badgeText = el.selectFirst(".pin-new strong")?.text()?.trim() ?: ""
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
        val doc = try {
            http.get("$mainUrl${request.data}${sep}page=$page", headers = headers, timeout = 10L).document
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get("$mainUrl${request.data}${sep}page=$page", headers = headers, timeout = 10L).document
        }
        val isMoviePage = request.data == "/phim-le"
        val rawItems = doc.select(".sw-item").mapNotNull { toSearchResponse(it, isMoviePage) }
        val items = PageDeduplicator.dedupePage("xiaophim|${request.data}", page, rawItems)
        val hasNext = rawItems.size >= 20 && items.isNotEmpty()
        return newHomePageResponse(request.name, items, hasNext)
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val encoded = URLEncoder.encode(query, "UTF-8")
        // Dùng Accept */* để tránh lỗi 406 Not Acceptable từ Apache mod_negotiation trên /api/search
        val searchHeaders = headers + ("Accept" to "*/*")
        val text = try {
            http.get(
                "$mainUrl/api/search?q=$encoded",
                headers = searchHeaders,
                timeout = 10L
            ).text
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get(
                "$mainUrl/api/search?q=$encoded",
                headers = headers + ("Accept" to "*/*"),
                timeout = 10L
            ).text
        }
        val json = try {
            JSONObject(text)
        } catch (_: Exception) {
            return emptyList()
        }
        val movies = json.optJSONArray("movies") ?: return emptyList()
        val list = ArrayList<SearchResponse>(movies.length())
        for (i in 0 until movies.length()) {
            val m = movies.optJSONObject(i) ?: continue
            val slug = m.str("slug") ?: continue
            val title = m.str("name") ?: continue
            val poster = fixUrlNull(m.str("thumb_url") ?: m.str("poster_url"))
            val rawType = (m.str("type") ?: "").lowercase()
            val tvType = when {
                rawType == "single" || rawType == "1" || rawType == "movie" -> TvType.Movie
                rawType == "hoathinh" -> TvType.Anime
                else -> TvType.TvSeries
            }
            val epCurr = m.str("episode_current") ?: ""
            val epNum = EpisodeProgressHelper.parseEpCountFromBadge(epCurr, isMovie = (tvType == TvType.Movie))

            list.add(
                newAnimeSearchResponse(title, "$mainUrl/phim/$slug", tvType) {
                    this.posterUrl = poster
                    if (epNum != null && tvType != TvType.Movie) {
                        addDubStatus(dubExist = false, subExist = true, subEpisodes = epNum)
                    }
                }
            )
        }
        return PageDeduplicator.dedupeList(list)
    }

    private fun findNextPushStringLiterals(scriptData: String): List<String> {
        val result = ArrayList<String>(4)
        val prefix = "self.__next_f.push("
        var pos = 0
        val len = scriptData.length
        while (pos < len) {
            val hit = scriptData.indexOf(prefix, pos)
            if (hit == -1) break
            var p = hit + prefix.length
            while (p < len && scriptData[p].isWhitespace()) p++
            if (p >= len || scriptData[p] != '[') {
                pos = hit + prefix.length
                continue
            }
            p++
            while (p < len && scriptData[p].isWhitespace()) p++
            if (p >= len || scriptData[p] != '1') {
                pos = p
                continue
            }
            p++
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
            // Lọc nhanh các chunk không chứa "seasons" để tránh giải mã JSON không cần thiết
            if (scriptData.indexOf("seasons", strStart) in strStart..strEnd) {
                result.add(scriptData.substring(strStart, strEnd + 1))
            }
            pos = strEnd + 1
        }
        return result
    }

    private fun extractMovieJsonFromText(source: String): JSONObject? {
        if (!source.contains("seasons")) return null
        for (rawLiteral in findNextPushStringLiterals(source)) {
            val unescaped = try {
                JSONArray("[$rawLiteral]").getString(0)
            } catch (_: Exception) {
                continue
            }
            var searchFrom = 0
            while (searchFrom < unescaped.length) {
                val seasonsKeyIdx = unescaped.indexOf("\"seasons\":", searchFrom)
                if (seasonsKeyIdx == -1) break
                searchFrom = seasonsKeyIdx + "\"seasons\":".length

                // Tìm từ đầu chunk các `{` ở cùng cấp với `"seasons":`
                val stack = ArrayDeque<Int>()
                var inStr = false
                var escape = false
                for (i in 0 until seasonsKeyIdx) {
                    val c = unescaped[i]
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
                val startIdx = stack.lastOrNull() ?: continue

                // Quét xuôi từ `startIdx` để tìm dấu `}` đóng cân bằng
                var depth = 0
                inStr = false
                escape = false
                var endIdx = -1
                for (i in startIdx until unescaped.length) {
                    val c = unescaped[i]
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
                            if (depth == 0) {
                                endIdx = i
                                break
                            }
                        }
                    }
                }
                if (endIdx > startIdx) {
                    val parsed = try {
                        JSONObject(unescaped.substring(startIdx, endIdx + 1))
                    } catch (_: Exception) {
                        null
                    }
                    if (parsed != null && parsed.optJSONArray("seasons") != null) return parsed
                }
            }
        }
        return null
    }

    /**
     * Trích xuất JSON object của phim (chứa mảng `seasons`) từ script `self.__next_f.push([1,"..."])` của Next.js.
     * Quét tuyến tính O(N) trực tiếp trên HTML thô để tránh dựng DOM Jsoup (tốn RAM) cho phim dài tập.
     */
    private fun extractMovieJsonFromHtml(doc: org.jsoup.nodes.Document): JSONObject? {
        for (script in doc.select("script")) {
            extractMovieJsonFromText(script.data())?.let { return it }
        }
        return null
    }

    private val dubKeywords = listOf(
        "thuyết minh", "thuyet minh", "thuyetminh",
        "lồng tiếng", "long tieng", "longtieng",
        "dubbed", "voice"
    )

    private fun isDubServer(label: String): Boolean {
        val lower = label.lowercase()
        return dubKeywords.any { lower.contains(it) } ||
            Regex("""\btm\b""").containsMatchIn(lower)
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

    private fun splitEpisodeFourGroups(ep: JSONObject): FourGroupPayloads {
        val hdSubArr = JSONArray()
        val hdDubArr = JSONArray()
        val k4SubArr = JSONArray()
        val k4DubArr = JSONArray()
        val seenHdSub = HashSet<String>()
        val seenHdDub = HashSet<String>()
        val seenK4Sub = HashSet<String>()
        val seenK4Dub = HashSet<String>()

        fun normProto(raw: String?): String {
            val t = raw?.trim().orEmpty()
            return if (t.startsWith("//")) "https:$t" else t
        }

        val epSubBase = normProto(ep.str("subtitle_url"))
        val versions = ep.optJSONArray("versions")
        val topM3u8 = normProto(ep.str("link_m3u8"))
        val topEmbed = normProto(ep.str("link_embed"))
        fun isNonSecurePlayable(m: String, e: String): Boolean {
            val hasM3u8 = m.isNotBlank() && !isSecure4kUrl(m)
            val hasEmbed = e.isNotBlank() && !isSecure4kUrl(e)
            return hasM3u8 || hasEmbed
        }

        val hasPlayableNon4k = isNonSecurePlayable(topM3u8, topEmbed) ||
            (versions != null && (0 until versions.length()).any { idx ->
                val v = versions.optJSONObject(idx) ?: return@any false
                isNonSecurePlayable(normProto(v.str("link_m3u8")), normProto(v.str("link_embed")))
            })

        var fallbackSub = epSubBase
        if (versions != null && fallbackSub.isBlank()) {
            for (i in 0 until versions.length()) {
                val v = versions.optJSONObject(i) ?: continue
                val s = normProto(v.str("subtitle_url"))
                if (s.isNotBlank()) {
                    fallbackSub = s
                    break
                }
            }
        }

        if (versions != null) {
            for (i in 0 until versions.length()) {
                val v = versions.optJSONObject(i) ?: continue
                val vName = v.str("name")
                    ?: v.str("display_name")
                    ?: v.str("server_name")
                    ?: "Server ${i + 1}"
                val hint = listOfNotNull(
                    v.str("name"),
                    v.str("display_name"),
                    v.str("server_name"),
                    v.str("server_key")
                ).joinToString(" ")
                val rawM3u8 = normProto(v.str("link_m3u8"))
                val embed = normProto(v.str("link_embed"))
                val hasCleanEmbed = embed.isNotBlank() && !isSecure4kUrl(embed)
                val m3u8 = if (hasPlayableNon4k && isSecure4kUrl(rawM3u8) && hasCleanEmbed) "" else rawM3u8
                val vIsSecure4k = isSecure4kUrl(m3u8) || (m3u8.isBlank() && isSecure4kUrl(embed))
                if (hasPlayableNon4k && vIsSecure4k && !hasCleanEmbed) {
                    continue
                }
                val sub = normProto(v.str("subtitle_url")).ifBlank { fallbackSub }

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
            !seenK4Dub.contains(topKey)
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

    override suspend fun load(url: String): LoadResponse? {
        var targetUrl = normalizeDomainUrl(url)
        val html = try {
            http.get(targetUrl, headers = headers, timeout = 8L).text
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            ensureDomain(force = true)
            targetUrl = normalizeDomainUrl(url)
            http.get(targetUrl, headers = headers, timeout = 8L).text
        }
        val doc by lazy { org.jsoup.Jsoup.parse(html) }
        val movie = extractMovieJsonFromText(html) ?: extractMovieJsonFromHtml(doc)
        val title = movie?.str("name")
            ?: doc.selectFirst("h1, h2.heading-md")?.text()?.trim()
            ?: doc.selectFirst("meta[property=og:title]")?.attr("content")?.trim()
            ?: return null

        val poster = fixUrlNull(
            movie?.str("thumb_url") ?: movie?.str("poster_url")
                ?: doc.selectFirst("meta[property=og:image]")?.attr("content")
        )
        val background = fixUrlNull(
            movie?.str("poster_url") ?: movie?.str("tmdb_backdrop_url")
        ) ?: poster

        val rawPlot = movie?.str("content")
            ?: doc.selectFirst("meta[name=description]")?.attr("content")?.trim()
        val plot = rawPlot?.let {
            if (it.contains('<') || it.contains('&')) org.jsoup.Jsoup.parse(it).text().trim() else it.trim()
        }?.takeIf { it.isNotEmpty() }

        val year = movie?.optInt("year", 0)?.takeIf { it > 1900 }
        val imdbId = movie?.str("imdb_id")?.takeIf { it.startsWith("tt") }
        val tmdbId = movie?.optInt("tmdb_id", 0) ?: 0
        val rawActors = movie?.str("actor")?.split(",")
            ?.mapNotNull { it.trim().takeIf { a -> a.isNotEmpty() } }
            ?: emptyList()

        val allEpisodes = ArrayList<Episode>()
        val seasonNames = ArrayList<SeasonData>()
        val seasonsArr = movie?.optJSONArray("seasons")
        val multiSeason = (seasonsArr?.length() ?: 1) > 1
        var nextSeasonIndex = 1

        if (seasonsArr != null) {
            for (sIdx in 0 until seasonsArr.length()) {
                val seasonObj = seasonsArr.optJSONObject(sIdx) ?: continue
                val seasonNum = seasonObj.optInt("season_number", sIdx + 1)
                val epsArr = seasonObj.optJSONArray("episodes") ?: continue

                val hdSubEps = ArrayList<Episode>()
                val hdDubEps = ArrayList<Episode>()
                val k4SubEps = ArrayList<Episode>()
                val k4DubEps = ArrayList<Episode>()

                for (eIdx in 0 until epsArr.length()) {
                    val ep = epsArr.optJSONObject(eIdx) ?: continue
                    val epRawName = ep.str("name") ?: ""
                    val epNum = ep.optInt("episode_number", 0).takeIf { it > 0 }
                        ?: Regex("""\b(\d+)\b""").find(epRawName)?.groupValues?.getOrNull(1)?.toIntOrNull()
                        ?: (eIdx + 1)
                    val epLabel = when {
                        epRawName.equals("Full", ignoreCase = true) -> "Full"
                        epRawName.isNotEmpty() && epRawName.all { it.isDigit() } -> "Tập $epRawName"
                        epRawName.isNotEmpty() -> epRawName
                        else -> "Tập $epNum"
                    }
                    val groups = splitEpisodeFourGroups(ep)
                    groups.hdSub?.let { payload ->
                        hdSubEps.add(newEpisode(payload) {
                            this.name = epLabel
                            this.episode = epNum
                        })
                    }
                    groups.hdDub?.let { payload ->
                        hdDubEps.add(newEpisode(payload) {
                            this.name = epLabel
                            this.episode = epNum
                        })
                    }
                    groups.k4Sub?.let { payload ->
                        k4SubEps.add(newEpisode(payload) {
                            this.name = epLabel
                            this.episode = epNum
                        })
                    }
                    groups.k4Dub?.let { payload ->
                        k4DubEps.add(newEpisode(payload) {
                            this.name = epLabel
                            this.episode = epNum
                        })
                    }
                }

                val prefix = if (multiSeason) "Phần $seasonNum • " else ""
                val groupList = listOf(
                    "${prefix}4K Phụ Đề" to k4SubEps,
                    "${prefix}4K Thuyết Minh" to k4DubEps,
                    "${prefix}HD Phụ Đề" to hdSubEps,
                    "${prefix}HD Thuyết Minh" to hdDubEps
                )
                for ((groupLabel, eps) in groupList) {
                    if (eps.isEmpty()) continue
                    eps.sortBy { it.episode ?: Int.MAX_VALUE }
                    val assignedSeason = nextSeasonIndex++
                    eps.forEach { it.season = assignedSeason }
                    allEpisodes.addAll(eps)
                    seasonNames.add(SeasonData(assignedSeason, groupLabel))
                }
            }
        }

        val rawType = (movie?.str("type") ?: "").lowercase()
        val isExplicitMovie = rawType == "single" || rawType == "1" || rawType == "movie"
        val isMovieForTmdb = isExplicitMovie ||
            (allEpisodes.isNotEmpty() && allEpisodes.all { it.name.equals("Full", ignoreCase = true) })
        val isSingle = isMovieForTmdb && !multiSeason && seasonNames.size <= 1
        val isAnimeType = rawType == "hoathinh"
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

        val actualMaxEp = allEpisodes.maxOfOrNull { it.episode ?: 0 } ?: 0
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

        val tvType = if (rawType == "hoathinh") TvType.Anime else TvType.TvSeries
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
        val emittedSubs = HashSet<String>()
        val emittedStreamUrls = HashSet<String>()

        data class PreparedSource(
            val label: String,
            val m3u8: String,
            val embed: String,
            val sub: String
        )

        data class DeferredLink(
            val label: String,
            val streamUrl: String,
            val refererUrl: String,
            val reqHeaders: Map<String, String>,
            val isSecure4k: Boolean,
            val isDeadStream: Boolean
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
            val alive: Boolean = false,
            val extractorEmitted: Boolean = false
        )

        fun resolveStreamVsmovPath(url: String): String {
            if (!url.contains("streamvsmov.com/video/", ignoreCase = true)) return url
            val qIdx = url.indexOfAny(charArrayOf('?', '#'))
            val base = (if (qIdx >= 0) url.substring(0, qIdx) else url).trimEnd('/')
            val tail = if (qIdx >= 0) url.substring(qIdx) else ""
            return if (base.endsWith(".m3u8", ignoreCase = true)) url else "$base/master.m3u8$tail"
        }

        fun qualityFor(label: String, url: String): Int {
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

        fun resolutionSortRank(label: String, url: String): Int {
            if (is4kServer(label, url)) return 2160
            return when (val q = resolutionFromHint(label, url)) {
                0 -> 900
                else -> q
            }
        }

        suspend fun emitDirectLink(
            label: String,
            streamUrl: String,
            refererUrl: String,
            reqHeaders: Map<String, String>,
            isSecure4k: Boolean,
            isDeadStream: Boolean,
            allowPrewarm: Boolean,
            prefetchedPlaylist: String? = null
        ): Boolean {
            if (!emittedStreamUrls.add(streamUrl)) return false
            val linkType = inferLinkType(streamUrl)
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
            callback(
                newExtractorLink(
                    source = name,
                    name = "$name • $label",
                    url = playUrl,
                    type = linkType
                ) {
                    this.referer = if (playUrl == streamUrl) refererUrl else ""
                    this.quality = qualityFor(label, streamUrl)
                    this.headers = if (playUrl == streamUrl) reqHeaders else emptyMap()
                }
            )
            return true
        }

        val queryUrlRegex = Regex("""[?&]url=([^&#]+)""")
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
                    isDirectStreamCandidate(fromQuery) -> resolveStreamVsmovPath(fromQuery!!)
                    embed.isNotBlank() && (embedPath.endsWith(".m3u8") || embedPath.endsWith(".mpd") || isDirectVideoPath(embedPath)) -> embed
                    embed.contains("streamvsmov.com/video/", ignoreCase = true) -> resolveStreamVsmovPath(embed)
                    else -> ""
                }
            }
            prepared.add(PreparedSource(label, m3u8, embed, sub))
        }

        // Probe streamvsmov khi có server khác dự phòng hoặc có nhiều subdomain streamvsmov; chọn URL độ phân giải cao nhất mỗi host làm mẫu
        val hasAltSource = prepared.any {
            val u = it.m3u8.ifBlank { it.embed }.lowercase()
            u.startsWith("http") && !u.contains("streamvsmov") && !isSecure4kUrl(u)
        }
        val hostSamples = LinkedHashMap<String, String>()
        val hostSampleRanks = HashMap<String, Int>()
        val vsmovUrlsByHost = LinkedHashMap<String, MutableList<String>>()
        for (item in prepared) {
            val u = item.m3u8
            if (u.isBlank() || !u.contains("streamvsmov", ignoreCase = true)) continue
            val host = u.toHttpUrlOrNull()?.host?.lowercase() ?: continue
            val rank = resolutionSortRank(item.label, u)
            if (!hostSamples.containsKey(host) || rank > (hostSampleRanks[host] ?: -1)) {
                hostSamples[host] = u
                hostSampleRanks[host] = rank
            }
            val list = vsmovUrlsByHost.getOrPut(host) { ArrayList() }
            if (!list.contains(u)) list.add(u)
        }
        val deadVsmovHosts = HashSet<String>()
        val deadVsmovUrls = HashSet<String>()
        val probedPlaylists = HashMap<String, String>()
        if (hostSamples.isNotEmpty() && (hasAltSource || hostSamples.size > 1)) {
            val probeResults = hostSamples.entries.toList().amap { (host, url) ->
                Triple(host, url, probeStreamVsmov(url))
            }
            val retryUrls = ArrayList<Pair<String, String>>()
            for ((host, url, res) in probeResults) {
                if (res.alive) {
                    res.prefetchedPlaylist?.let { probedPlaylists[url] = it }
                } else if (res.hostDead) {
                    deadVsmovHosts.add(host)
                    deadVsmovUrls.add(url)
                } else {
                    // Path-specific failure (e.g. 404/410): probe any alternate URLs on the same host before giving up on it
                    deadVsmovUrls.add(url)
                    val alts = vsmovUrlsByHost[host].orEmpty().filter { it != url }
                    for (alt in alts) retryUrls.add(host to alt)
                }
            }
            if (retryUrls.isNotEmpty()) {
                val altResults = retryUrls.amap { (host, url) ->
                    Triple(host, url, probeStreamVsmov(url))
                }
                for ((host, url, res) in altResults) {
                    if (res.alive) {
                        res.prefetchedPlaylist?.let { probedPlaylists[url] = it }
                    } else {
                        deadVsmovUrls.add(url)
                        if (res.hostDead) deadVsmovHosts.add(host)
                    }
                }
            }
        }

        // Ưu tiên 4K khả dụng lên đầu, kế đến 2K/1440p / 1080p / streamvsmov còn sống / 720p; đẩy host treo & secure-play xuống cuối
        val sourceList = prepared.sortedByDescending { item ->
            val u = item.m3u8.ifBlank { item.embed }.lowercase()
            val isSecure4k = isSecure4kUrl(u)
            val isVsmov = u.contains("streamvsmov")
            val host = if (isVsmov) u.toHttpUrlOrNull()?.host?.lowercase() else null
            val isDeadVsmov = isVsmov && (item.m3u8 in deadVsmovUrls || (host != null && host in deadVsmovHosts))
            val is4k = is4kServer(item.label, u)
            val isPlayable4k = !isSecure4k && !isDeadVsmov && is4k
            val resScore = resolutionFromHint(item.label, u)
            when {
                isPlayable4k && isVsmov -> 260
                isPlayable4k -> 250
                isSecure4k -> 1
                isDeadVsmov && is4k -> 15
                isDeadVsmov -> 10
                resScore >= 1440 && isVsmov -> 235
                resScore >= 1440 -> 225
                resScore >= 1080 && isVsmov -> 210
                resScore >= 1080 -> 200
                resScore == 0 && isVsmov -> 190
                resScore == 0 -> 180
                resScore >= 720 && isVsmov -> 125
                resScore >= 720 -> 120
                resScore >= 480 -> 80
                else -> 40
            }
        }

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
                subtitleCallback(newSubtitleFile("Vietnamese", sub))
            }

            if (m3u8.isNotBlank()) {
                val isSecure4k = isSecure4kUrl(m3u8)
                val host = if (m3u8.contains("streamvsmov", ignoreCase = true)) {
                    m3u8.toHttpUrlOrNull()?.host?.lowercase()
                } else null
                val isDeadStream = m3u8 in deadVsmovUrls || (host != null && host in deadVsmovHosts)
                val reqHeaders = if (isSecure4k) {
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
                if (isSecure4k || isDeadStream) {
                    deferredLinks.add(
                        DeferredLink(
                            label = label,
                            streamUrl = m3u8,
                            refererUrl = "$cleanMainUrl/",
                            reqHeaders = reqHeaders,
                            isSecure4k = isSecure4k,
                            isDeadStream = isDeadStream
                        )
                    )
                } else {
                    if (emitDirectLink(
                            label = label,
                            streamUrl = m3u8,
                            refererUrl = "$cleanMainUrl/",
                            reqHeaders = reqHeaders,
                            isSecure4k = false,
                            isDeadStream = false,
                            allowPrewarm = true,
                            prefetchedPlaylist = probedPlaylists[m3u8]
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
            val callbackLock = Any()
            val safeSubtitleCallback: (SubtitleFile) -> Unit = { sub ->
                synchronized(callbackLock) { subtitleCallback(sub) }
            }
            val safeCallback: (ExtractorLink) -> Unit = { link ->
                synchronized(callbackLock) { callback(link) }
            }
            val bareHeaders = mapOf("User-Agent" to CHROME_UA)

            val outcomes = embedOnly.amap { candidate ->
                val embedUrl = candidate.embedUrl
                if (embedUrl.contains("streamc", ignoreCase = true)) {
                    val embedOrigin = originOf(embedUrl)
                    val reqHeaders = buildMap {
                        put("User-Agent", CHROME_UA)
                        put("Referer", embedUrl)
                        if (!embedOrigin.isNullOrBlank()) put("Origin", embedOrigin)
                    }
                    var activeHeaders = reqHeaders
                    var activeReferer = embedUrl
                    var decUrl = withTimeoutOrNull(7_000L) {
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
                        probeRes = probeM3u8(decUrl, activeHeaders, checkFirstSegment = false)
                        if (!probeRes.alive && (probeRes.httpCode == 401 || probeRes.httpCode == 403)) {
                            val bareProbe = probeM3u8(decUrl, bareHeaders, checkFirstSegment = false)
                            if (bareProbe.alive) {
                                activeHeaders = bareHeaders
                                activeReferer = ""
                                probeRes = bareProbe
                            }
                        }
                        val isAuthFail = probeRes.httpCode == 401 || probeRes.httpCode == 403
                        // Chỉ invalidate cache & retry khi lỗi cứng (401/403/404/410/non-M3U8), không hạ oan khi timeout
                        if (!probeRes.alive && (!probeRes.timedOut || isAuthFail)) {
                            StreamcDecryptor.invalidate(embedUrl)
                            val retried = withTimeoutOrNull(5_000L) {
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
                                    var retryProbe = probeM3u8(retried, activeHeaders, checkFirstSegment = false)
                                    if (!retryProbe.alive && activeReferer.isNotBlank() &&
                                        (retryProbe.httpCode == 401 || retryProbe.httpCode == 403)
                                    ) {
                                        val bareRetry = probeM3u8(retried, bareHeaders, checkFirstSegment = false)
                                        if (bareRetry.alive) {
                                            activeHeaders = bareHeaders
                                            activeReferer = ""
                                            retryProbe = bareRetry
                                        }
                                    }
                                    probeRes = retryProbe
                                } else if (inferLinkType(retried) != ExtractorLinkType.M3U8) {
                                    probeRes = null
                                }
                            }
                        }
                    }

                    val hardAuthFail = probeRes != null && (probeRes.httpCode == 401 || probeRes.httpCode == 403)
                    if (decUrl != null && (probeRes == null || probeRes.alive || (probeRes.timedOut && !hardAuthFail))) {
                        return@amap EmbedOutcome(
                            label = candidate.label.ifBlank { "StreamC" },
                            embedUrl = embedUrl,
                            refererUrl = activeReferer,
                            streamUrl = decUrl,
                            reqHeaders = activeHeaders,
                            prefetchedPlaylist = probeRes?.prefetchedPlaylist,
                            alive = true
                        )
                    }
                    val extOk = withTimeoutOrNull(6_000L) {
                        try {
                            loadExtractor(embedUrl, "$cleanMainUrl/", safeSubtitleCallback, safeCallback)
                        } catch (e: CancellationException) {
                            throw e
                        } catch (_: Exception) {
                            false
                        }
                    } ?: false
                    if (extOk) {
                        return@amap EmbedOutcome(extractorEmitted = true)
                    }
                    if (decUrl != null) {
                        return@amap EmbedOutcome(
                            label = candidate.label.ifBlank { "StreamC" },
                            embedUrl = embedUrl,
                            refererUrl = activeReferer,
                            streamUrl = decUrl,
                            reqHeaders = activeHeaders,
                            alive = false
                        )
                    }
                    return@amap EmbedOutcome()
                }
                val extOk = withTimeoutOrNull(6_000L) {
                    try {
                        loadExtractor(embedUrl, "$cleanMainUrl/", safeSubtitleCallback, safeCallback)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Exception) {
                        false
                    }
                } ?: false
                EmbedOutcome(extractorEmitted = extOk)
            }

            if (outcomes.any { it.extractorEmitted }) found = true

            val healthyEmbeds = outcomes
                .filter { it.alive && !it.streamUrl.isNullOrBlank() }
                .sortedByDescending { resolutionSortRank(it.label, it.streamUrl!!) }
            for (o in healthyEmbeds) {
                if (emitDirectLink(
                        label = o.label,
                        streamUrl = o.streamUrl!!,
                        refererUrl = o.refererUrl,
                        reqHeaders = o.reqHeaders,
                        isSecure4k = false,
                        isDeadStream = false,
                        allowPrewarm = true,
                        prefetchedPlaylist = o.prefetchedPlaylist
                    )
                ) {
                    found = true
                }
            }

            for (o in outcomes.filter { !it.alive && !it.streamUrl.isNullOrBlank() }) {
                val entry = DeferredLink(
                    label = o.label,
                    streamUrl = o.streamUrl!!,
                    refererUrl = o.refererUrl,
                    reqHeaders = o.reqHeaders,
                    isSecure4k = false,
                    isDeadStream = true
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
                    isSecure4k = d.isSecure4k,
                    isDeadStream = d.isDeadStream,
                    allowPrewarm = false
                )
            ) {
                found = true
            }
        }

        return found
    }
}
