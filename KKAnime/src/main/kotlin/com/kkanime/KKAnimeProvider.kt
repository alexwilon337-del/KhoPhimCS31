package com.kkanime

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
import com.khophim.common.resolutionFromHint
import com.khophim.common.str
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.ResponseBody
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.net.URLEncoder
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class KKAnimeProvider : MainAPI() {

    companion object {
        private const val DEFAULT_CDN_IMAGE = "https://phimimg.com"
        private const val MAX_PAGINATION_PAGES = 1500
        private const val MAX_API_BYTES = 4 * 1024 * 1024
        private const val MAX_NOT_FOUND_BYTES = 64 * 1024
        private const val MAX_PLAYLIST_BYTES = 2 * 1024 * 1024
        private const val MAX_DIRECT_PROBE_CONCURRENCY = 6
        private const val MAX_DIRECT_PROBES = 6
        private const val MAX_STREAMC_CONCURRENCY = 4
        private const val MAX_EXTRACTOR_CONCURRENCY = 4
        private const val MAX_EXTRACTOR_CALLS = 8

        private val SEASON_PATTERNS = listOf(
            Regex("""(?:phần|phan|mùa|mua|season|series)\s*(\d+)""", RegexOption.IGNORE_CASE),
            Regex("""(?:^|\s)S0?(\d{1,2})(?:\s|$)""")
        )
        private val EP_PREFIX_REGEX = Regex("""^(?:tập|tap|ep|episode)\s*\.?\s*""", RegexOption.IGNORE_CASE)
        private val EP_LABELED_REGEX = Regex("""(?:tập|tap|ep|episode)[\s.:#-]*(\d+(?:\.\d+)?)""", RegexOption.IGNORE_CASE)
        private val EP_LEADING_REGEX = Regex("""^(\d+(?:\.\d+)?)(?![\p{L}\d.])(?!\s*(?:k|p|fps|hz|bit|mb|gb|phút|phut|min)\b)""", RegexOption.IGNORE_CASE)
        private val SPECIAL_LABEL_REGEX = Regex(
            """(?<![\p{L}])(ngoại\s*truyện|ngoai\s*truyen|phim\s*ngắn|phim\s*ngan|special|bonus|extra|recap|movie|ova|ona|oad|sp|pv)(?![\p{L}])""",
            RegexOption.IGNORE_CASE
        )
        private val SPECIAL_AFTER_NUM_REGEX = Regex("""^[\s.:#_\-/]*(\d+(?:\.\d+)?)(?![\p{L}\d.])""")
        private val SPECIAL_BEFORE_NUM_REGEX = Regex("""(?<![\p{L}\d.])(\d+(?:\.\d+)?)[\s.:#_\-/]*$""")
        private val SPECIAL_ANY_NUM_REGEX = Regex("""(?<![\p{L}\d.])(\d+(?:\.\d+)?)(?![\p{L}\d.])""")
        private val MULTI_SPACE_REGEX = Regex("""\s+""")
        private val MAP_URI_REGEX = Regex("URI=\"([^\"]+)\"", RegexOption.IGNORE_CASE)
        private val SPECIAL_KIND_RANK = mapOf(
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
        private val STREAM_INF_RES_REGEX = Regex("""RESOLUTION=(\d+)x(\d+)""", RegexOption.IGNORE_CASE)
        private val STREAM_INF_BW_REGEX = Regex("""(?:^|[,:\s])BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)
        private val EMBED_DIRECT_PARAMS = listOf("url", "file", "src", "link", "m3u8")
        private val VIDEO_EXTENSIONS = listOf(".mp4", ".mkv", ".webm", ".m4v", ".mov", ".avi", ".flv")
        private val MEDIA_EXTENSIONS = listOf(".m3u8", ".mpd") + VIDEO_EXTENSIONS
        private val VALID_API_KEYS = listOf("items", "movie", "data", "episodes", "pagination", "status")
    }

    @Volatile
    override var mainUrl = "https://phimapi.com"
    override var name = "KKAnime"
    override var lang = "vi"
    override val hasMainPage = true
    override val supportedTypes = setOf(
        TvType.Anime,
        TvType.AnimeMovie,
        TvType.Movie,
        TvType.TvSeries
    )

    private val domainUpdater = DomainUpdater("kkanime")

    private val optimizedClient: OkHttpClient by lazy {
        DohDns.buildOptimizedClient(app.baseClient)
    }

    private val apiClient: OkHttpClient by lazy {
        optimizedClient.newBuilder()
            .connectTimeout(4, TimeUnit.SECONDS)
            .readTimeout(6, TimeUnit.SECONDS)
            .callTimeout(6, TimeUnit.SECONDS)
            .build()
    }

    private val http: Requests by lazy {
        Requests(optimizedClient)
    }

    private val streamcProbeClient: OkHttpClient by lazy {
        optimizedClient.newBuilder()
            .connectTimeout(3, TimeUnit.SECONDS)
            .readTimeout(3, TimeUnit.SECONDS)
            .callTimeout(4, TimeUnit.SECONDS)
            .build()
    }

    private val apiHeaders = mapOf(
        "User-Agent" to CHROME_UA,
        "Accept" to "application/json"
    )

    private val dubKeywords = listOf(
        "thuyết minh", "thuyet minh", "thuyetminh", "lồng tiếng", "long tieng", "longtieng", "dub"
    )
    private val subKeywords = listOf(
        "vietsub", "viet sub", "phụ đề", "phu de", "subbed"
    )

    private fun resolveImage(raw: String?, cdnBase: String): String? {
        val clean = raw?.trim()?.takeIf {
            it.isNotEmpty() &&
                !it.equals("null", ignoreCase = true) &&
                !it.equals("undefined", ignoreCase = true)
        } ?: return null
        val rawBase = cdnBase.trim()
        val normalizedBase = if (rawBase.startsWith("//")) "https:$rawBase" else rawBase
        val safeBase = normalizedBase
            .takeIf { it.startsWith("http://", ignoreCase = true) || it.startsWith("https://", ignoreCase = true) }
            ?: DEFAULT_CDN_IMAGE
        return when {
            clean.startsWith("//") -> "https:$clean"
            clean.startsWith("http://", ignoreCase = true) ||
                clean.startsWith("https://", ignoreCase = true) -> clean
            else -> "${safeBase.trimEnd('/')}/${clean.trimStart('/')}"
        }
    }

    private suspend fun ensureDomain(force: Boolean = false) =
        domainUpdater.ensure(http, force) { mainUrl = it }

    override val mainPage = mainPageOf(
        "danh-sach/hoat-hinh" to "Hoạt Hình Mới",
        "danh-sach/hoat-hinh?sort_lang=thuyet-minh" to "Anime Thuyết Minh",
        "danh-sach/hoat-hinh?sort_lang=long-tieng" to "Anime Lồng Tiếng",
        "danh-sach/hoat-hinh?country=nhat-ban" to "Anime Nhật Bản",
        "danh-sach/hoat-hinh?country=trung-quoc" to "Hoạt Hình Trung Quốc",
        "danh-sach/hoat-hinh?country=au-my" to "Hoạt Hình Âu Mỹ"
    )

    private fun isDubText(text: String): Boolean {
        val lower = text.lowercase(Locale.ROOT)
        return dubKeywords.any { lower.contains(it) }
    }

    private fun isSubText(text: String): Boolean {
        val lower = text.lowercase(Locale.ROOT)
        return subKeywords.any { lower.contains(it) }
    }

    private fun headerIgnoreCase(headers: Map<String, String>, name: String): String? =
        headers.entries.firstOrNull { it.key.equals(name, ignoreCase = true) }?.value

    private fun parseSearchItems(data: JSONObject, fallbackCdnBase: String = DEFAULT_CDN_IMAGE): List<SearchResponse> {
        val cdnBase = data.str("APP_DOMAIN_CDN_IMAGE") ?: fallbackCdnBase
        val items = data.optJSONArray("items") ?: return emptyList()
        val baseUrl = mainUrl.trimEnd('/')
        val list = ArrayList<SearchResponse>(items.length())
        for (i in 0 until items.length()) {
            val item = items.optJSONObject(i) ?: continue
            val slug = item.str("slug")?.trim('/')?.takeIf { it.isNotEmpty() } ?: continue
            val title = item.str("name") ?: continue
            val poster = resolveImage(item.str("poster_url") ?: item.str("thumb_url"), cdnBase)
            val langText = item.str("lang") ?: ""
            val epCurr = item.str("episode_current") ?: ""
            val tvType = if (item.str("type").equals("single", ignoreCase = true)) TvType.AnimeMovie else TvType.Anime
            val epNum = EpisodeProgressHelper.parseEpCountFromBadge(epCurr, isMovie = (tvType == TvType.AnimeMovie))
            val hasDub = isDubText(langText)
            val hasSub = !hasDub || isSubText(langText)

            list.add(
                newAnimeSearchResponse(title, "$baseUrl/phim/$slug", tvType) {
                    this.posterUrl = poster
                    addDubStatus(
                        dubExist = hasDub,
                        subExist = hasSub,
                        dubEpisodes = if (hasDub) epNum else null,
                        subEpisodes = if (hasSub) epNum else null
                    )
                }
            )
        }
        return list
    }

    private fun originOf(url: String): String {
        val httpUrl = url.toHttpUrlOrNull() ?: return mainUrl.trimEnd('/')
        val host = httpUrl.host.lowercase(Locale.ROOT)
        val formattedHost = if (host.contains(':') && !host.startsWith("[")) "[$host]" else host
        val defaultPort = if (httpUrl.scheme.equals("https", ignoreCase = true)) 443 else 80
        val portSuffix = if (httpUrl.port != defaultPort) ":${httpUrl.port}" else ""
        return "${httpUrl.scheme.lowercase(Locale.ROOT)}://$formattedHost$portSuffix"
    }

    private fun normalizeStreamUrl(raw: String?, baseUrl: String): String? {
        val rawClean = raw
            ?.trim()
            ?.takeIf {
                it.isNotEmpty() &&
                    !it.equals("null", ignoreCase = true) &&
                    !it.equals("undefined", ignoreCase = true)
            }
            ?: return null
        val clean = if (rawClean.contains("&amp;", ignoreCase = true)) {
            rawClean.replace("&amp;", "&", ignoreCase = true)
        } else {
            rawClean
        }
        val candidate = when {
            clean.startsWith("http://", ignoreCase = true) ||
                clean.startsWith("https://", ignoreCase = true) -> clean
            clean.startsWith("//") -> "https:$clean"
            clean.startsWith("/") -> "${originOf(baseUrl)}$clean"
            else -> return null
        }
        return candidate.takeIf { it.toHttpUrlOrNull() != null }
    }

    private fun detectLinkType(url: String): ExtractorLinkType {
        val path = url.substringBefore('?').substringBefore('#').lowercase(Locale.ROOT)
        return when {
            path.endsWith(".mpd") -> ExtractorLinkType.DASH
            VIDEO_EXTENSIONS.any { path.endsWith(it) } -> ExtractorLinkType.VIDEO
            else -> ExtractorLinkType.M3U8
        }
    }

    private fun isLikelyStreamcEmbed(url: String): Boolean {
        val parsed = url.toHttpUrlOrNull() ?: return false
        val host = parsed.host.lowercase(Locale.ROOT)
        val path = parsed.encodedPath.lowercase(Locale.ROOT)
        if (!host.contains("streamc") && !path.contains("/streamc")) return false
        if (path.contains("/eyj")) return false
        return MEDIA_EXTENSIONS.none { path.endsWith(it) }
    }

    private fun extractDirectUrlFromEmbed(embedUrl: String): String? {
        val parsed = embedUrl.toHttpUrlOrNull() ?: return null
        val embedOrigin = originOf(embedUrl)
        for (param in EMBED_DIRECT_PARAMS) {
            val raw = parsed.queryParameter(param) ?: continue
            val normalized = normalizeStreamUrl(raw, embedOrigin) ?: continue
            if (isLikelyStreamcEmbed(normalized)) continue
            val path = normalized.substringBefore('?').substringBefore('#').lowercase(Locale.ROOT)
            if (MEDIA_EXTENSIONS.any { path.endsWith(it) } || path.contains("/eyj")) return normalized
        }
        return null
    }

    private fun resolutionSortRank(qHint: Int): Int = when (qHint) {
        4320 -> 4320
        2160 -> 2160
        1440 -> 1440
        1080 -> 1080
        0 -> 900 // Unlabeled master/adaptive HLS ranks above explicit <= 720p
        else -> qHint
    }

    private fun qualityFromHint(qHint: Int): Int = when (qHint) {
        4320, 2160 -> Qualities.P2160.value
        1440 -> 1440
        1080 -> Qualities.P1080.value
        720 -> Qualities.P720.value
        480 -> Qualities.P480.value
        360 -> Qualities.P360.value
        else -> Qualities.Unknown.value
    }

    private val genericM3u8Names = setOf(
        "index.m3u8", "playlist.m3u8", "master.m3u8", "video.m3u8",
        "chunklist.m3u8", "manifest.m3u8", "hls.m3u8", "stream.m3u8",
        "media.m3u8", "prog_index.m3u8", "variant.m3u8",
        "master_playlist.m3u8", "playlist_dvr.m3u8"
    )

    private fun mirrorPairKey(url: String, qHint: Int): String? {
        if (qHint <= 0) return null
        val parsed = url.toHttpUrlOrNull() ?: return null
        val path = parsed.encodedPath
        if (path.length <= 16) return null
        val fileName = path.substringAfterLast('/').lowercase()
        if (fileName in genericM3u8Names) {
            return null
        }
        val querySig = parsed.encodedQuery.orEmpty()
        return "$qHint|$path|$querySig"
    }

    private fun parseSeasonFromTitle(vararg names: String?): Int? {
        for (raw in names) {
            if (raw.isNullOrBlank()) continue
            for (p in SEASON_PATTERNS) {
                val n = p.find(raw)?.groupValues?.getOrNull(1)?.toIntOrNull()
                if (n != null && n in 1..50) return n
            }
        }
        return null
    }

    private fun readUtf8Bounded(body: ResponseBody, maxBytes: Int): String? {
        if (body.contentLength() > maxBytes.toLong()) return null
        val input = body.byteStream()
        val buffer = ByteArray(16 * 1024)
        val out = ByteArrayOutputStream()
        var total = 0
        while (true) {
            val n = input.read(buffer)
            if (n < 0) break
            total += n
            if (total > maxBytes) return null
            out.write(buffer, 0, n)
        }
        return out.toString("UTF-8").removePrefix("\uFEFF")
    }

    private sealed class ApiFetchResult {
        data class Ok(val json: JSONObject) : ApiFetchResult()
        data class NotFound(val isJson: Boolean) : ApiFetchResult()
        data class RateLimited(val retryAfterMs: Long) : ApiFetchResult()
        data class ServerError(val code: Int) : ApiFetchResult()
        data class DomainIssue(val retryableSameDomain: Boolean) : ApiFetchResult()
    }

    private fun parseRetryAfterMs(headerValue: String?): Long {
        val raw = headerValue?.trim()?.takeIf { it.isNotEmpty() } ?: return 600L
        val retrySec = raw.toLongOrNull()
        if (retrySec != null) {
            return when {
                retrySec <= 0L -> 300L
                retrySec > 2L -> 2_000L
                else -> (retrySec * 1000L).coerceIn(300L, 2_000L)
            }
        }
        return try {
            val fmt = SimpleDateFormat("EEE, dd MMM yyyy HH:mm:ss zzz", Locale.US).apply {
                timeZone = TimeZone.getTimeZone("GMT")
            }
            val parsed = fmt.parse(raw) ?: return 600L
            val delta = parsed.time - System.currentTimeMillis()
            if (delta <= 0L) 300L else delta.coerceIn(300L, 2_000L)
        } catch (_: Exception) {
            600L
        }
    }

    private suspend fun fetchApiJson(path: String): ApiFetchResult = withContext(Dispatchers.IO) {
        val baseOrigin = mainUrl.trimEnd('/')
        val reqUrl = "$baseOrigin$path"
        val reqHttpUrl = reqUrl.toHttpUrlOrNull()
        val reqBuilder = Request.Builder().url(reqUrl)
        for ((k, v) in apiHeaders) {
            if (v.isNotEmpty()) reqBuilder.header(k, v)
        }
        val call = apiClient.newCall(reqBuilder.build())
        val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
            if (cause != null) call.cancel()
        }
        try {
            call.execute().use { resp ->
                val code = resp.code
                if (code == 429) {
                    return@use ApiFetchResult.RateLimited(parseRetryAfterMs(resp.header("Retry-After")))
                }
                if (code in 500..599) {
                    return@use ApiFetchResult.ServerError(code)
                }
                if (code == 404) {
                    val bodyText = resp.body?.let { readUtf8Bounded(it, MAX_NOT_FOUND_BYTES) }?.trim().orEmpty()
                    return@use ApiFetchResult.NotFound(isJson = bodyText.startsWith("{"))
                }
                if (code !in 200..299) {
                    return@use ApiFetchResult.DomainIssue(retryableSameDomain = false)
                }
                val body = resp.body ?: return@use ApiFetchResult.DomainIssue(retryableSameDomain = false)
                val text = readUtf8Bounded(body, MAX_API_BYTES)?.trim()
                    ?: return@use ApiFetchResult.DomainIssue(retryableSameDomain = false)
                if (!text.startsWith("{")) {
                    return@use ApiFetchResult.DomainIssue(retryableSameDomain = false)
                }
                val json = try {
                    JSONObject(text)
                } catch (_: Exception) {
                    return@use ApiFetchResult.DomainIssue(retryableSameDomain = false)
                }
                // Tự động theo domain mới nếu API redirect sang domain khác và trả JSON hợp lệ
                val finalHttpUrl = resp.request.url
                val isHttpsDowngrade = reqHttpUrl != null &&
                    reqHttpUrl.scheme.equals("https", ignoreCase = true) &&
                    finalHttpUrl.scheme.equals("http", ignoreCase = true)
                val looksLikeApiPayload = VALID_API_KEYS.any { json.has(it) }
                if (reqHttpUrl != null &&
                    resp.priorResponse != null &&
                    !isHttpsDowngrade &&
                    looksLikeApiPayload &&
                    finalHttpUrl.host.contains('.') &&
                    !finalHttpUrl.host.equals(reqHttpUrl.host, ignoreCase = true) &&
                    finalHttpUrl.encodedPath.trimEnd('/').equals(reqHttpUrl.encodedPath.trimEnd('/'), ignoreCase = true) &&
                    (finalHttpUrl.scheme.equals("https", ignoreCase = true) ||
                        finalHttpUrl.scheme.equals("http", ignoreCase = true))
                ) {
                    mainUrl = originOf(finalHttpUrl.toString())
                }
                ApiFetchResult.Ok(json)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            coroutineContext.ensureActive()
            ApiFetchResult.DomainIssue(retryableSameDomain = true)
        } finally {
            cancelHandle?.dispose()
        }
    }

    private suspend fun apiJson(path: String): JSONObject? {
        val beforeUrl = mainUrl.trimEnd('/')
        return when (val first = fetchApiJson(path)) {
            is ApiFetchResult.Ok -> first.json
            is ApiFetchResult.NotFound -> {
                if (first.isJson) return null
                ensureDomain(force = true)
                if (mainUrl.trimEnd('/') != beforeUrl) {
                    (fetchApiJson(path) as? ApiFetchResult.Ok)?.json
                } else {
                    null
                }
            }
            is ApiFetchResult.RateLimited -> {
                delay(first.retryAfterMs)
                (fetchApiJson(path) as? ApiFetchResult.Ok)?.json
            }
            is ApiFetchResult.ServerError -> {
                delay(350L)
                when (val retry = fetchApiJson(path)) {
                    is ApiFetchResult.Ok -> retry.json
                    is ApiFetchResult.DomainIssue -> {
                        ensureDomain(force = true)
                        if (mainUrl.trimEnd('/') != beforeUrl) {
                            (fetchApiJson(path) as? ApiFetchResult.Ok)?.json
                        } else {
                            null
                        }
                    }
                    else -> null
                }
            }
            is ApiFetchResult.DomainIssue -> {
                ensureDomain(force = true)
                when {
                    mainUrl.trimEnd('/') != beforeUrl -> (fetchApiJson(path) as? ApiFetchResult.Ok)?.json
                    first.retryableSameDomain -> {
                        delay(200L)
                        (fetchApiJson(path) as? ApiFetchResult.Ok)?.json
                    }
                    else -> null
                }
            }
        }
    }

    private fun parsePaginationHasMore(pagination: JSONObject, requestedPage: Int): Boolean {
        val currPage = EpisodeProgressHelper.parsePositiveInt(
            if (!pagination.isNull("currentPage")) pagination.opt("currentPage") else pagination.opt("current_page")
        ) ?: requestedPage
        val totalPages = EpisodeProgressHelper.parsePositiveInt(
            when {
                !pagination.isNull("totalPages") -> pagination.opt("totalPages")
                !pagination.isNull("total_pages") -> pagination.opt("total_pages")
                !pagination.isNull("total_page") -> pagination.opt("total_page")
                !pagination.isNull("last_page") -> pagination.opt("last_page")
                else -> null
            }
        )
        if (totalPages == null) {
            val totalItems = EpisodeProgressHelper.parsePositiveInt(
                if (!pagination.isNull("totalItems")) pagination.opt("totalItems") else pagination.opt("total_items")
            )
            val perPage = EpisodeProgressHelper.parsePositiveInt(
                if (!pagination.isNull("totalItemsPerPage")) pagination.opt("totalItemsPerPage") else pagination.opt("items_per_page")
            )
            if (totalItems != null && perPage != null) {
                val computed = (totalItems.toLong() + perPage.toLong() - 1L) / perPage.toLong()
                return currPage.toLong() < computed && requestedPage.toLong() < computed && requestedPage < MAX_PAGINATION_PAGES
            }
            return false
        }
        return currPage < totalPages && requestedPage < totalPages && requestedPage < MAX_PAGINATION_PAGES
    }

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        val safePage = page.coerceAtLeast(1)
        if (safePage > MAX_PAGINATION_PAGES) {
            return newHomePageResponse(request.name, emptyList(), false)
        }
        val sep = if (request.data.contains("?")) "&" else "?"
        val root = apiJson("/v1/api/${request.data}${sep}page=$safePage")
            ?: return newHomePageResponse(request.name, emptyList(), false)
        val data = root.optJSONObject("data") ?: root
        val fallbackCdn = root.str("APP_DOMAIN_CDN_IMAGE") ?: DEFAULT_CDN_IMAGE
        val rawItems = parseSearchItems(data, fallbackCdn)
        val pagination = data.optJSONObject("params")?.optJSONObject("pagination")
            ?: data.optJSONObject("pagination")
            ?: root.optJSONObject("pagination")
        val items = PageDeduplicator.dedupePage("kkanime|${request.data}", safePage, rawItems)
        val hasMore = if (pagination != null) {
            parsePaginationHasMore(pagination, safePage)
        } else {
            rawItems.size >= 20 && safePage < MAX_PAGINATION_PAGES
        }
        return newHomePageResponse(request.name, items, hasMore && items.isNotEmpty())
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val cleanQuery = query.trim()
        if (cleanQuery.isEmpty()) return emptyList()
        val encoded = URLEncoder.encode(cleanQuery, "UTF-8")
        val root = apiJson("/v1/api/tim-kiem?keyword=$encoded&limit=24") ?: return emptyList()
        val data = root.optJSONObject("data") ?: root
        val fallbackCdn = root.str("APP_DOMAIN_CDN_IMAGE") ?: DEFAULT_CDN_IMAGE
        return PageDeduplicator.dedupeList(parseSearchItems(data, fallbackCdn))
    }

    private data class SpecialMeta(
        val kind: String,
        val kindRank: Int,
        val num: Int?,
        val subFraction: Int,
        val mergeKey: String,
        val displayLabel: String
    )

    private fun parseSpecialMeta(rawName: String): SpecialMeta? {
        val trimmed = rawName.trim()
        if (trimmed.isEmpty()) return null
        val cleaned = EP_PREFIX_REGEX.replace(trimmed, "").trim().ifEmpty { trimmed }
        val match = SPECIAL_LABEL_REGEX.find(cleaned) ?: return null
        val rawTag = match.groupValues[1].lowercase(Locale.ROOT).replace(MULTI_SPACE_REGEX, " ")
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
            else -> rawTag to match.groupValues[1].replaceFirstChar { it.uppercase(Locale.ROOT) }
        }
        val after = cleaned.substring(match.range.last + 1)
        val before = cleaned.substring(0, match.range.first)
        val numToken = SPECIAL_AFTER_NUM_REGEX.find(after)?.groupValues?.getOrNull(1)
            ?: SPECIAL_BEFORE_NUM_REGEX.find(before)?.groupValues?.getOrNull(1)
            ?: SPECIAL_ANY_NUM_REGEX.find(cleaned)?.groupValues?.getOrNull(1)
        val num = numToken?.substringBefore('.')?.toIntOrNull()
        val subFraction = if (numToken != null && numToken.contains('.')) {
            numToken.substringAfter('.').toIntOrNull() ?: 0
        } else {
            0
        }
        val rank = SPECIAL_KIND_RANK[kind] ?: 99
        val mergeKey = if (num != null) {
            if (subFraction > 0) "$kind:$num.$subFraction" else "$kind:$num"
        } else {
            "$kind:${cleaned.lowercase(Locale.ROOT).replace(MULTI_SPACE_REGEX, " ")}"
        }
        val displayLabel = if (num != null) {
            if (subFraction > 0) "$displayPrefix $num.$subFraction" else "$displayPrefix $num"
        } else {
            cleaned.replace(MULTI_SPACE_REGEX, " ")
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

    private fun normalizeEpKey(rawName: String): String {
        val trimmed = rawName.trim()
        if (trimmed.equals("Full", ignoreCase = true)) return "full"
        parseSpecialMeta(trimmed)?.let { return it.mergeKey }
        val stripped = EP_PREFIX_REGEX.replace(trimmed, "").trim()
        if (stripped.equals("Full", ignoreCase = true)) return "full"
        if (stripped.isNotEmpty() && stripped.all { it.isDigit() }) {
            return (stripped.toIntOrNull() ?: stripped).toString()
        }
        val decParts = stripped.split('.')
        if (decParts.size == 2 && decParts[0].isNotEmpty() && decParts[1].isNotEmpty() &&
            decParts[0].all { it.isDigit() } && decParts[1].all { it.isDigit() }
        ) {
            val whole = decParts[0].toIntOrNull() ?: decParts[0]
            val frac = decParts[1].toIntOrNull() ?: decParts[1]
            return if (frac == 0) "$whole" else "$whole.$frac"
        }
        return (stripped.ifEmpty { trimmed }).lowercase(Locale.ROOT)
    }

    private data class ParsedEpEntry(
        val label: String,
        val isSpecial: Boolean,
        val specialKindRank: Int,
        val baseNum: Int?,
        val subFraction: Int,
        val sourceOrder: Int,
        val links: JSONArray
    )

    private fun parseEpisodeParts(rawName: String, links: JSONArray, sourceOrder: Int): ParsedEpEntry {
        val epName = rawName.trim()
        val special = parseSpecialMeta(epName)
        if (special != null) {
            return ParsedEpEntry(
                label = special.displayLabel.ifEmpty { "Special" },
                isSpecial = true,
                specialKindRank = special.kindRank,
                baseNum = special.num,
                subFraction = special.subFraction,
                sourceOrder = sourceOrder,
                links = links
            )
        }
        val numToken = when {
            epName.isEmpty() -> null
            epName.all { it.isDigit() } -> epName
            else -> EP_LABELED_REGEX.find(epName)?.groupValues?.getOrNull(1)
                ?: EP_LEADING_REGEX.find(epName)?.groupValues?.getOrNull(1)
        }
        val baseNum = numToken?.substringBefore('.')?.toIntOrNull()?.takeIf { it > 0 }
        val subFraction = if (numToken != null && numToken.contains('.')) {
            numToken.substringAfter('.').toIntOrNull() ?: 0
        } else {
            0
        }
        val label = when {
            epName.isEmpty() -> "Tập ${sourceOrder + 1}"
            epName.equals("Full", ignoreCase = true) -> "Full"
            epName.all { it.isDigit() } -> "Tập $epName"
            else -> epName
        }
        return ParsedEpEntry(
            label = label,
            isSpecial = false,
            specialKindRank = 0,
            baseNum = baseNum,
            subFraction = subFraction,
            sourceOrder = sourceOrder,
            links = links
        )
    }

    private fun buildEpisodes(map: Map<String, Pair<String, JSONArray>>, seasonHint: Int): Pair<List<Episode>, Int> {
        if (map.isEmpty()) return emptyList<Episode>() to 0
        val parsed = ArrayList<ParsedEpEntry>(map.size)
        var order = 0
        for ((_, entry) in map) {
            val (rawName, links) = entry
            parsed.add(parseEpisodeParts(rawName, links, order++))
        }
        val sorted = parsed.sortedWith(
            compareBy<ParsedEpEntry>(
                { it.isSpecial },
                { it.specialKindRank },
                { it.baseNum ?: Int.MAX_VALUE },
                { it.subFraction },
                { it.sourceOrder },
                { it.label }
            )
        )
        val usedRegularNums = HashSet<Int>()
        for (item in sorted) {
            if (!item.isSpecial && item.baseNum != null && item.subFraction == 0) {
                usedRegularNums.add(item.baseNum)
            }
        }
        val maxRegular = usedRegularNums.maxOrNull() ?: 0
        var nextFallback = maxRegular + 1
        val eps = ArrayList<Episode>(sorted.size)
        for (item in sorted) {
            val assignedNum = when {
                !item.isSpecial && item.baseNum != null && item.subFraction == 0 -> item.baseNum
                !item.isSpecial && item.label.equals("Full", ignoreCase = true) && usedRegularNums.add(1) -> 1
                else -> nextFallback++
            }
            eps.add(
                newEpisode(item.links.toString()) {
                    this.name = item.label
                    this.episode = assignedNum
                    this.season = seasonHint
                }
            )
        }
        return eps to maxRegular
    }

    override suspend fun load(url: String): LoadResponse? {
        val pathOnly = url.toHttpUrlOrNull()?.encodedPath ?: url.substringBefore("?").substringBefore("#")
        val slug = pathOnly.trimEnd('/').substringAfterLast("/").trim()
        if (slug.isBlank()) return null
        val root = apiJson("/phim/$slug") ?: return null
        val movie = root.optJSONObject("movie")
            ?: root.optJSONObject("data")?.optJSONObject("item")
            ?: root.optJSONObject("data")?.optJSONObject("movie")
            ?: return null

        val title = movie.str("name") ?: return null
        val mainOrigin = mainUrl.trimEnd('/')
        val cdnBase = root.str("APP_DOMAIN_CDN_IMAGE")
            ?: root.optJSONObject("data")?.str("APP_DOMAIN_CDN_IMAGE")
            ?: DEFAULT_CDN_IMAGE
        val poster = resolveImage(movie.str("poster_url") ?: movie.str("thumb_url"), cdnBase)
        val background = resolveImage(movie.str("thumb_url") ?: movie.str("poster_url"), cdnBase)
        val plot = movie.str("content")?.let {
            (if (it.contains('<') || it.contains('&')) org.jsoup.Jsoup.parse(it).text().trim() else it.trim())
                .takeIf { s -> s.isNotEmpty() }
        }
        val year = (movie.str("year")?.toIntOrNull() ?: movie.optInt("year", 0))
            .takeIf { it in 1888..2100 }

        val tags = ArrayList<String>()
        movie.optJSONArray("category")?.let { cats ->
            for (i in 0 until cats.length()) {
                cats.optJSONObject(i)?.str("name")?.let { if (!tags.contains(it)) tags.add(it) }
            }
        }
        val rawActorNames = ArrayList<String>()
        val actorArr = movie.optJSONArray("actor") ?: movie.optJSONArray("casts")
        if (actorArr != null) {
            for (i in 0 until actorArr.length()) {
                val rawItem = actorArr.opt(i)
                val a = when (rawItem) {
                    is JSONObject -> rawItem.str("name")
                    is JSONArray, null, JSONObject.NULL -> null
                    else -> rawItem.toString().trim()
                } ?: continue
                if (a.isNotEmpty() && !a.equals("null", ignoreCase = true) &&
                    !a.equals("Đang cập nhật", ignoreCase = true)
                ) {
                    rawActorNames.add(a)
                }
            }
        } else {
            movie.str("actor")
                ?.split(",")
                ?.map { it.trim() }
                ?.filter { it.isNotEmpty() && !it.equals("Đang cập nhật", ignoreCase = true) }
                ?.let { rawActorNames.addAll(it) }
        }

        val originName = movie.str("origin_name") ?: movie.str("original_name")
        val tmdbObj = movie.optJSONObject("tmdb")
        val tmdbId = tmdbObj?.str("id")?.toIntOrNull()?.takeIf { it > 0 }
            ?: tmdbObj?.optInt("id", 0)?.takeIf { it > 0 }
        val tmdbType = tmdbObj?.str("type")?.lowercase()
        val isSingleType = movie.str("type").equals("single", ignoreCase = true)
        val seasonHint = tmdbObj?.optInt("season", 0)?.takeIf { it > 0 }
            ?: parseSeasonFromTitle(title, originName)
            ?: 1
        val imdbId = movie.optJSONObject("imdb")?.str("id")?.takeIf { it.startsWith("tt") }
        val (actors, animeIds) = coroutineScope {
            val castJob = async {
                TmdbCreditsHelper.fetchCast(
                    http = http,
                    tmdbId = tmdbId ?: 0,
                    isMovie = (tmdbType == "movie" || isSingleType),
                    fallbackNames = rawActorNames
                )
            }
            val idJob = async {
                val id = tmdbId ?: 0
                if (id > 0) AnimeMappingHelper.fetchByTmdb(http, id) else null
            }
            castJob.await() to idJob.await()
        }

        val subMap = LinkedHashMap<String, Pair<String, JSONArray>>()
        val dubMap = LinkedHashMap<String, Pair<String, JSONArray>>()
        val allLinks = JSONArray()
        val movieLang = movie.str("lang") ?: ""
        val defaultDub = isDubText(movieLang) && !isSubText(movieLang)

        val servers = root.optJSONArray("episodes")
            ?: movie.optJSONArray("episodes")
            ?: root.optJSONObject("data")?.optJSONObject("item")?.optJSONArray("episodes")
        if (servers != null) {
            for (sIdx in 0 until servers.length()) {
                val sv = servers.optJSONObject(sIdx) ?: continue
                val svName = sv.str("server_name") ?: "Server ${sIdx + 1}"
                val isDubServer = isDubText(svName) || (!isSubText(svName) && defaultDub)
                val targetMap = if (isDubServer) dubMap else subMap
                val items = sv.optJSONArray("server_data") ?: sv.optJSONArray("items") ?: continue
                for (eIdx in 0 until items.length()) {
                    val ep = items.optJSONObject(eIdx) ?: continue
                    val epName = ep.str("name") ?: "${eIdx + 1}"
                    val m3u8 = normalizeStreamUrl(ep.str("link_m3u8") ?: ep.str("m3u8"), mainOrigin) ?: ""
                    val embed = normalizeStreamUrl(ep.str("link_embed") ?: ep.str("embed"), mainOrigin) ?: ""
                    if (m3u8.isEmpty() && embed.isEmpty()) continue
                    val linkObj = JSONObject().apply {
                        put("server", svName)
                        put("m3u8", m3u8)
                        put("embed", embed)
                    }
                    val epKey = normalizeEpKey(epName)
                    targetMap.getOrPut(epKey) { epName to JSONArray() }.second.put(linkObj)
                    allLinks.put(linkObj)
                }
            }
        }

        val canonicalUrl = "$mainOrigin/phim/$slug"
        val isSingle = isSingleType && subMap.size <= 1 && dubMap.size <= 1
        if (isSingle && allLinks.length() > 0 && (subMap.isEmpty() || dubMap.isEmpty())) {
            return newMovieLoadResponse(title, canonicalUrl, TvType.AnimeMovie, allLinks.toString()) {
                this.posterUrl = poster
                this.backgroundPosterUrl = background
                this.plot = plot
                this.year = year
                this.tags = tags
                this.actors = actors
                applySkipSyncIds(tmdbId ?: 0, imdbId, animeIds)
            }
        }

        val (dubEpisodes, dubMaxRegular) = buildEpisodes(dubMap, seasonHint)
        val (subEpisodes, subMaxRegular) = buildEpisodes(subMap, seasonHint)
        val rawMaxRegular = maxOf(dubMaxRegular, subMaxRegular)
        val actualMaxEp = if (rawMaxRegular > 0) rawMaxRegular else maxOf(
            dubEpisodes.maxOfOrNull { it.episode ?: 0 } ?: 0,
            subEpisodes.maxOfOrNull { it.episode ?: 0 } ?: 0
        )
        val rawStatus = movie.str("status")
        val rawCurrEp = movie.str("episode_current")
        val rawTotalEp = EpisodeProgressHelper.parsePositiveInt(movie.opt("episode_total"))
        val progress = EpisodeProgressHelper.resolve(
            rawStatus = rawStatus,
            rawCurrentText = rawCurrEp,
            rawTotal = rawTotalEp,
            actualMaxEp = actualMaxEp,
            isSingleMovie = false
        )
        progress.shortTag?.let { if (!tags.contains(it)) tags.add(0, it) }

        return newAnimeLoadResponse(title, canonicalUrl, TvType.Anime) {
            this.engName = originName
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = EpisodeProgressHelper.prependProgressToPlot(plot, progress.progressText)
            this.year = year
            this.tags = tags
            this.actors = actors
            this.showStatus = progress.showStatus
            applySkipSyncIds(tmdbId ?: 0, imdbId, animeIds)
            if (dubEpisodes.isNotEmpty()) addEpisodes(DubStatus.Dubbed, dubEpisodes)
            if (subEpisodes.isNotEmpty()) addEpisodes(DubStatus.Subbed, subEpisodes)
        }
    }

    private fun safeResolutionHint(serverName: String, url: String): Int {
        val cleanLabel = EP_LABELED_REGEX.replace(serverName, " ")
        return resolutionFromHint(cleanLabel, url)
    }

    private fun parsePlaylistMaxQuality(playlist: String?): Int {
        if (playlist.isNullOrBlank() || !playlist.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return 0
        var best = 0
        for (m in STREAM_INF_RES_REGEX.findAll(playlist)) {
            val w = m.groupValues[1].toIntOrNull() ?: continue
            val h = m.groupValues[2].toIntOrNull() ?: continue
            val q = when {
                h >= 4000 || w >= 7500 -> 4320
                h >= 2000 || w >= 3800 -> 2160
                h >= 1400 || w >= 2500 -> 1440
                h >= 1000 || w >= 1900 -> 1080
                h >= 700 || w >= 1200 -> 720
                h >= 460 || w >= 800 -> 480
                h >= 340 || w >= 600 -> 360
                else -> 0
            }
            if (q > best) best = q
        }
        return best
    }

    private fun isUsableHlsPlaylist(text: String?): Boolean {
        if (text.isNullOrBlank()) return false
        val trimmed = text.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (!trimmed.startsWith("#EXTM3U", ignoreCase = true)) return false
        if (trimmed.contains("#ENC-AESGCM", ignoreCase = true)) return false
        if (trimmed.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return true
        return trimmed.lineSequence().any { line ->
            val t = line.trim()
            t.isNotEmpty() && !t.startsWith("#")
        }
    }

    private fun sniffBinaryMediaType(buf: ByteArray, len: Int): ExtractorLinkType? {
        if (len < 4) return null
        if (len >= 8 && buf[4] == 'f'.code.toByte() && buf[5] == 't'.code.toByte() &&
            buf[6] == 'y'.code.toByte() && buf[7] == 'p'.code.toByte()
        ) return ExtractorLinkType.VIDEO
        if ((buf[0].toInt() and 0xFF) == 0x1A && (buf[1].toInt() and 0xFF) == 0x45 &&
            (buf[2].toInt() and 0xFF) == 0xDF && (buf[3].toInt() and 0xFF) == 0xA3
        ) return ExtractorLinkType.VIDEO
        if (buf[0] == 'F'.code.toByte() && buf[1] == 'L'.code.toByte() && buf[2] == 'V'.code.toByte()) {
            return ExtractorLinkType.VIDEO
        }
        if (len >= 189 && (buf[0].toInt() and 0xFF) == 0x47 && (buf[188].toInt() and 0xFF) == 0x47) {
            return ExtractorLinkType.VIDEO
        }
        return null
    }

    private data class MediaReadResult(
        val playlistText: String?,
        val detectedType: ExtractorLinkType? = null,
        val isInvalidBody: Boolean = false
    )

    private fun readPlaylistOrSniff(body: ResponseBody, contentType: String): MediaReadResult {
        val isMpegUrl = contentType.contains("mpegurl")
        if (!isMpegUrl) {
            if (contentType.startsWith("video/") || contentType.startsWith("audio/")) {
                return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.VIDEO)
            }
            if (contentType.contains("dash+xml")) {
                return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.DASH)
            }
            if (contentType.startsWith("image/")) {
                return MediaReadResult(playlistText = null, isInvalidBody = true)
            }
        }
        val input = body.byteStream()
        val buffer = ByteArray(16 * 1024)
        var headLen = 0
        while (headLen < 512) {
            val n = input.read(buffer, headLen, buffer.size - headLen)
            if (n < 0) break
            headLen += n
        }
        if (headLen == 0) {
            return MediaReadResult(playlistText = null, isInvalidBody = true)
        }
        if (!isMpegUrl) {
            sniffBinaryMediaType(buffer, headLen)?.let { binType ->
                return MediaReadResult(playlistText = null, detectedType = binType)
            }
        }
        val headText = String(buffer, 0, headLen, Charsets.UTF_8)
        val trimmedHead = headText.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (!trimmedHead.startsWith("#EXTM3U", ignoreCase = true)) {
            if (trimmedHead.contains("<MPD", ignoreCase = true)) {
                return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.DASH)
            }
            return MediaReadResult(playlistText = null, isInvalidBody = true)
        }
        if (body.contentLength() > MAX_PLAYLIST_BYTES.toLong()) {
            return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.M3U8)
        }
        val out = ByteArrayOutputStream(maxOf(headLen, 4096))
        out.write(buffer, 0, headLen)
        var total = headLen
        while (true) {
            val n = input.read(buffer)
            if (n < 0) break
            total += n
            if (total > MAX_PLAYLIST_BYTES) {
                return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.M3U8)
            }
            out.write(buffer, 0, n)
        }
        val fullText = out.toString("UTF-8").trimStart { it.isWhitespace() || it == '\uFEFF' }
        return if (isUsableHlsPlaylist(fullText)) {
            MediaReadResult(playlistText = fullText, detectedType = ExtractorLinkType.M3U8)
        } else {
            MediaReadResult(playlistText = null, isInvalidBody = true)
        }
    }

    private data class ResolvedLink(
        val label: String,
        val streamUrl: String,
        val referer: String,
        val headers: Map<String, String>,
        val type: ExtractorLinkType,
        val qHint: Int,
        val prefetchedPlaylist: String? = null,
        val verifiedAlive: Boolean = false
    )

    private data class StreamcResolution(
        val url: String,
        val prefetchedPlaylist: String?,
        val headers: Map<String, String>,
        val referer: String,
        val type: ExtractorLinkType = ExtractorLinkType.M3U8,
        val verifiedAlive: Boolean = false,
        val probeState: Int = 0
    )

    private data class MediaProbeResponse(
        val code: Int,
        val finalUrl: String,
        val readResult: MediaReadResult?
    )

    private suspend fun probePlaylistForStreamc(
        url: String,
        headers: Map<String, String>
    ): MediaProbeResponse = withContext(Dispatchers.IO) {
        val reqBuilder = Request.Builder().url(url)
        for ((k, v) in headers) {
            if (v.isNotEmpty() && !k.contains('\r') && !k.contains('\n') && !v.contains('\r') && !v.contains('\n')) {
                reqBuilder.header(k, v)
            }
        }
        val call = streamcProbeClient.newCall(reqBuilder.build())
        val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
            if (cause != null) call.cancel()
        }
        try {
            call.execute().use { resp ->
                val finalUrl = resp.request.url.toString()
                val code = resp.code
                if (!resp.isSuccessful) return@use MediaProbeResponse(code, finalUrl, null)
                val body = resp.body ?: return@use MediaProbeResponse(code, finalUrl, MediaReadResult(null, isInvalidBody = true))
                val contentType = body.contentType()?.toString()?.lowercase(Locale.ROOT).orEmpty()
                MediaProbeResponse(code, finalUrl, readPlaylistOrSniff(body, contentType))
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            coroutineContext.ensureActive()
            throw e
        } finally {
            cancelHandle?.dispose()
        }
    }

    private sealed class MediaProbeOutcome {
        data class Valid(val resolution: StreamcResolution) : MediaProbeOutcome()
        data class AuthDenied(val url: String) : MediaProbeOutcome()
        data class Dead(val url: String) : MediaProbeOutcome()
        data class Transient(val resolution: StreamcResolution) : MediaProbeOutcome()
    }

    private fun extractFirstMediaSegmentUrl(playlistText: String, baseUrlStr: String): String? {
        if (playlistText.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return null
        val baseUrl = baseUrlStr.toHttpUrlOrNull() ?: return null
        var mapFallback: String? = null
        var expectSeg = false
        for (rawLine in playlistText.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-MAP", ignoreCase = true) && mapFallback == null) {
                    val uri = MAP_URI_REGEX.find(line)?.groupValues?.getOrNull(1)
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

    private fun extractBestVariantUrl(playlistText: String, baseUrlStr: String): String? {
        if (!playlistText.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return null
        val baseUrl = baseUrlStr.toHttpUrlOrNull() ?: return null
        var bestUrl: String? = null
        var bestArea = -1L
        var bestBw = -1L
        var pendingArea = -1L
        var pendingBw = -1L
        var expectVariant = false
        for (rawLine in playlistText.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    val resMatch = STREAM_INF_RES_REGEX.find(line)
                    val w = resMatch?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                    val h = resMatch?.groupValues?.getOrNull(2)?.toLongOrNull() ?: 0L
                    pendingArea = w * h
                    pendingBw = STREAM_INF_BW_REGEX.find(line)?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                    expectVariant = true
                }
                continue
            }
            if (expectVariant) {
                expectVariant = false
                val resolved = baseUrl.resolve(line)?.toString() ?: continue
                if (bestUrl == null || pendingArea > bestArea || (pendingArea == bestArea && pendingBw > bestBw)) {
                    bestUrl = resolved
                    bestArea = pendingArea
                    bestBw = pendingBw
                }
            }
        }
        return bestUrl
    }

    private suspend fun probeFirstSegment(segUrl: String, headers: Map<String, String>): Int =
        withContext(Dispatchers.IO) {
            val reqBuilder = Request.Builder()
                .url(segUrl)
                .header("Range", "bytes=0-511")
            for ((k, v) in headers) {
                if (v.isNotEmpty() && !k.contains('\r') && !k.contains('\n') && !v.contains('\r') && !v.contains('\n')) {
                    reqBuilder.header(k, v)
                }
            }
            val call = streamcProbeClient.newCall(reqBuilder.build())
            val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
                if (cause != null) call.cancel()
            }
            try {
                call.execute().use { resp ->
                    when (resp.code) {
                        401, 403, 404, 410 -> resp.code
                        400, 405, 416 -> 0
                        in 200..299 -> {
                            val contentType = resp.header("Content-Type")?.lowercase(Locale.ROOT).orEmpty()
                            val stream = resp.body?.byteStream() ?: return@use 404
                            val buf = ByteArray(64)
                            var read = 0
                            while (read < buf.size) {
                                val n = stream.read(buf, read, buf.size - read)
                                if (n <= 0) break
                                read += n
                            }
                            if (read <= 0) return@use 404
                            val isTextLike = contentType.contains("text/html") ||
                                contentType.contains("application/json") ||
                                contentType.contains("text/plain") ||
                                contentType.contains("xml")
                            if (isTextLike) {
                                val head = String(buf, 0, read, Charsets.UTF_8).trimStart()
                                if (contentType.contains("text/html") || head.startsWith("<") || head.startsWith("{")) {
                                    return@use 403
                                }
                            }
                            0
                        }
                        else -> 0
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                coroutineContext.ensureActive()
                0 // Do not falsely demote slow CDNs on segment read timeout
            } finally {
                cancelHandle?.dispose()
            }
        }

    private fun withPreservedExtraHeaders(
        base: Map<String, String>,
        primary: Map<String, String>
    ): Map<String, String> {
        var merged: LinkedHashMap<String, String>? = null
        for ((k, v) in primary) {
            val cleanKey = k.trim()
            if (cleanKey.isEmpty() || v.isBlank()) continue
            if (cleanKey.equals("User-Agent", ignoreCase = true) ||
                cleanKey.equals("Referer", ignoreCase = true) ||
                cleanKey.equals("Origin", ignoreCase = true)
            ) continue
            if (merged == null) {
                merged = LinkedHashMap<String, String>(base.size + 2).apply { putAll(base) }
            }
            merged[cleanKey] = v
        }
        return merged ?: base
    }

    private suspend fun probeMediaCandidate(
        candidateUrl: String,
        primaryReferer: String,
        primaryHeaders: Map<String, String>,
        fallbackOrigin: String,
        tryOwnOriginOnAuthFail: Boolean
    ): MediaProbeOutcome {
        val initialType = detectLinkType(candidateUrl)
        if (initialType != ExtractorLinkType.M3U8) {
            return MediaProbeOutcome.Valid(
                StreamcResolution(candidateUrl, null, primaryHeaders, primaryReferer, type = initialType, verifiedAlive = true)
            )
        }
        val attempts = ArrayList<Pair<String, Map<String, String>>>(3)
        attempts.add(primaryReferer to primaryHeaders)
        val bareHeaders = withPreservedExtraHeaders(mapOf("User-Agent" to CHROME_UA), primaryHeaders)
        if (attempts.none { it.second == bareHeaders }) {
            attempts.add("" to bareHeaders)
        }
        if (tryOwnOriginOnAuthFail) {
            val ownOrigin = originOf(candidateUrl)
            val ownRef = "$ownOrigin/"
            val ownHeaders = withPreservedExtraHeaders(
                mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to ownRef,
                    "Origin" to ownOrigin
                ),
                primaryHeaders
            )
            if (attempts.none { it.second == ownHeaders }) {
                attempts.add(ownRef to ownHeaders)
            }
        }

        var lastCode = 0
        var lastRead: MediaReadResult? = null
        var sawAuthFail = false
        for ((idx, attempt) in attempts.withIndex()) {
            val (reqRef, reqHdr) = attempt
            val resp = try {
                probePlaylistForStreamc(candidateUrl, reqHdr)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                if (idx == 0) {
                    return MediaProbeOutcome.Transient(
                        StreamcResolution(candidateUrl, null, primaryHeaders, primaryReferer, type = initialType, verifiedAlive = false)
                    )
                }
                continue
            }

            lastCode = resp.code
            lastRead = resp.readResult
            if (resp.code in 200..299) {
                val read = resp.readResult
                val safeFinal = normalizeStreamUrl(resp.finalUrl, fallbackOrigin) ?: candidateUrl
                if (read != null && read.detectedType != null) {
                    val playlist = if (read.detectedType == ExtractorLinkType.M3U8) read.playlistText else null
                    if (playlist != null) {
                        var firstSeg = extractFirstMediaSegmentUrl(playlist, safeFinal)
                        if (firstSeg == null && playlist.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
                            val variantUrl = extractBestVariantUrl(playlist, safeFinal)
                            if (variantUrl != null) {
                                val varResp = try {
                                    probePlaylistForStreamc(variantUrl, reqHdr)
                                } catch (e: CancellationException) {
                                    throw e
                                } catch (_: Exception) {
                                    return MediaProbeOutcome.Transient(
                                        StreamcResolution(safeFinal, playlist, reqHdr, reqRef, type = read.detectedType, verifiedAlive = false)
                                    )
                                }
                                if (varResp.code == 401 || varResp.code == 403) {
                                    sawAuthFail = true
                                    lastCode = varResp.code
                                    continue
                                }
                                if (varResp.code == 404 || varResp.code == 410) {
                                    lastCode = varResp.code
                                    if (!sawAuthFail) {
                                        return MediaProbeOutcome.Dead(candidateUrl)
                                    }
                                    continue
                                }
                                if (varResp.code !in 200..299) {
                                    return MediaProbeOutcome.Transient(
                                        StreamcResolution(safeFinal, playlist, reqHdr, reqRef, type = read.detectedType, verifiedAlive = false)
                                    )
                                }
                                val varRead = varResp.readResult
                                if (varRead == null || varRead.detectedType == null) {
                                    lastRead = varRead
                                    if (sawAuthFail || idx < attempts.lastIndex) {
                                        continue
                                    }
                                    return MediaProbeOutcome.Dead(candidateUrl)
                                }
                                val varPlaylist = varRead.playlistText
                                if (varPlaylist != null) {
                                    val varFinal = normalizeStreamUrl(varResp.finalUrl, fallbackOrigin) ?: variantUrl
                                    firstSeg = extractFirstMediaSegmentUrl(varPlaylist, varFinal)
                                }
                            }
                        }
                        if (firstSeg != null) {
                            val segCode = probeFirstSegment(firstSeg, reqHdr)
                            if (segCode == 401 || segCode == 403) {
                                sawAuthFail = true
                                lastCode = segCode
                                continue
                            }
                            if (segCode == 404 || segCode == 410) {
                                lastCode = segCode
                                if (!sawAuthFail) {
                                    return MediaProbeOutcome.Dead(candidateUrl)
                                }
                                continue
                            }
                        }
                    }
                    return MediaProbeOutcome.Valid(
                        StreamcResolution(
                            url = safeFinal,
                            prefetchedPlaylist = playlist,
                            headers = reqHdr,
                            referer = reqRef,
                            type = read.detectedType,
                            verifiedAlive = true
                        )
                    )
                }
                if (sawAuthFail || (read?.isInvalidBody == true && idx < attempts.lastIndex)) {
                    continue
                }
                return MediaProbeOutcome.Dead(candidateUrl)
            }
            if (resp.code == 401 || resp.code == 403) {
                sawAuthFail = true
                continue
            }
            break
        }

        return when {
            sawAuthFail || lastCode == 401 || lastCode == 403 ->
                MediaProbeOutcome.AuthDenied(candidateUrl)
            lastCode == 404 || lastCode == 410 || lastRead?.isInvalidBody == true ->
                MediaProbeOutcome.Dead(candidateUrl)
            else ->
                MediaProbeOutcome.Transient(
                    StreamcResolution(candidateUrl, null, primaryHeaders, primaryReferer, type = initialType, verifiedAlive = false)
                )
        }
    }

    private suspend fun probePrefetchedPlaylist(
        url: String,
        referer: String,
        headers: Map<String, String>,
        playlist: String,
        fallbackOrigin: String
    ): MediaProbeOutcome {
        val firstSeg = extractFirstMediaSegmentUrl(playlist, url)
        if (firstSeg != null) {
            return when (probeFirstSegment(firstSeg, headers)) {
                401, 403 -> MediaProbeOutcome.AuthDenied(url)
                404, 410 -> MediaProbeOutcome.Dead(url)
                else -> MediaProbeOutcome.Valid(
                    StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = true)
                )
            }
        }
        val variantUrl = extractBestVariantUrl(playlist, url)
        if (variantUrl != null) {
            val varResp = try {
                probePlaylistForStreamc(variantUrl, headers)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                return MediaProbeOutcome.Transient(
                    StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = false)
                )
            }
            when (varResp.code) {
                401, 403 -> return MediaProbeOutcome.AuthDenied(url)
                404, 410 -> return MediaProbeOutcome.Dead(url)
                !in 200..299 -> return MediaProbeOutcome.Transient(
                    StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = false)
                )
            }
            val varRead = varResp.readResult
            if (varRead == null || varRead.detectedType == null) {
                return MediaProbeOutcome.Dead(url)
            }
            val varPl = if (varRead.detectedType == ExtractorLinkType.M3U8) varRead.playlistText else null
            if (varPl != null) {
                val safeVarFinal = normalizeStreamUrl(varResp.finalUrl, fallbackOrigin) ?: variantUrl
                val varFirstSeg = extractFirstMediaSegmentUrl(varPl, safeVarFinal)
                if (varFirstSeg != null) {
                    return when (probeFirstSegment(varFirstSeg, headers)) {
                        401, 403 -> MediaProbeOutcome.AuthDenied(url)
                        404, 410 -> MediaProbeOutcome.Dead(url)
                        else -> MediaProbeOutcome.Valid(
                            StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = true)
                        )
                    }
                }
            }
        }
        return MediaProbeOutcome.Valid(
            StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = true)
        )
    }

    private suspend fun resolveStreamcWithRetry(embed: String): StreamcResolution? {
        val embedOrigin = originOf(embed)
        val embedHeaders = mapOf(
            "User-Agent" to CHROME_UA,
            "Referer" to embed,
            "Origin" to embedOrigin
        )
        val wasCached = StreamcDecryptor.isCached(embed)
        val firstResolved = try {
            StreamcDecryptor.resolvePlaylist(http, embed, mainUrl)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            null
        } ?: return null
        val first = normalizeStreamUrl(firstResolved.url, embedOrigin) ?: return null
        val firstHeaders = firstResolved.headers.ifEmpty { embedHeaders }
        val firstReferer = headerIgnoreCase(firstHeaders, "Referer") ?: embed
        val firstPlaylist = firstResolved.playlistText?.takeIf { isUsableHlsPlaylist(it) }
        val firstProbe = if (firstPlaylist != null) {
            probePrefetchedPlaylist(first, firstReferer, firstHeaders, firstPlaylist, embedOrigin)
        } else {
            probeMediaCandidate(first, firstReferer, firstHeaders, embedOrigin, tryOwnOriginOnAuthFail = true)
        }
        when (firstProbe) {
            is MediaProbeOutcome.Valid -> return firstProbe.resolution
            is MediaProbeOutcome.Transient -> return firstProbe.resolution
            is MediaProbeOutcome.AuthDenied, is MediaProbeOutcome.Dead -> {
                val firstState = if (firstProbe is MediaProbeOutcome.AuthDenied) 1 else 2
                // Chỉ invalidate và chạy lại nếu URL đầu lấy từ cache cũ; tránh mở lại WebView 2 lần cho link vừa lấy
                if (!wasCached) {
                    if (firstState == 2) StreamcDecryptor.invalidate(embed)
                    return StreamcResolution(first, null, firstHeaders, firstReferer, type = detectLinkType(first), verifiedAlive = false, probeState = firstState)
                }
                StreamcDecryptor.invalidate(embed)
                val refreshedResolved = try {
                    StreamcDecryptor.resolvePlaylist(http, embed, mainUrl)
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    null
                }
                val refreshed = normalizeStreamUrl(refreshedResolved?.url, embedOrigin)
                if (refreshed == null || refreshed == first) {
                    if (firstState == 2 && refreshed == first) StreamcDecryptor.invalidate(embed)
                    return StreamcResolution(first, null, firstHeaders, firstReferer, type = detectLinkType(first), verifiedAlive = false, probeState = firstState)
                }
                val refreshedHeaders = refreshedResolved?.headers?.takeIf { it.isNotEmpty() } ?: embedHeaders
                val refreshedReferer = headerIgnoreCase(refreshedHeaders, "Referer") ?: embed
                val refreshedPlaylist = refreshedResolved?.playlistText?.takeIf { isUsableHlsPlaylist(it) }
                val secondProbe = if (refreshedPlaylist != null) {
                    probePrefetchedPlaylist(refreshed, refreshedReferer, refreshedHeaders, refreshedPlaylist, embedOrigin)
                } else {
                    probeMediaCandidate(refreshed, refreshedReferer, refreshedHeaders, embedOrigin, tryOwnOriginOnAuthFail = true)
                }
                return when (secondProbe) {
                    is MediaProbeOutcome.Valid -> secondProbe.resolution
                    is MediaProbeOutcome.Transient -> secondProbe.resolution
                    is MediaProbeOutcome.AuthDenied -> StreamcResolution(refreshed, null, refreshedHeaders, refreshedReferer, type = detectLinkType(refreshed), verifiedAlive = false, probeState = 1)
                    is MediaProbeOutcome.Dead -> {
                        StreamcDecryptor.invalidate(embed)
                        StreamcResolution(refreshed, null, refreshedHeaders, refreshedReferer, type = detectLinkType(refreshed), verifiedAlive = false, probeState = 2)
                    }
                }
            }
        }
    }

    private fun putEmbedIfAbsent(map: LinkedHashMap<String, String>, url: String, serverName: String) {
        if (!map.containsKey(url)) {
            map[url] = serverName
        }
    }

    private fun selectEmbedsForExtractor(embedOnly: Map<String, String>, limit: Int): List<String> {
        if (embedOnly.size <= 1 || limit <= 0) return embedOnly.keys.take(limit)
        val sorted = embedOnly.entries.sortedByDescending { (url, srv) ->
            resolutionSortRank(safeResolutionHint(srv, url))
        }
        val byHost = LinkedHashMap<String, ArrayDeque<String>>()
        for ((url, _) in sorted) {
            val host = url.toHttpUrlOrNull()?.host?.lowercase(Locale.ROOT) ?: url
            val queue = byHost[host] ?: ArrayDeque<String>().also { byHost[host] = it }
            queue.addLast(url)
        }
        val result = ArrayList<String>(minOf(limit, embedOnly.size))
        while (result.size < limit && byHost.isNotEmpty()) {
            val iter = byHost.entries.iterator()
            while (iter.hasNext() && result.size < limit) {
                val queue = iter.next().value
                if (queue.isNotEmpty()) {
                    result.add(queue.removeFirst())
                }
                if (queue.isEmpty()) {
                    iter.remove()
                }
            }
        }
        return result
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val trimmedData = data.removePrefix("\uFEFF").trim()
        if (trimmedData.isEmpty()) return false
        val arr = try {
            if (trimmedData.startsWith("{")) {
                JSONArray().put(JSONObject(trimmedData))
            } else {
                JSONArray(trimmedData)
            }
        } catch (_: Exception) {
            return false
        }

        val rawDirectLinks = ArrayList<ResolvedLink>()
        val pendingStreamc = LinkedHashMap<String, String>() // streamcUrl -> serverName
        val embedOnly = LinkedHashMap<String, String>() // embedUrl -> serverName
        val items = (0 until arr.length()).mapNotNull { arr.optJSONObject(it) }
        if (items.isEmpty()) return false
        val mainOrigin = mainUrl.trimEnd('/')

        for ((i, obj) in items.withIndex()) {
            val serverName = obj.str("server") ?: "Server ${i + 1}"
            val m3u8 = normalizeStreamUrl(obj.str("m3u8") ?: obj.str("link_m3u8"), mainOrigin)
            val embed = normalizeStreamUrl(obj.str("embed") ?: obj.str("link_embed"), mainOrigin)

            if (m3u8 != null && !isLikelyStreamcEmbed(m3u8)) {
                val isStreamcMedia = m3u8.contains("streamc", ignoreCase = true)
                val streamcEmbed = embed?.takeIf { isStreamcMedia }
                val playerOrigin = when {
                    streamcEmbed != null -> originOf(streamcEmbed)
                    isStreamcMedia -> originOf(m3u8)
                    embed != null -> originOf(embed)
                    else -> mainOrigin
                }
                val reqReferer = streamcEmbed ?: "$playerOrigin/"
                val reqHeaders = mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to reqReferer,
                    "Origin" to playerOrigin
                )
                rawDirectLinks.add(
                    ResolvedLink(
                        label = "$name • $serverName",
                        streamUrl = m3u8,
                        referer = reqReferer,
                        headers = reqHeaders,
                        type = detectLinkType(m3u8),
                        qHint = safeResolutionHint(serverName, m3u8)
                    )
                )
                if (embed != null && !embed.contains("secure-play/media4k", ignoreCase = true)) {
                    if (isLikelyStreamcEmbed(embed)) {
                        putEmbedIfAbsent(pendingStreamc, embed, serverName)
                    } else {
                        val directFromEmbed = extractDirectUrlFromEmbed(embed)
                        if (directFromEmbed != null) {
                            if (directFromEmbed != m3u8) {
                                val embedOrigin = originOf(embed)
                                rawDirectLinks.add(
                                    ResolvedLink(
                                        label = "$name • $serverName",
                                        streamUrl = directFromEmbed,
                                        referer = embed,
                                        headers = mapOf(
                                            "User-Agent" to CHROME_UA,
                                            "Referer" to embed,
                                            "Origin" to embedOrigin
                                        ),
                                        type = detectLinkType(directFromEmbed),
                                        qHint = safeResolutionHint(serverName, directFromEmbed)
                                    )
                                )
                            }
                        } else {
                            putEmbedIfAbsent(embedOnly, embed, serverName)
                        }
                    }
                }
            } else {
                if (m3u8 != null && isLikelyStreamcEmbed(m3u8)) {
                    putEmbedIfAbsent(pendingStreamc, m3u8, serverName)
                }
                if (embed != null && embed != m3u8) {
                    if (isLikelyStreamcEmbed(embed)) {
                        putEmbedIfAbsent(pendingStreamc, embed, serverName)
                    } else {
                        val directFromEmbed = extractDirectUrlFromEmbed(embed)
                        if (directFromEmbed != null) {
                            val embedOrigin = originOf(embed)
                            rawDirectLinks.add(
                                ResolvedLink(
                                    label = "$name • $serverName",
                                    streamUrl = directFromEmbed,
                                    referer = embed,
                                    headers = mapOf(
                                        "User-Agent" to CHROME_UA,
                                        "Referer" to embed,
                                        "Origin" to embedOrigin
                                    ),
                                    type = detectLinkType(directFromEmbed),
                                    qHint = safeResolutionHint(serverName, directFromEmbed)
                                )
                            )
                        } else {
                            putEmbedIfAbsent(embedOnly, embed, serverName)
                        }
                    }
                }
            }
        }

        // Deduplicate and sort direct links before bounded probing so top candidates are verified first
        val uniqueDirect = ArrayList<ResolvedLink>(rawDirectLinks.size)
        val seenRawDirect = HashSet<String>(rawDirectLinks.size)
        for (link in rawDirectLinks.sortedByDescending { resolutionSortRank(it.qHint) }) {
            if (seenRawDirect.add(link.streamUrl)) uniqueDirect.add(link)
        }

        val verifiedLinks = ArrayList<ResolvedLink>(uniqueDirect.size)
        val authDeniedDirect = ArrayList<ResolvedLink>()
        val deadLastResort = ArrayList<ResolvedLink>()
        val toProbe = uniqueDirect.take(MAX_DIRECT_PROBES)
        val unprobedTail = if (uniqueDirect.size > MAX_DIRECT_PROBES) uniqueDirect.drop(MAX_DIRECT_PROBES) else emptyList()

        if (toProbe.isNotEmpty()) {
            val probeSem = Semaphore(MAX_DIRECT_PROBE_CONCURRENCY)
            val probeResults = toProbe.amap { candidate ->
                probeSem.withPermit {
                    candidate to probeMediaCandidate(
                        candidateUrl = candidate.streamUrl,
                        primaryReferer = candidate.referer,
                        primaryHeaders = candidate.headers,
                        fallbackOrigin = originOf(candidate.streamUrl),
                        tryOwnOriginOnAuthFail = true
                    )
                }
            }
            for ((candidate, outcome) in probeResults) {
                when (outcome) {
                    is MediaProbeOutcome.Valid -> {
                        val res = outcome.resolution
                        val parsedPlaylistQ = parsePlaylistMaxQuality(res.prefetchedPlaylist)
                        val effQ = if (parsedPlaylistQ > 0) parsedPlaylistQ else candidate.qHint
                        verifiedLinks.add(
                            candidate.copy(
                                streamUrl = res.url,
                                referer = res.referer,
                                headers = res.headers,
                                type = res.type,
                                qHint = effQ,
                                prefetchedPlaylist = res.prefetchedPlaylist,
                                verifiedAlive = true
                            )
                        )
                    }
                    is MediaProbeOutcome.Transient -> {
                        val res = outcome.resolution
                        val parsedPlaylistQ = parsePlaylistMaxQuality(res.prefetchedPlaylist)
                        val effQ = if (parsedPlaylistQ > 0) parsedPlaylistQ else candidate.qHint
                        verifiedLinks.add(
                            candidate.copy(
                                streamUrl = res.url,
                                referer = res.referer,
                                headers = res.headers,
                                type = res.type,
                                qHint = effQ,
                                prefetchedPlaylist = res.prefetchedPlaylist,
                                verifiedAlive = false
                            )
                        )
                    }
                    is MediaProbeOutcome.AuthDenied -> {
                        authDeniedDirect.add(candidate)
                    }
                    is MediaProbeOutcome.Dead -> {
                        deadLastResort.add(candidate.copy(verifiedAlive = false))
                    }
                }
            }
        }
        verifiedLinks.addAll(unprobedTail)

        // Only let verified-alive direct links suppress StreamC decryption
        val bestVerifiedDirectQHint = verifiedLinks
            .filter { it.verifiedAlive }
            .maxOfOrNull { it.qHint } ?: 0
        val streamcEmbeds = (when {
            bestVerifiedDirectQHint >= 2160 -> emptyList()
            bestVerifiedDirectQHint >= 1080 -> pendingStreamc.entries.filter { (url, srv) ->
                safeResolutionHint(srv, url) > bestVerifiedDirectQHint
            }
            else -> pendingStreamc.entries.toList()
        }).sortedByDescending { (url, srv) -> resolutionSortRank(safeResolutionHint(srv, url)) }

        if (streamcEmbeds.isNotEmpty()) {
            val streamcSem = Semaphore(MAX_STREAMC_CONCURRENCY)
            val streamcResolved = streamcEmbeds
                .amap { (embedUrl, srvName) ->
                    streamcSem.withPermit {
                        val res = resolveStreamcWithRetry(embedUrl) ?: return@withPermit null
                        val parsedPlaylistQ = parsePlaylistMaxQuality(res.prefetchedPlaylist)
                        val effQ = if (parsedPlaylistQ > 0) parsedPlaylistQ else safeResolutionHint(srvName, res.url)
                        res.probeState to ResolvedLink(
                            label = "$name • ${srvName.ifBlank { "StreamC" }}",
                            streamUrl = res.url,
                            referer = res.referer,
                            headers = res.headers,
                            type = res.type,
                            qHint = effQ,
                            prefetchedPlaylist = res.prefetchedPlaylist,
                            verifiedAlive = res.verifiedAlive
                        )
                    }
                }
                .filterNotNull()
            for ((state, link) in streamcResolved) {
                when (state) {
                    1 -> authDeniedDirect.add(link)
                    2 -> deadLastResort.add(link)
                    else -> verifiedLinks.add(link)
                }
            }
        }

        val sortedLinks = verifiedLinks.sortedWith(
            compareByDescending<ResolvedLink> { if (it.verifiedAlive) 1 else 0 }
                .thenByDescending { resolutionSortRank(it.qHint) }
                .thenByDescending { if (it.prefetchedPlaylist != null) 1 else 0 }
        )
        val seenUrls = HashSet<String>(sortedLinks.size)
        val dedupedLinks = ArrayList<ResolvedLink>(sortedLinks.size)
        for (link in sortedLinks) {
            if (seenUrls.add(link.streamUrl)) {
                dedupedLinks.add(link)
            }
        }

        // Only pair a distinct M3U8 mirror when resolution and exact long path+query match
        val topLink = dedupedLinks.firstOrNull()
        val topMirrorKey = topLink
            ?.takeIf { it.type == ExtractorLinkType.M3U8 }
            ?.let { mirrorPairKey(it.streamUrl, it.qHint) }
        val topFallback = if (topLink != null && topMirrorKey != null) {
            dedupedLinks.drop(1).firstOrNull { candidate ->
                candidate.type == ExtractorLinkType.M3U8 &&
                    candidate.streamUrl != topLink.streamUrl &&
                    isDubText(candidate.label) == isDubText(topLink.label) &&
                    (!topLink.verifiedAlive || candidate.verifiedAlive) &&
                    mirrorPairKey(candidate.streamUrl, candidate.qHint) == topMirrorKey
            }
        } else {
            null
        }

        val callbackLock = Any()
        val emittedAny = AtomicBoolean(false)
        val safeCallback: (ExtractorLink) -> Unit = { link ->
            emittedAny.set(true)
            synchronized(callbackLock) { callback(link) }
        }
        val safeSubtitleCallback: (SubtitleFile) -> Unit = { sub ->
            synchronized(callbackLock) { subtitleCallback(sub) }
        }

        var found = false
        var prewarmed = false
        var hasVerifiedHighRes = false
        for (resolved in dedupedLinks) {
            val isM3u8 = resolved.type == ExtractorLinkType.M3U8
            val shouldPrewarm = !isCasting && isM3u8 && !prewarmed
            if (shouldPrewarm) prewarmed = true
            val isTopPaired = resolved === topLink && topFallback != null
            val playUrl = if (isCasting || !isM3u8) {
                resolved.streamUrl
            } else {
                HlsStreamProxy.wrapM3u8(
                    upstreamUrl = resolved.streamUrl,
                    headers = resolved.headers,
                    baseClient = optimizedClient,
                    prewarm = shouldPrewarm,
                    prefetchedPlaylist = resolved.prefetchedPlaylist,
                    fallbackUrl = if (isTopPaired) topFallback?.streamUrl else null,
                    fallbackHeaders = if (isTopPaired) topFallback?.headers else null,
                    prefetchedFallbackPlaylist = if (isTopPaired) topFallback?.prefetchedPlaylist else null
                )
            }
            val isDirect = playUrl == resolved.streamUrl
            safeCallback(
                newExtractorLink(
                    source = name,
                    name = resolved.label,
                    url = playUrl,
                    type = resolved.type
                ) {
                    this.referer = if (isDirect) resolved.referer else ""
                    this.quality = qualityFromHint(resolved.qHint)
                    this.headers = if (isDirect) resolved.headers else emptyMap()
                }
            )
            found = true
            if (resolved.verifiedAlive && resolved.qHint >= 1080) hasVerifiedHighRes = true
        }
        val nonStreamcEmbeds = selectEmbedsForExtractor(
            embedOnly.filterKeys { !isLikelyStreamcEmbed(it) },
            if (found) MAX_EXTRACTOR_CONCURRENCY else MAX_EXTRACTOR_CALLS
        )
        if (!hasVerifiedHighRes && nonStreamcEmbeds.isNotEmpty()) {
            val extTimeout = if (found) 3_000L else 6_000L
            val extSem = Semaphore(MAX_EXTRACTOR_CONCURRENCY)
            val extResults = nonStreamcEmbeds.amap { embedUrl ->
                extSem.withPermit {
                    try {
                        withTimeoutOrNull(extTimeout) {
                            loadExtractor(embedUrl, "$mainOrigin/", safeSubtitleCallback, safeCallback)
                        } ?: false
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Exception) {
                        false
                    }
                }
            }
            if (extResults.any { it }) found = true
        }

        // Last resort 1: if zero working/transient/extractor links succeeded, emit 401/403 links
        if (!found && !emittedAny.get() && authDeniedDirect.isNotEmpty()) {
            for (resolved in authDeniedDirect.sortedByDescending { resolutionSortRank(it.qHint) }.distinctBy { it.streamUrl }) {
                val isM3u8 = resolved.type == ExtractorLinkType.M3U8
                val playUrl = if (isCasting || !isM3u8) {
                    resolved.streamUrl
                } else {
                    HlsStreamProxy.wrapM3u8(
                        upstreamUrl = resolved.streamUrl,
                        headers = resolved.headers,
                        baseClient = optimizedClient,
                        prewarm = false
                    )
                }
                val isDirect = playUrl == resolved.streamUrl
                safeCallback(
                    newExtractorLink(
                        source = name,
                        name = resolved.label,
                        url = playUrl,
                        type = resolved.type
                    ) {
                        this.referer = if (isDirect) resolved.referer else ""
                        this.quality = qualityFromHint(resolved.qHint)
                        this.headers = if (isDirect) resolved.headers else emptyMap()
                    }
                )
                found = true
            }
        }

        // Last resort 2: emit probed-dead candidates if still empty (e.g. geo/TLS-blocked OkHttp probe while player may succeed)
        if (!found && !emittedAny.get() && deadLastResort.isNotEmpty()) {
            for (resolved in deadLastResort.sortedByDescending { resolutionSortRank(it.qHint) }.distinctBy { it.streamUrl }) {
                val isM3u8 = resolved.type == ExtractorLinkType.M3U8
                val playUrl = if (isCasting || !isM3u8) {
                    resolved.streamUrl
                } else {
                    HlsStreamProxy.wrapM3u8(
                        upstreamUrl = resolved.streamUrl,
                        headers = resolved.headers,
                        baseClient = optimizedClient,
                        prewarm = false
                    )
                }
                val isDirect = playUrl == resolved.streamUrl
                safeCallback(
                    newExtractorLink(
                        source = name,
                        name = resolved.label,
                        url = playUrl,
                        type = resolved.type
                    ) {
                        this.referer = if (isDirect) resolved.referer else ""
                        this.quality = qualityFromHint(resolved.qHint)
                        this.headers = if (isDirect) resolved.headers else emptyMap()
                    }
                )
                found = true
            }
        }
        return found || emittedAny.get()
    }
}
