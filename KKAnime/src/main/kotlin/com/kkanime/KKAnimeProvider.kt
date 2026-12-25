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
import java.util.concurrent.TimeUnit

class KKAnimeProvider : MainAPI() {

    companion object {
        private const val DEFAULT_CDN_IMAGE = "https://phimimg.com"
        private const val MAX_PAGINATION_PAGES = 1500
        private const val MAX_API_BYTES = 4 * 1024 * 1024
        private const val MAX_NOT_FOUND_BYTES = 64 * 1024
        private const val MAX_PLAYLIST_BYTES = 2 * 1024 * 1024
        private const val MAX_STREAMC_CONCURRENCY = 4
        private const val MAX_EXTRACTOR_CONCURRENCY = 4
        private const val MAX_EXTRACTOR_CALLS = 8

        private val SEASON_PATTERNS = listOf(
            Regex("""(?:phần|phan|mùa|mua|season|series)\s*(\d+)""", RegexOption.IGNORE_CASE),
            Regex("""(?:^|\s)S0?(\d{1,2})(?:\s|$)""")
        )
        private val EP_PREFIX_REGEX = Regex("""^(?:tập|tap|ep|episode)\s*""", RegexOption.IGNORE_CASE)
        private val EP_LABELED_REGEX = Regex("""(?:tập|tap|ep|episode)\s*(\d+)""", RegexOption.IGNORE_CASE)
        private val EP_LEADING_REGEX = Regex("""^(\d+)\b(?!\s*(?:k|p|fps|hz|bit|mb|gb|phút|phut|min)\b)""", RegexOption.IGNORE_CASE)
        private val EMBED_DIRECT_PARAMS = listOf("url", "file", "src", "link", "m3u8")
        private val MEDIA_EXTENSIONS = listOf(".m3u8", ".mp4", ".mkv", ".webm", ".mpd")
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
            .connectTimeout(6, TimeUnit.SECONDS)
            .readTimeout(8, TimeUnit.SECONDS)
            .callTimeout(8, TimeUnit.SECONDS)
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
        val safeBase = cdnBase.trim()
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
        val lower = text.lowercase()
        return dubKeywords.any { lower.contains(it) }
    }

    private fun isSubText(text: String): Boolean {
        val lower = text.lowercase()
        return subKeywords.any { lower.contains(it) }
    }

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
        val defaultPort = if (httpUrl.scheme.equals("https", ignoreCase = true)) 443 else 80
        val portSuffix = if (httpUrl.port != defaultPort) ":${httpUrl.port}" else ""
        return "${httpUrl.scheme}://${httpUrl.host}$portSuffix"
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
        val path = url.substringBefore('?').substringBefore('#').lowercase()
        return when {
            path.endsWith(".mpd") -> ExtractorLinkType.DASH
            path.endsWith(".mp4") || path.endsWith(".mkv") || path.endsWith(".webm") -> ExtractorLinkType.VIDEO
            else -> ExtractorLinkType.M3U8
        }
    }

    private fun isLikelyStreamcEmbed(url: String): Boolean {
        val parsed = url.toHttpUrlOrNull() ?: return false
        val host = parsed.host.lowercase()
        val path = parsed.encodedPath.lowercase()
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
            val path = normalized.substringBefore('?').substringBefore('#').lowercase()
            if (MEDIA_EXTENSIONS.any { path.endsWith(it) }) return normalized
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

    private fun parseEpisodeNumber(rawName: String): Int? {
        val clean = rawName.trim()
        if (clean.isEmpty()) return null
        if (clean.all { it.isDigit() }) return clean.toIntOrNull()?.takeIf { it > 0 }
        val labeled = EP_LABELED_REGEX.find(clean)?.groupValues?.getOrNull(1)?.toIntOrNull()
        if (labeled != null && labeled > 0) return labeled
        val leading = EP_LEADING_REGEX.find(clean)?.groupValues?.getOrNull(1)?.toIntOrNull()
        return leading?.takeIf { it > 0 }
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
                    val retrySec = resp.header("Retry-After")?.trim()?.toLongOrNull()
                    val delayMs = if (retrySec != null && retrySec > 0L) {
                        (retrySec * 1000L).coerceIn(300L, 2_000L)
                    } else {
                        600L
                    }
                    return@use ApiFetchResult.RateLimited(delayMs)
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
                if (reqHttpUrl != null &&
                    !finalHttpUrl.host.equals(reqHttpUrl.host, ignoreCase = true) &&
                    finalHttpUrl.encodedPath.equals(reqHttpUrl.encodedPath, ignoreCase = true) &&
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

    private fun normalizeEpKey(rawName: String): String {
        val trimmed = rawName.trim()
        if (trimmed.equals("Full", ignoreCase = true)) return "full"
        val stripped = EP_PREFIX_REGEX.replace(trimmed, "").trim()
        if (stripped.equals("Full", ignoreCase = true)) return "full"
        if (stripped.isNotEmpty() && stripped.all { it.isDigit() }) {
            return (stripped.toIntOrNull() ?: stripped).toString()
        }
        return (stripped.ifEmpty { trimmed }).lowercase()
    }

    private fun buildEpisodes(map: Map<String, Pair<String, JSONArray>>, seasonHint: Int): List<Episode> {
        val parsed = ArrayList<Triple<String, Int?, JSONArray>>(map.size)
        val usedNums = HashSet<Int>()
        for ((_, entry) in map) {
            val (rawName, links) = entry
            val epName = rawName.trim()
            val epNum = parseEpisodeNumber(epName)
            if (epNum != null) usedNums.add(epNum)
            parsed.add(Triple(epName, epNum, links))
        }
        var nextFallback = (usedNums.maxOrNull() ?: 0) + 1
        val eps = ArrayList<Episode>(parsed.size)
        for ((idx, triple) in parsed.withIndex()) {
            val (epName, explicitNum, links) = triple
            val label = when {
                epName.isEmpty() -> "Tập ${idx + 1}"
                epName.equals("Full", ignoreCase = true) -> "Full"
                epName.all { it.isDigit() } -> "Tập $epName"
                else -> epName
            }
            val assignedNum = when {
                explicitNum != null -> explicitNum
                epName.equals("Full", ignoreCase = true) && usedNums.add(1) -> 1
                else -> nextFallback++
            }
            eps.add(
                newEpisode(links.toString()) {
                    this.name = label
                    this.episode = assignedNum
                    this.season = seasonHint
                }
            )
        }
        return eps.sortedBy { it.episode ?: Int.MAX_VALUE }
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
                val a = actorArr.optJSONObject(i)?.str("name") ?: actorArr.optString(i).trim()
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

        val dubEpisodes = buildEpisodes(dubMap, seasonHint)
        val subEpisodes = buildEpisodes(subMap, seasonHint)
        val actualMaxEp = maxOf(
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

    private data class ResolvedLink(
        val label: String,
        val streamUrl: String,
        val referer: String,
        val headers: Map<String, String>,
        val type: ExtractorLinkType,
        val qHint: Int,
        val prefetchedPlaylist: String? = null
    )

    private data class StreamcResolution(
        val url: String,
        val prefetchedPlaylist: String?,
        val headers: Map<String, String>,
        val referer: String
    )

    private suspend fun probePlaylistForStreamc(
        url: String,
        headers: Map<String, String>
    ): Triple<Int, String?, String> = withContext(Dispatchers.IO) {
        val reqBuilder = Request.Builder().url(url)
        for ((k, v) in headers) {
            if (v.isNotEmpty()) reqBuilder.header(k, v)
        }
        val call = streamcProbeClient.newCall(reqBuilder.build())
        val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
            if (cause != null) call.cancel()
        }
        try {
            call.execute().use { resp ->
                val finalUrl = resp.request.url.toString()
                val code = resp.code
                if (!resp.isSuccessful) return@use Triple(code, null, finalUrl)
                val body = resp.body ?: return@use Triple(code, null, finalUrl)
                val contentType = body.contentType()?.toString()?.lowercase().orEmpty()
                if (contentType.startsWith("video/") || contentType.startsWith("audio/") || contentType.startsWith("image/")) {
                    return@use Triple(code, null, finalUrl)
                }
                Triple(code, readUtf8Bounded(body, MAX_PLAYLIST_BYTES), finalUrl)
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

    private sealed class StreamcProbeResult {
        data class Valid(val resolution: StreamcResolution) : StreamcProbeResult()
        data class Invalid(val url: String) : StreamcProbeResult()
        data class Transient(val resolution: StreamcResolution) : StreamcProbeResult()
    }

    private suspend fun probeStreamcCandidate(
        candidateUrl: String,
        embed: String,
        embedOrigin: String,
        embedHeaders: Map<String, String>,
        bareHeaders: Map<String, String>
    ): StreamcProbeResult {
        if (detectLinkType(candidateUrl) != ExtractorLinkType.M3U8) {
            return StreamcProbeResult.Valid(StreamcResolution(candidateUrl, null, embedHeaders, embed))
        }
        var probe = try {
            probePlaylistForStreamc(candidateUrl, embedHeaders)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            return StreamcProbeResult.Transient(StreamcResolution(candidateUrl, null, embedHeaders, embed))
        }

        var usedBareHeaders = false
        if (probe.first == 401 || probe.first == 403) {
            val bareProbe = try {
                probePlaylistForStreamc(candidateUrl, bareHeaders)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                null
            }
            if (bareProbe != null && bareProbe.first in 200..299 && bareProbe.second?.contains("#EXTM3U") == true) {
                probe = bareProbe
                usedBareHeaders = true
            }
        }

        val (code, bodyText, finalUrl) = probe
        if (code in 200..299 && bodyText != null && bodyText.contains("#EXTM3U")) {
            val safeFinal = normalizeStreamUrl(finalUrl, embedOrigin) ?: candidateUrl
            val workingHeaders = if (usedBareHeaders) bareHeaders else embedHeaders
            val workingReferer = if (usedBareHeaders) "" else embed
            return StreamcProbeResult.Valid(StreamcResolution(safeFinal, bodyText, workingHeaders, workingReferer))
        }

        val definitelyInvalid = code == 401 || code == 403 || code == 404 || code == 410 ||
            (code in 200..299 && bodyText != null && !bodyText.contains("#EXTM3U"))
        return if (definitelyInvalid) {
            StreamcProbeResult.Invalid(candidateUrl)
        } else {
            StreamcProbeResult.Transient(StreamcResolution(candidateUrl, null, embedHeaders, embed))
        }
    }

    private suspend fun resolveStreamcWithRetry(embed: String): StreamcResolution? {
        val embedOrigin = originOf(embed)
        val embedHeaders = mapOf(
            "User-Agent" to CHROME_UA,
            "Referer" to embed,
            "Origin" to embedOrigin
        )
        val bareHeaders = mapOf("User-Agent" to CHROME_UA)
        val rawFirst = try {
            StreamcDecryptor.resolve(http, embed, mainUrl)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            null
        }
        val first = normalizeStreamUrl(rawFirst, embedOrigin) ?: return null
        when (val firstProbe = probeStreamcCandidate(first, embed, embedOrigin, embedHeaders, bareHeaders)) {
            is StreamcProbeResult.Valid -> return firstProbe.resolution
            is StreamcProbeResult.Transient -> return firstProbe.resolution
            is StreamcProbeResult.Invalid -> {
                StreamcDecryptor.invalidate(embed)
                val rawRefreshed = try {
                    StreamcDecryptor.resolve(http, embed, mainUrl)
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    null
                }
                val refreshed = normalizeStreamUrl(rawRefreshed, embedOrigin) ?: return null
                if (refreshed == first) return null
                return when (val secondProbe = probeStreamcCandidate(refreshed, embed, embedOrigin, embedHeaders, bareHeaders)) {
                    is StreamcProbeResult.Valid -> secondProbe.resolution
                    is StreamcProbeResult.Transient -> secondProbe.resolution
                    is StreamcProbeResult.Invalid -> null
                }
            }
        }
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

        val resolvedList = ArrayList<ResolvedLink>()
        val embedOnly = LinkedHashMap<String, String>() // embedUrl -> serverName
        val items = (0 until arr.length()).mapNotNull { arr.optJSONObject(it) }
        if (items.isEmpty()) return false
        val mainOrigin = mainUrl.trimEnd('/')

        for ((i, obj) in items.withIndex()) {
            val serverName = obj.str("server") ?: "Server ${i + 1}"
            val m3u8 = normalizeStreamUrl(obj.str("m3u8") ?: obj.str("link_m3u8"), mainOrigin)
            val embed = normalizeStreamUrl(obj.str("embed") ?: obj.str("link_embed"), mainOrigin)

            if (m3u8 != null) {
                if (isLikelyStreamcEmbed(m3u8)) {
                    embedOnly.putIfAbsent(m3u8, serverName)
                } else {
                    val streamcEmbed = embed?.takeIf { m3u8.contains("streamc", ignoreCase = true) }
                    val playerOrigin = if (streamcEmbed != null) originOf(streamcEmbed) else (embed?.let { originOf(it) } ?: mainOrigin)
                    val reqReferer = streamcEmbed ?: "$playerOrigin/"
                    val reqHeaders = mapOf(
                        "User-Agent" to CHROME_UA,
                        "Referer" to reqReferer,
                        "Origin" to playerOrigin
                    )
                    resolvedList.add(
                        ResolvedLink(
                            label = "$name • $serverName",
                            streamUrl = m3u8,
                            referer = reqReferer,
                            headers = reqHeaders,
                            type = detectLinkType(m3u8),
                            qHint = resolutionFromHint(serverName, m3u8)
                        )
                    )
                    if (embed != null && !embed.contains("secure-play/media4k", ignoreCase = true)) {
                        val directFromEmbed = extractDirectUrlFromEmbed(embed)
                        if (directFromEmbed != null) {
                            if (directFromEmbed != m3u8) {
                                val embedOrigin = originOf(embed)
                                resolvedList.add(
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
                                        qHint = resolutionFromHint(serverName, directFromEmbed)
                                    )
                                )
                            }
                        } else {
                            embedOnly.putIfAbsent(embed, serverName)
                        }
                    }
                }
            } else if (embed != null) {
                val directFromEmbed = extractDirectUrlFromEmbed(embed)
                if (directFromEmbed != null) {
                    val embedOrigin = originOf(embed)
                    val reqHeaders = mapOf(
                        "User-Agent" to CHROME_UA,
                        "Referer" to embed,
                        "Origin" to embedOrigin
                    )
                    resolvedList.add(
                        ResolvedLink(
                            label = "$name • $serverName",
                            streamUrl = directFromEmbed,
                            referer = embed,
                            headers = reqHeaders,
                            type = detectLinkType(directFromEmbed),
                            qHint = resolutionFromHint(serverName, directFromEmbed)
                        )
                    )
                } else {
                    embedOnly.putIfAbsent(embed, serverName)
                }
            }
        }

        val bestDirectQHint = resolvedList.maxOfOrNull { it.qHint } ?: 0
        val streamcEmbeds = embedOnly.entries
            .filter { isLikelyStreamcEmbed(it.key) }
            .let { entries ->
                when {
                    bestDirectQHint >= 2160 -> emptyList()
                    bestDirectQHint >= 1080 -> entries.filter { (url, srv) -> resolutionFromHint(srv, url) > bestDirectQHint }
                    else -> entries
                }
            }
        if (streamcEmbeds.isNotEmpty()) {
            val streamcSem = Semaphore(MAX_STREAMC_CONCURRENCY)
            val streamcResolved = streamcEmbeds
                .amap { (embedUrl, srvName) ->
                    streamcSem.withPermit {
                        val res = resolveStreamcWithRetry(embedUrl) ?: return@withPermit null
                        ResolvedLink(
                            label = "$name • ${srvName.ifBlank { "StreamC" }}",
                            streamUrl = res.url,
                            referer = res.referer,
                            headers = res.headers,
                            type = detectLinkType(res.url),
                            qHint = resolutionFromHint(srvName, res.url),
                            prefetchedPlaylist = res.prefetchedPlaylist
                        )
                    }
                }
                .filterNotNull()
            resolvedList.addAll(streamcResolved)
        }

        val sortedLinks = resolvedList.sortedWith(
            compareByDescending<ResolvedLink> { resolutionSortRank(it.qHint) }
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
                    mirrorPairKey(candidate.streamUrl, candidate.qHint) == topMirrorKey
            }
        } else {
            null
        }

        val callbackLock = Any()
        val safeCallback: (ExtractorLink) -> Unit = { link ->
            synchronized(callbackLock) { callback(link) }
        }
        val safeSubtitleCallback: (SubtitleFile) -> Unit = { sub ->
            synchronized(callbackLock) { subtitleCallback(sub) }
        }

        var found = false
        var prewarmed = false
        var hasHighResEmitted = false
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
            if (resolved.qHint >= 1080) hasHighResEmitted = true
        }
        val nonStreamcEmbeds = embedOnly.keys
            .filterNot { isLikelyStreamcEmbed(it) }
            .take(MAX_EXTRACTOR_CALLS)
        if (!hasHighResEmitted && nonStreamcEmbeds.isNotEmpty()) {
            val extTimeout = if (found) 4_000L else 8_000L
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
        return found
    }
}
