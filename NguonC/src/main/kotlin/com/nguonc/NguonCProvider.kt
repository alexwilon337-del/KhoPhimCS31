package com.nguonc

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
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONArray
import org.json.JSONObject
import java.net.URLEncoder
import java.util.concurrent.TimeUnit

// Nguồn C (phim.nguonc.com) - dùng API JSON công khai, không cần đăng ký hay khóa API.
class NguonCProvider : MainAPI() {

    override var mainUrl = "https://phim.nguonc.com"
    private val domainUpdater = DomainUpdater("nguonc")
    override var name = "NguonC"
    override var lang = "vi"
    override val hasMainPage = true
    override val supportedTypes = setOf(
        TvType.Movie,
        TvType.TvSeries,
        TvType.Anime,
        TvType.AnimeMovie,
        TvType.AsianDrama
    )

    // Các hàng ở trang chủ: "đường dẫn API" to "tên hàng"
    override val mainPage = mainPageOf(
        "phim-moi-cap-nhat" to "Phim mới cập nhật",
        "phim-dang-chieu" to "Phim đang chiếu",
        "danh-sach/phim-le" to "Phim lẻ",
        "danh-sach/phim-bo" to "Phim bộ",
        "danh-sach/tv-shows" to "TV Shows",
        "the-loai/hoat-hinh" to "Hoạt hình",
        "quoc-gia/han-quoc" to "Phim Hàn Quốc",
        "quoc-gia/trung-quoc" to "Phim Trung Quốc",
        "quoc-gia/my" to "Phim Âu Mỹ"
    )

    private val apiHeaders = mapOf(
        "User-Agent" to "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 " +
            "(KHTML, like Gecko) Chrome/124.0.0.0 Mobile Safari/537.36",
        "Accept" to "application/json"
    )

    // Từ khóa để phân biệt "Thuyết minh / Lồng tiếng" (dub) và "Vietsub" (sub)
    private val dubWords = listOf(
        "thuyết minh", "thuyet minh", "thuyetminh", "lồng tiếng", "long tieng", "dubbed"
    )
    private val subWords = listOf(
        "vietsub", "viet sub", "phụ đề", "phu de", "subbed"
    )

    // ---------- Hàm phụ ----------

    private val optimizedClient: OkHttpClient by lazy {
        DohDns.buildOptimizedClient(app.baseClient)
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

    private suspend fun ensureDomain(force: Boolean = false) =
        domainUpdater.ensure(http, force) { mainUrl = it }

    private fun originOf(url: String): String {
        val httpUrl = url.toHttpUrlOrNull() ?: return mainUrl.trimEnd('/')
        val defaultPort = if (httpUrl.scheme.equals("https", ignoreCase = true)) 443 else 80
        val portSuffix = if (httpUrl.port != defaultPort) ":${httpUrl.port}" else ""
        return "${httpUrl.scheme}://${httpUrl.host}$portSuffix"
    }

    private fun normalizeStreamUrl(raw: String?, baseUrl: String): String? {
        val clean = raw
            ?.trim()
            ?.takeIf { it.isNotEmpty() && !it.equals("null", ignoreCase = true) }
            ?: return null
        val candidate = when {
            clean.startsWith("http://", ignoreCase = true) ||
                clean.startsWith("https://", ignoreCase = true) -> clean
            clean.startsWith("//") -> "https:$clean"
            clean.startsWith("/") -> "${baseUrl.trimEnd('/')}$clean"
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
        if (!url.contains("streamc", ignoreCase = true)) return false
        val path = url.substringBefore('?').substringBefore('#').lowercase()
        return !path.endsWith(".m3u8") && !path.endsWith(".mp4") &&
            !path.endsWith(".mkv") && !path.endsWith(".webm") && !path.endsWith(".mpd")
    }

    private fun extractDirectUrlFromEmbed(embedUrl: String): String? {
        val raw = embedUrl.toHttpUrlOrNull()?.queryParameter("url") ?: return null
        val normalized = normalizeStreamUrl(raw, originOf(embedUrl)) ?: return null
        val path = normalized.substringBefore('?').substringBefore('#').lowercase()
        val isMedia = path.endsWith(".m3u8") || path.endsWith(".mp4") ||
            path.endsWith(".mkv") || path.endsWith(".webm") || path.endsWith(".mpd")
        return normalized.takeIf { isMedia }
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

    private suspend fun fetchApiJson(path: String): Pair<Int, JSONObject?> {
        val resp = http.get("${mainUrl.trimEnd('/')}$path", headers = apiHeaders, timeout = 8L)
        val text = resp.text.removePrefix("\uFEFF").trim()
        if (resp.code == 404 && text.startsWith("{")) {
            return 404 to null
        }
        if (resp.code !in 200..299 || !text.startsWith("{")) {
            throw IllegalStateException("HTTP ${resp.code}")
        }
        return resp.code to JSONObject(text)
    }

    // Gọi API, lỗi thì thử cập nhật domain từ domains.json rồi thử lại 1 lần
    private suspend fun apiGet(path: String): JSONObject? {
        return try {
            fetchApiJson(path).second
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            ensureDomain(force = true)
            try {
                fetchApiJson(path).second
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                null
            }
        }
    }

    private data class ResolvedMeta(
        val actors: List<ActorData>,
        val tmdbId: Int = 0,
        val tmdbType: String? = null,
        val imdbId: String? = null,
        val animeIds: AnimeMappingHelper.ExternalIds? = null,
        val engName: String? = null,
        val japName: String? = null
    )

    private fun parseSeasonFromTitle(vararg names: String?): Int? {
        val patterns = listOf(
            Regex("""(?:phần|phan|mùa|mua|season|series)\s*(\d+)""", RegexOption.IGNORE_CASE),
            Regex("""(?:^|\s)S0?(\d{1,2})(?:\s|$)""")
        )
        for (raw in names) {
            if (raw.isNullOrBlank()) continue
            for (p in patterns) {
                val n = p.find(raw)?.groupValues?.getOrNull(1)?.toIntOrNull()
                if (n != null && n in 1..50) return n
            }
        }
        return null
    }

    private fun isMostlyAsciiLatin(text: String): Boolean {
        val letters = text.filter { it.isLetter() }
        return letters.isNotEmpty() && letters.all { it.code < 0x0180 }
    }

    private suspend fun resolveMeta(
        movie: JSONObject,
        fallbackCasts: List<String>,
        isAnime: Boolean,
        isSingleMovie: Boolean = false
    ): ResolvedMeta {
        val origName = movie.str("original_name")
        val tmdbObj = movie.optJSONObject("tmdb")
        val tmdbId = tmdbObj?.optInt("id", 0)?.takeIf { it > 0 }
            ?: tmdbObj?.str("id")?.toIntOrNull()?.takeIf { it > 0 }
            ?: 0
        val tmdbType = tmdbObj?.str("type")?.lowercase()
        val imdbId = movie.optJSONObject("imdb")?.str("id")?.takeIf { it.startsWith("tt") }
        val isMovieMeta = tmdbType == "movie" || (tmdbType.isNullOrEmpty() && isSingleMovie)
        val (actors, animeIds) = coroutineScope {
            val castJob = async {
                TmdbCreditsHelper.fetchCast(
                    http = http,
                    tmdbId = tmdbId,
                    isMovie = isMovieMeta,
                    fallbackNames = fallbackCasts
                )
            }
            val idJob = async {
                if (isAnime && tmdbId > 0) AnimeMappingHelper.fetchByTmdb(http, tmdbId) else null
            }
            castJob.await() to idJob.await()
        }

        val engName = origName?.takeIf { isMostlyAsciiLatin(it) }
        val japName = origName?.takeIf { !isMostlyAsciiLatin(it) }

        return ResolvedMeta(
            actors = actors,
            tmdbId = tmdbId,
            tmdbType = tmdbType,
            imdbId = imdbId,
            animeIds = animeIds,
            engName = engName,
            japName = japName
        )
    }

    private fun LoadResponse.applyMetadataIds(meta: ResolvedMeta) {
        applySkipSyncIds(meta.tmdbId, meta.imdbId, meta.animeIds)
    }

    private fun kindOf(text: String): String {
        val t = text.lowercase()
        val d = dubWords.maxOf { t.lastIndexOf(it) }
        val s = subWords.maxOf { t.lastIndexOf(it) }
        return when {
            d < 0 && s < 0 -> ""
            d > s -> "dub"
            else -> "sub"
        }
    }

    private fun stripHtml(s: String): String {
        return if (s.contains('<') || s.contains('&')) {
            org.jsoup.Jsoup.parse(s).text().trim()
        } else {
            s.trim()
        }
    }

    private suspend fun toSearchResponse(item: JSONObject): SearchResponse? {
        val slug = item.str("slug") ?: return null
        val title = item.str("name") ?: return null
        // NguonC: thumb_url là poster dọc (300x450), poster_url là ảnh nền ngang (2048x1152)
        val poster = fixUrlNull(item.str("thumb_url") ?: item.str("poster_url"))
        val total = EpisodeProgressHelper.parsePositiveInt(item.opt("total_episodes")) ?: 1

        // Nhãn DUB / SUB + số tập hiện ngoài poster
        val langText = (item.str("language") ?: "").lowercase()
        val hasDub = dubWords.any { langText.contains(it) }
        val hasSub = subWords.any { langText.contains(it) } || !hasDub
        val rawEp = item.str("current_episode") ?: ""
        val epCount = EpisodeProgressHelper.parseEpCountFromBadge(
            rawEp,
            isMovie = (total <= 1 && rawEp.contains("full", ignoreCase = true))
        ) ?: if (rawEp.contains("full", ignoreCase = true) && total <= 1) total else null

        return newAnimeSearchResponse(title, "${mainUrl.trimEnd('/')}/phim/$slug", TvType.Anime) {
            this.posterUrl = poster
            addDubStatus(
                hasDub,
                hasSub,
                if (hasDub) epCount else null,
                if (hasSub) epCount else null
            )
        }
    }

    private fun isOngoing(item: JSONObject): Boolean {
        val cur = (item.str("current_episode") ?: "").lowercase()
        if (cur.contains("hoàn tất") || cur.contains("hoan tat") ||
            cur.contains("hoàn thành") || cur.contains("hoan thanh") ||
            cur.contains("trailer") || cur.contains("sắp chiếu") || cur.contains("sap chieu") ||
            cur.contains("teaser") || cur.contains("preview") ||
            cur.contains("full") || Regex("""\bend\b""").containsMatchIn(cur)
        ) {
            return false
        }
        val pair = Regex("""(\d+)\s*/\s*(\d+)""").find(cur)
        val pairCur = pair?.groupValues?.getOrNull(1)?.toIntOrNull()
        val pairTotal = pair?.groupValues?.getOrNull(2)?.toIntOrNull()
        if (pairCur != null && pairTotal != null && pairTotal > 0) {
            return pairCur < pairTotal
        }
        val total = EpisodeProgressHelper.parsePositiveInt(item.opt("total_episodes")) ?: 0
        val epNum = pairCur ?: EpisodeProgressHelper.parseEpCountFromBadge(cur)
        if (total > 1) return epNum == null || epNum < total
        return cur.contains("tập", ignoreCase = true) || cur.contains("tap", ignoreCase = true)
    }

    private suspend fun parseItems(json: JSONObject): List<SearchResponse> {
        val arr = json.optJSONArray("items")
            ?: json.optJSONObject("data")?.optJSONArray("items")
            ?: return emptyList()
        val result = ArrayList<SearchResponse>()
        for (i in 0 until arr.length()) {
            val obj = arr.optJSONObject(i) ?: continue
            val res = toSearchResponse(obj) ?: continue
            result.add(res)
        }
        return result
    }

    // ---------- Trang chủ ----------

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        val reqData = request.data
        if (reqData == "phim-dang-chieu" || reqData == "danh-sach/phim-dang-chieu") {
            val startPage = (page - 1) * 2 + 1
            val pageResponses = listOf(startPage, startPage + 1).amap { p ->
                p to apiGet("/api/films/phim-moi-cap-nhat?page=$p")
            }
            val results = ArrayList<SearchResponse>()
            val seenUrls = HashSet<String>()
            var hasMore = false
            var highestPage = -1
            for ((p, json) in pageResponses) {
                if (json == null) continue
                val arr = json.optJSONArray("items")
                    ?: json.optJSONObject("data")?.optJSONArray("items")
                    ?: continue
                for (i in 0 until arr.length()) {
                    val obj = arr.optJSONObject(i) ?: continue
                    if (isOngoing(obj)) {
                        toSearchResponse(obj)?.let { res ->
                            if (seenUrls.add(res.url)) results.add(res)
                        }
                    }
                }
                val paginate = json.optJSONObject("paginate")
                if (paginate != null && p >= highestPage) {
                    highestPage = p
                    hasMore = paginate.optInt("current_page", p) < paginate.optInt("total_page", p)
                }
            }
            val deduped = PageDeduplicator.dedupePage("nguonc|$reqData", page, results)
            return newHomePageResponse(request.name, deduped, hasNext = hasMore && deduped.isNotEmpty())
        }

        val mappedPath = when (reqData) {
            "quoc-gia/au-my" -> "quoc-gia/my"
            else -> reqData
        }
        val json = apiGet("/api/films/$mappedPath?page=$page")
        val rawItems = if (json != null) parseItems(json) else emptyList()
        val paginate = json?.optJSONObject("paginate")
        val hasMore = if (paginate != null) {
            paginate.optInt("current_page", page) < paginate.optInt("total_page", page)
        } else {
            rawItems.isNotEmpty()
        }
        val items = PageDeduplicator.dedupePage("nguonc|$reqData", page, rawItems)
        return newHomePageResponse(request.name, items, hasMore && items.isNotEmpty())
    }

    // ---------- Tìm kiếm ----------

    override suspend fun search(query: String): List<SearchResponse> {
        val cleanQuery = query.trim()
        if (cleanQuery.isEmpty()) return emptyList()
        val keyword = URLEncoder.encode(cleanQuery, "UTF-8")
        val json = apiGet("/api/films/search?keyword=$keyword") ?: return emptyList()
        return PageDeduplicator.dedupeList(parseItems(json))
    }

    // ---------- Trang chi tiết phim ----------

    override suspend fun load(url: String): LoadResponse? {
        val slug = url.substringBefore("?").substringBefore("#").trimEnd('/').substringAfterLast("/").trim()
        if (slug.isBlank()) return null
        val json = apiGet("/api/film/$slug") ?: return null
        val movie = json.optJSONObject("movie") ?: return null

        val title = movie.str("name") ?: return null
        val poster = fixUrlNull(movie.str("thumb_url") ?: movie.str("poster_url"))
        val background = fixUrlNull(movie.str("poster_url") ?: movie.str("thumb_url"))
        val plot = movie.str("description")?.let { stripHtml(it) }
        val totalEpisodes = EpisodeProgressHelper.parsePositiveInt(movie.opt("total_episodes")) ?: 0
        val langText = (movie.str("language") ?: "").lowercase()
        val rawActors = movie.str("casts")
            ?.split(",")
            ?.map { it.trim() }
            ?.filter { it.isNotEmpty() } ?: emptyList()

        // Năm + thể loại + định dạng + quốc gia
        var year: Int? = movie.str("year")?.toIntOrNull()
        val formats = ArrayList<String>()
        val tags = ArrayList<String>()
        val countries = ArrayList<String>()
        val category = movie.optJSONObject("category")
        if (category != null) {
            val keys = category.keys()
            while (keys.hasNext()) {
                val group = category.optJSONObject(keys.next()) ?: continue
                val groupName = group.optJSONObject("group")?.str("name") ?: ""
                val list = group.optJSONArray("list") ?: continue
                for (i in 0 until list.length()) {
                    val itemName = list.optJSONObject(i)?.str("name") ?: continue
                    when {
                        groupName.contains("Năm", ignoreCase = true) -> year = itemName.toIntOrNull() ?: year
                        groupName.contains("Thể loại", ignoreCase = true) -> if (!tags.contains(itemName)) tags.add(itemName)
                        groupName.contains("Định dạng", ignoreCase = true) -> formats.add(itemName)
                        groupName.contains("Quốc gia", ignoreCase = true) -> countries.add(itemName)
                    }
                }
            }
        }

        // Nếu tên server không ghi rõ loại thì đoán theo ngôn ngữ của phim
        val langHasDub = dubWords.any { langText.contains(it) }
        val langHasSub = subWords.any { langText.contains(it) }
        val defaultKind = if (langHasDub && !langHasSub) "dub" else "sub"

        fun normalizeEpKey(rawName: String): String {
            val trimmed = rawName.trim()
            if (trimmed.equals("Full", ignoreCase = true)) return "full"
            val stripped = trimmed.replace(Regex("""^(?:tập|tap|ep|episode)\s*""", RegexOption.IGNORE_CASE), "")
            if (stripped.all { it.isDigit() } && stripped.isNotEmpty()) {
                return (stripped.toIntOrNull() ?: stripped).toString()
            }
            return trimmed.lowercase()
        }

        // Gom các tập: mỗi tập có thể có nhiều server, tách riêng Thuyết minh và Vietsub
        val dubMap = LinkedHashMap<String, Pair<String, JSONArray>>()
        val subMap = LinkedHashMap<String, Pair<String, JSONArray>>()
        val allLinks = JSONArray()
        val servers = movie.optJSONArray("episodes") ?: json.optJSONArray("episodes")
        if (servers != null) {
            for (s in 0 until servers.length()) {
                val server = servers.optJSONObject(s) ?: continue
                val serverName = server.str("server_name") ?: "Server ${s + 1}"
                val kind = kindOf(serverName).ifEmpty { defaultKind }
                val target = if (kind == "dub") dubMap else subMap
                val items = server.optJSONArray("items")
                    ?: server.optJSONArray("server_data") ?: continue
                for (i in 0 until items.length()) {
                    val ep = items.optJSONObject(i) ?: continue
                    val epName = ep.str("name") ?: "${i + 1}"
                    val epM3u8 = normalizeStreamUrl(ep.str("m3u8") ?: ep.str("link_m3u8"), mainUrl) ?: ""
                    val epEmbed = normalizeStreamUrl(ep.str("embed") ?: ep.str("link_embed"), mainUrl) ?: ""
                    if (epM3u8.isEmpty() && epEmbed.isEmpty()) continue
                    val link = JSONObject()
                    link.put("server", serverName)
                    link.put("m3u8", epM3u8)
                    link.put("embed", epEmbed)
                    val epKey = normalizeEpKey(epName)
                    target.getOrPut(epKey) { epName to JSONArray() }.second.put(link)
                    allLinks.put(link)
                }
            }
        }

        val tmdbObj = movie.optJSONObject("tmdb")
        val tmdbRawType = tmdbObj?.str("type")?.lowercase()
        val tmdbSeason = tmdbObj?.optInt("season", 0) ?: 0
        val isMovieFormat = formats.any { it.contains("Phim lẻ", ignoreCase = true) } ||
            (tmdbRawType == "movie" && formats.none { it.contains("Phim bộ", ignoreCase = true) })
        val isSingleMovie = isMovieFormat && totalEpisodes <= 1 && dubMap.size <= 1 && subMap.size <= 1

        val isAnimeHint = formats.any { it.contains("Hoạt hình", ignoreCase = true) || it.contains("Anime", ignoreCase = true) } ||
            tags.any { it.contains("Hoạt hình", ignoreCase = true) || it.contains("Anime", ignoreCase = true) }
        val isAsianCountry = countries.any { c ->
            listOf("Hàn", "Trung", "Nhật", "Thái", "Đài", "Hồng Kông", "Việt")
                .any { c.contains(it, ignoreCase = true) }
        }

        val seasonHint = if (isSingleMovie) null else (
            tmdbSeason.takeIf { it > 0 } ?: parseSeasonFromTitle(title, movie.str("original_name"))
        )
        val episodeSeason = if (isSingleMovie) null else (seasonHint ?: 1)

        val meta = resolveMeta(
            movie = movie,
            fallbackCasts = rawActors,
            isAnime = isAnimeHint,
            isSingleMovie = isSingleMovie
        )

        val isAnime = isAnimeHint
        val fullUrl = "${mainUrl.trimEnd('/')}/phim/$slug"

        if (isSingleMovie) {
            val movieType = if (isAnime) TvType.AnimeMovie else TvType.Movie
            val dataPayload = if (allLinks.length() > 0) allLinks.toString() else ""
            return newMovieLoadResponse(title, fullUrl, movieType, dataPayload) {
                this.posterUrl = poster
                this.backgroundPosterUrl = background
                this.plot = plot
                this.year = year
                this.tags = tags
                this.actors = meta.actors
                applyMetadataIds(meta)
            }
        }

        val seriesType = when {
            isAnime -> TvType.Anime
            isAsianCountry -> TvType.AsianDrama
            else -> TvType.TvSeries
        }
        val dubEpisodes = buildEpisodes(dubMap, episodeSeason)
        val subEpisodes = buildEpisodes(subMap, episodeSeason)
        val actualMaxEp = maxOf(
            dubEpisodes.maxOfOrNull { it.episode ?: 0 } ?: 0,
            subEpisodes.maxOfOrNull { it.episode ?: 0 } ?: 0
        )
        val progress = EpisodeProgressHelper.resolve(
            rawStatus = null,
            rawCurrentText = movie.str("current_episode"),
            rawTotal = totalEpisodes.takeIf { it > 0 },
            actualMaxEp = actualMaxEp,
            isSingleMovie = false
        )
        progress.shortTag?.let { if (!tags.contains(it)) tags.add(0, it) }

        return newAnimeLoadResponse(title, fullUrl, seriesType) {
            this.engName = meta.engName
            this.japName = meta.japName
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = EpisodeProgressHelper.prependProgressToPlot(plot, progress.progressText)
            this.year = year
            this.tags = tags
            this.actors = meta.actors
            this.showStatus = progress.showStatus
            applyMetadataIds(meta)
            if (dubEpisodes.isNotEmpty()) addEpisodes(DubStatus.Dubbed, dubEpisodes)
            if (subEpisodes.isNotEmpty()) addEpisodes(DubStatus.Subbed, subEpisodes)
            if (dubEpisodes.isEmpty() && subEpisodes.isEmpty() && allLinks.length() > 0) {
                addEpisodes(
                    DubStatus.Subbed,
                    listOf(
                        newEpisode(allLinks.toString()) {
                            this.name = "Full"
                            this.episode = 1
                            if (episodeSeason != null && episodeSeason > 0) {
                                this.season = episodeSeason
                            }
                        }
                    )
                )
            }
        }
    }

    private fun parseEpisodeNumber(rawName: String): Int? {
        val clean = rawName.trim()
        if (clean.isEmpty()) return null
        if (clean.all { it.isDigit() }) return clean.toIntOrNull()?.takeIf { it > 0 }
        val labeled = Regex("""(?:tập|tap|ep|episode)\s*(\d+)""", RegexOption.IGNORE_CASE)
            .find(clean)?.groupValues?.getOrNull(1)?.toIntOrNull()
        if (labeled != null && labeled > 0) return labeled
        val leading = Regex("""^(\d+)\b(?!\s*(?:k|p|fps|hz|bit|mb|gb|phút|phut|min)\b)""", RegexOption.IGNORE_CASE)
            .find(clean)?.groupValues?.getOrNull(1)?.toIntOrNull()
        return leading?.takeIf { it > 0 }
    }

    private fun buildEpisodes(map: Map<String, Pair<String, JSONArray>>, season: Int?): List<Episode> {
        val parsed = ArrayList<Triple<String, Int?, JSONArray>>(map.size)
        val usedNums = HashSet<Int>()
        for ((_, entry) in map) {
            val (rawName, links) = entry
            val epName = rawName.trim()
            val number = parseEpisodeNumber(epName)
            if (number != null) usedNums.add(number)
            parsed.add(Triple(epName, number, links))
        }
        var nextFallback = (usedNums.maxOrNull() ?: 0) + 1
        val list = ArrayList<Episode>(parsed.size)
        for ((idx, triple) in parsed.withIndex()) {
            val (epName, explicitNum, links) = triple
            val label = when {
                epName.isEmpty() -> "Tập ${idx + 1}"
                epName.all { it.isDigit() } -> "Tập $epName"
                else -> epName
            }
            val assignedNum = when {
                explicitNum != null -> explicitNum
                epName.equals("Full", ignoreCase = true) && usedNums.add(1) -> 1
                else -> nextFallback++
            }
            list.add(
                newEpisode(links.toString()) {
                    this.name = label
                    this.episode = assignedNum
                    if (season != null && season > 0) {
                        this.season = season
                    }
                }
            )
        }
        list.sortBy { it.episode ?: Int.MAX_VALUE }
        return list
    }

    // ---------- Lấy link phát ----------

    private data class ResolvedServerLink(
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
        streamcProbeClient.newCall(reqBuilder.build()).execute().use { resp ->
            val finalUrl = resp.request.url.toString()
            val code = resp.code
            if (!resp.isSuccessful) return@use Triple(code, null, finalUrl)
            val body = resp.body ?: return@use Triple(code, null, finalUrl)
            val contentType = body.contentType()?.toString()?.lowercase().orEmpty()
            if (contentType.startsWith("video/") || contentType.startsWith("audio/") || contentType.startsWith("image/")) {
                return@use Triple(code, null, finalUrl)
            }
            val maxBytes = 2 * 1024 * 1024
            if (body.contentLength() > maxBytes.toLong()) {
                return@use Triple(code, null, finalUrl)
            }
            val input = body.byteStream()
            val buffer = ByteArray(16 * 1024)
            val out = java.io.ByteArrayOutputStream()
            var total = 0
            while (true) {
                val n = input.read(buffer)
                if (n < 0) break
                total += n
                if (total > maxBytes) {
                    return@use Triple(code, null, finalUrl)
                }
                out.write(buffer, 0, n)
            }
            Triple(code, out.toString("UTF-8").removePrefix("\uFEFF"), finalUrl)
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
        if (detectLinkType(first) != ExtractorLinkType.M3U8) {
            return StreamcResolution(first, null, embedHeaders, embed)
        }

        var probe = try {
            probePlaylistForStreamc(first, embedHeaders)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            // Transient timeout/network error: keep resolved URL so HlsStreamProxy can retry
            return StreamcResolution(first, null, embedHeaders, embed)
        }

        var usedBareHeaders = false
        if (probe.first == 401 || probe.first == 403) {
            val bareProbe = try {
                probePlaylistForStreamc(first, bareHeaders)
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
            val safeFinal = normalizeStreamUrl(finalUrl, embedOrigin) ?: first
            val workingHeaders = if (usedBareHeaders) bareHeaders else embedHeaders
            val workingReferer = if (usedBareHeaders) "" else embed
            return StreamcResolution(safeFinal, bodyText, workingHeaders, workingReferer)
        }

        val definitelyInvalid = code == 401 || code == 403 || code == 404 || code == 410 ||
            (code in 200..299 && bodyText != null && !bodyText.contains("#EXTM3U"))
        if (!definitelyInvalid) {
            return StreamcResolution(first, null, embedHeaders, embed)
        }

        StreamcDecryptor.invalidate(embed)
        val rawRefreshed = try {
            StreamcDecryptor.resolve(http, embed, mainUrl)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            null
        }
        val refreshed = normalizeStreamUrl(rawRefreshed, embedOrigin) ?: return null
        if (refreshed == first) {
            return null
        }
        return StreamcResolution(refreshed, null, embedHeaders, embed)
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val trimmedData = data.trim()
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

        val items = (0 until arr.length()).mapNotNull { arr.optJSONObject(it) }
        val mainOrigin = mainUrl.trimEnd('/')
        val resolvedEntries: List<Pair<ResolvedServerLink?, String?>> = items.amap { obj ->
            val serverName = obj.str("server") ?: name
            val m3u8 = normalizeStreamUrl(obj.str("m3u8") ?: obj.str("link_m3u8"), mainUrl)
            val embed = normalizeStreamUrl(obj.str("embed") ?: obj.str("link_embed"), mainUrl)

            if (m3u8 != null && !isLikelyStreamcEmbed(m3u8)) {
                val streamcEmbed = embed?.takeIf { m3u8.contains("streamc", ignoreCase = true) }
                val refOrigin = if (streamcEmbed != null) originOf(streamcEmbed) else mainOrigin
                val reqReferer = streamcEmbed ?: "$mainOrigin/"
                val reqHeaders = mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to reqReferer,
                    "Origin" to refOrigin
                )
                val qHint = resolutionFromHint("$name • $serverName", m3u8)
                ResolvedServerLink(
                    label = "$name • $serverName",
                    streamUrl = m3u8,
                    referer = reqReferer,
                    headers = reqHeaders,
                    type = detectLinkType(m3u8),
                    qHint = qHint
                ) to null
            } else {
                val streamcCandidate = when {
                    m3u8 != null && isLikelyStreamcEmbed(m3u8) -> m3u8
                    embed != null && embed.contains("streamc", ignoreCase = true) -> embed
                    else -> null
                }
                if (streamcCandidate != null) {
                    val streamcRes = resolveStreamcWithRetry(streamcCandidate)
                    if (streamcRes != null) {
                        val qHint = resolutionFromHint("$name • $serverName", streamcRes.url)
                        ResolvedServerLink(
                            label = "$name • $serverName",
                            streamUrl = streamcRes.url,
                            referer = streamcRes.referer,
                            headers = streamcRes.headers,
                            type = detectLinkType(streamcRes.url),
                            qHint = qHint,
                            prefetchedPlaylist = streamcRes.prefetchedPlaylist
                        ) to null
                    } else {
                        null to (embed ?: streamcCandidate)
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
                        val qHint = resolutionFromHint("$name • $serverName", directFromEmbed)
                        ResolvedServerLink(
                            label = "$name • $serverName",
                            streamUrl = directFromEmbed,
                            referer = embed,
                            headers = reqHeaders,
                            type = detectLinkType(directFromEmbed),
                            qHint = qHint
                        ) to null
                    } else {
                        null to embed
                    }
                } else {
                    null to null
                }
            }
        }

        val sortedLinks = resolvedEntries
            .mapNotNull { it.first }
            .sortedByDescending { resolutionSortRank(it.qHint) }
        val seenUrls = HashSet<String>(sortedLinks.size)
        val dedupedLinks = ArrayList<ResolvedServerLink>(sortedLinks.size)
        for (link in sortedLinks) {
            if (seenUrls.add(link.streamUrl)) {
                dedupedLinks.add(link)
            }
        }

        val embedOnly = resolvedEntries
            .mapNotNull { it.second }
            .distinct()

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

        if (!hasHighResEmitted && embedOnly.isNotEmpty()) {
            val extTimeout = if (found) 4_000L else 8_000L
            val extResults = embedOnly.amap { embedUrl ->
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
            if (extResults.any { it }) found = true
        }
        return found
    }
}
