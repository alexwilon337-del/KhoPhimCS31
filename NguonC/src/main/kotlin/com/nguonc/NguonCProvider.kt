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
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import okhttp3.OkHttpClient
import org.json.JSONArray
import org.json.JSONObject
import java.net.URLEncoder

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

    private suspend fun ensureDomain(force: Boolean = false) =
        domainUpdater.ensure(http, force) { mainUrl = it }

    // Gọi API, lỗi thì thử cập nhật domain từ domains.json rồi thử lại 1 lần
    private suspend fun apiGet(path: String): JSONObject? {
        return try {
            JSONObject(http.get("$mainUrl$path", headers = apiHeaders, timeout = 12L).text)
        } catch (_: Exception) {
            ensureDomain(force = true)
            try {
                JSONObject(http.get("$mainUrl$path", headers = apiHeaders, timeout = 12L).text)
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
        isAnime: Boolean
    ): ResolvedMeta {
        val origName = movie.str("original_name")
        val tmdbObj = movie.optJSONObject("tmdb")
        val tmdbId = tmdbObj?.optInt("id", 0) ?: 0
        val tmdbType = tmdbObj?.str("type")?.lowercase()
        val imdbId = movie.optJSONObject("imdb")?.str("id")?.takeIf { it.startsWith("tt") }
        val (actors, animeIds) = coroutineScope {
            val castJob = async {
                TmdbCreditsHelper.fetchCast(
                    http = http,
                    tmdbId = tmdbId,
                    isMovie = (tmdbType == "movie"),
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
        return s.replace(Regex("<[^>]*>"), "")
            .replace("&nbsp;", " ")
            .replace("&amp;", "&")
            .trim()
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

        return newAnimeSearchResponse(title, "$mainUrl/phim/$slug", TvType.Anime) {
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
        val epNum = pairCur ?: Regex("\\d+").find(cur)?.value?.toIntOrNull()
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
                if (paginate != null) {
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
        val keyword = URLEncoder.encode(query, "UTF-8")
        val json = apiGet("/api/films/search?keyword=$keyword") ?: return emptyList()
        return PageDeduplicator.dedupeList(parseItems(json))
    }

    // ---------- Trang chi tiết phim ----------

    override suspend fun load(url: String): LoadResponse? {
        val slug = url.substringBefore("?").substringBefore("#").trimEnd('/').substringAfterLast("/")
        val json = apiGet("/api/film/$slug") ?: return null
        val movie = json.optJSONObject("movie") ?: return null

        val title = movie.str("name") ?: return null
        val poster = fixUrlNull(movie.str("thumb_url") ?: movie.str("poster_url"))
        val background = fixUrlNull(movie.str("poster_url"))
        val plot = movie.str("description")?.let { stripHtml(it) }
        val totalEpisodes = EpisodeProgressHelper.parsePositiveInt(movie.opt("total_episodes")) ?: 0
        val langText = (movie.str("language") ?: "").lowercase()
        val rawActors = movie.str("casts")
            ?.split(",")
            ?.map { it.trim() }
            ?.filter { it.isNotEmpty() } ?: emptyList()

        // Năm + thể loại + định dạng + quốc gia
        var year: Int? = movie.str("year")?.toIntOrNull()
        var formatName = ""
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
                        groupName.contains("Thể loại", ignoreCase = true) -> tags.add(itemName)
                        groupName.contains("Định dạng", ignoreCase = true) -> formatName = itemName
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
                    val epM3u8 = ep.str("m3u8") ?: ep.str("link_m3u8") ?: ""
                    val epEmbed = ep.str("embed") ?: ep.str("link_embed") ?: ""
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
        val isMovieFormat = formatName.contains("Phim lẻ", ignoreCase = true) ||
            (tmdbRawType == "movie" && !formatName.contains("Phim bộ", ignoreCase = true))
        val isSingleMovie = isMovieFormat && totalEpisodes <= 1 && dubMap.size <= 1 && subMap.size <= 1

        val isAnimeHint = formatName.contains("Hoạt hình", ignoreCase = true) ||
            formatName.contains("Anime", ignoreCase = true) ||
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
            isAnime = isAnimeHint
        )

        val isAnime = isAnimeHint
        val fullUrl = "$mainUrl/phim/$slug"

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

    private fun buildEpisodes(map: Map<String, Pair<String, JSONArray>>, season: Int?): List<Episode> {
        val list = ArrayList<Episode>()
        for ((_, entry) in map) {
            val (epName, links) = entry
            val number = Regex("\\d+").find(epName)?.value?.toIntOrNull()
            val label = if (epName.all { it.isDigit() }) "Tập $epName" else epName
            list.add(
                newEpisode(links.toString()) {
                    this.name = label
                    this.episode = number ?: (list.size + 1)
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
        val headers: Map<String, String>
    )

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val arr = try {
            JSONArray(data)
        } catch (e: Exception) {
            return false
        }

        val items = (0 until arr.length()).mapNotNull { arr.optJSONObject(it) }
        val resolvedOrExternal: List<Pair<ResolvedServerLink?, Boolean>> = items.amap { obj ->
            val serverName = obj.str("server") ?: name
            val m3u8 = obj.str("m3u8")
            val embed = obj.str("embed")

            if (!m3u8.isNullOrBlank() && m3u8.startsWith("http", ignoreCase = true)) {
                val reqHeaders = mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to "$mainUrl/"
                )
                Pair(
                    ResolvedServerLink(
                        label = "$name • $serverName",
                        streamUrl = m3u8,
                        referer = "$mainUrl/",
                        headers = reqHeaders
                    ),
                    true
                )
            } else if (!embed.isNullOrBlank() && embed.startsWith("http", ignoreCase = true)) {
                val streamUrl = if (embed.contains("streamc", ignoreCase = true)) {
                    runCatching { StreamcDecryptor.resolve(http, embed, mainUrl) }.getOrNull()
                } else {
                    null
                }
                if (streamUrl != null) {
                    val embedOrigin = Regex("""^(https?://[^/]+)""").find(embed)?.groupValues?.getOrNull(1) ?: mainUrl
                    val reqHeaders = mapOf(
                        "User-Agent" to CHROME_UA,
                        "Referer" to embed,
                        "Origin" to embedOrigin
                    )
                    Pair(
                        ResolvedServerLink(
                            label = "$name • $serverName",
                            streamUrl = streamUrl,
                            referer = embed,
                            headers = reqHeaders
                        ),
                        true
                    )
                } else {
                    Pair<ResolvedServerLink?, Boolean>(
                        null,
                        runCatching { loadExtractor(embed, "$mainUrl/", subtitleCallback, callback) }.getOrDefault(false)
                    )
                }
            } else {
                Pair<ResolvedServerLink?, Boolean>(null, false)
            }
        }

        var found = false
        var prewarmed = false
        val sortedResults = resolvedOrExternal.sortedByDescending { (resolved, _) ->
            if (resolved != null) resolutionFromHint(resolved.label, resolved.streamUrl) else -1
        }
        for ((resolved, ok) in sortedResults) {
            if (resolved != null) {
                val isFirst = !prewarmed
                if (isFirst) prewarmed = true
                val playUrl = if (isCasting) {
                    resolved.streamUrl
                } else {
                    HlsStreamProxy.wrapM3u8(resolved.streamUrl, resolved.headers, optimizedClient, prewarm = isFirst)
                }
                val qHint = resolutionFromHint(resolved.label, resolved.streamUrl)
                callback(
                    newExtractorLink(
                        source = name,
                        name = resolved.label,
                        url = playUrl,
                        type = ExtractorLinkType.M3U8
                    ) {
                        this.referer = if (playUrl == resolved.streamUrl) resolved.referer else ""
                        this.quality = when (qHint) {
                            2160 -> Qualities.P2160.value
                            1080 -> Qualities.P1080.value
                            720 -> Qualities.P720.value
                            480 -> Qualities.P480.value
                            360 -> Qualities.P360.value
                            else -> Qualities.P1080.value
                        }
                        this.headers = if (playUrl == resolved.streamUrl) resolved.headers else emptyMap()
                    }
                )
                found = true
            } else if (ok) {
                found = true
            }
        }
        return found
    }
}
