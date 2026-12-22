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
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withContext
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONArray
import org.json.JSONObject
import org.jsoup.nodes.Element
import java.net.URLEncoder
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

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
            .connectTimeout(1500, TimeUnit.MILLISECONDS)
            .readTimeout(1500, TimeUnit.MILLISECONDS)
            .callTimeout(2000, TimeUnit.MILLISECONDS)
            .build()
    }

    private val streamVsmovHealth = ConcurrentHashMap<String, Pair<Long, Boolean>>()

    private suspend fun isStreamVsmovAlive(m3u8Url: String): Boolean {
        val host = m3u8Url.toHttpUrlOrNull()?.host?.lowercase() ?: return true
        val now = System.currentTimeMillis()
        streamVsmovHealth[host]?.let { (ts, alive) ->
            if (now - ts < 5 * 60 * 1000L) return alive
        }
        val alive = withContext(Dispatchers.IO) {
            try {
                val req = Request.Builder()
                    .url(m3u8Url)
                    .header("User-Agent", CHROME_UA)
                    .header("Referer", "$mainUrl/")
                    .build()
                probeClient.newCall(req).execute().use { resp ->
                    if (!resp.isSuccessful) return@use false
                    val stream = resp.body?.byteStream() ?: return@use false
                    val buf = ByteArray(2048)
                    val n = stream.read(buf)
                    n > 0 && String(buf, 0, n, Charsets.UTF_8).contains("#EXTM3U")
                }
            } catch (_: Exception) {
                false
            }
        }
        if (streamVsmovHealth.size >= 32) streamVsmovHealth.clear()
        streamVsmovHealth[host] = now to alive
        return alive
    }

    private val http: Requests by lazy {
        Requests(optimizedClient)
    }

    private val headers get() = mapOf(
        "User-Agent" to CHROME_UA,
        "Referer" to "$mainUrl/"
    )

    private fun normalizeDomainUrl(url: String): String {
        return url.replace(
            Regex("""^https?://(?:www\.)?xiaophim\.[^/]+""", RegexOption.IGNORE_CASE),
            mainUrl
        )
    }

    private suspend fun ensureDomain(force: Boolean = false) =
        domainUpdater.ensure(http, force) { mainUrl = it }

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

    private fun toSearchResponse(el: Element, isMoviePage: Boolean = false): SearchResponse? {
        val link = el.selectFirst("h4.item-title a, a.v-thumbnail") ?: return null
        val href = fixUrlNull(link.attr("href")) ?: return null
        val title = el.selectFirst("h4.item-title a")?.attr("title")?.trim()?.ifBlank { null }
            ?: el.selectFirst("h4.item-title a")?.text()?.trim()?.ifBlank { null }
            ?: return null
        val img = el.selectFirst("img")
        val poster = fixUrlNull(img?.attr("src")?.ifBlank { null } ?: img?.attr("data-src"))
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
            val seasonsKeyIdx = unescaped.indexOf("\"seasons\":")
            if (seasonsKeyIdx == -1) continue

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
                if (parsed != null) return parsed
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

        val epSub = ep.str("subtitle_url") ?: ""
        val versions = ep.optJSONArray("versions")
        val topM3u8 = ep.str("link_m3u8") ?: ""
        val topEmbed = ep.str("link_embed") ?: ""
        val hasPlayableNon4k = (!topM3u8.contains("secure-play/media4k", ignoreCase = true) &&
            (topM3u8.isNotBlank() || topEmbed.isNotBlank())) ||
            (versions != null && (0 until versions.length()).any { idx ->
                val v = versions.optJSONObject(idx) ?: return@any false
                val m = v.str("link_m3u8") ?: ""
                val e = v.str("link_embed") ?: ""
                !m.contains("secure-play/media4k", ignoreCase = true) && (m.isNotBlank() || e.isNotBlank())
            })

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
                val m3u8 = v.str("link_m3u8") ?: ""
                val embed = v.str("link_embed") ?: ""
                if (hasPlayableNon4k && m3u8.contains("secure-play/media4k", ignoreCase = true)) {
                    continue
                }
                val sub = v.str("subtitle_url") ?: epSub

                val isDub = isDubServer(hint)
                val is4k = is4kServer(hint, m3u8)
                when {
                    is4k && isDub -> k4DubArr.addUniqueSource(seenK4Dub, vName, m3u8, embed, "")
                    is4k && !isDub -> k4SubArr.addUniqueSource(seenK4Sub, vName, m3u8, embed, sub)
                    !is4k && isDub -> hdDubArr.addUniqueSource(seenHdDub, vName, m3u8, embed, "")
                    else -> hdSubArr.addUniqueSource(seenHdSub, vName, m3u8, embed, sub)
                }
            }
        }

        val topKey = topM3u8.ifBlank { topEmbed }
        if (topKey.isNotBlank() &&
            !(hasPlayableNon4k && topM3u8.contains("secure-play/media4k", ignoreCase = true)) &&
            !seenHdDub.contains(topKey) && !seenK4Dub.contains(topKey)
        ) {
            if (is4kServer("", topM3u8)) {
                k4SubArr.addUniqueSource(seenK4Sub, "Server 4K", topM3u8, topEmbed, epSub)
            } else {
                hdSubArr.addUniqueSource(seenHdSub, "Server Chính", topM3u8, topEmbed, epSub)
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
                    val assignedSeason = nextSeasonIndex++
                    eps.forEach { it.season = assignedSeason }
                    allEpisodes.addAll(eps)
                    seasonNames.add(SeasonData(assignedSeason, groupLabel))
                }
            }
        }

        val rawType = (movie?.str("type") ?: "").lowercase()
        val isMovieForTmdb = rawType == "single" || rawType == "1" || rawType == "movie" ||
            allEpisodes.all { it.name == "Full" }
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
            isSingleMovie = (isSingle && allEpisodes.size == 1)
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

        var found = false
        val emittedSubs = HashSet<String>()
        data class PreparedSource(
            val label: String,
            val m3u8: String,
            val embed: String,
            val sub: String
        )

        val prepared = ArrayList<PreparedSource>(sources.length())
        for (i in 0 until sources.length()) {
            val src = sources.optJSONObject(i) ?: continue
            val label = src.str("name") ?: "Server ${i + 1}"
            val rawM3u8 = src.str("m3u8") ?: ""
            val embed = src.str("embed") ?: ""
            val sub = src.str("sub") ?: ""
            val m3u8 = rawM3u8.ifBlank {
                val fromQuery = Regex("""[?&]url=([^&]+)""").find(embed)?.groupValues?.getOrNull(1)
                    ?.let { raw -> runCatching { java.net.URLDecoder.decode(raw, "UTF-8") }.getOrNull() }
                    ?.takeIf { it.startsWith("http", ignoreCase = true) }
                when {
                    !fromQuery.isNullOrBlank() -> fromQuery
                    embed.contains("streamvsmov.com/video/", ignoreCase = true) ->
                        "${embed.substringBefore('?').trimEnd('/')}/master.m3u8"
                    else -> ""
                }
            }
            prepared.add(PreparedSource(label, m3u8, embed, sub))
        }

        // Chỉ probe streamvsmov khi có server khác dự phòng để tự đẩy host đang timeout/chết xuống dưới
        val hasAltSource = prepared.any {
            val u = it.m3u8.ifBlank { it.embed }.lowercase()
            u.startsWith("http") && !u.contains("streamvsmov") && !u.contains("secure-play/media4k")
        }
        val deadVsmovHosts = HashSet<String>()
        if (hasAltSource) {
            val hostSamples = LinkedHashMap<String, String>()
            for (item in prepared) {
                val u = item.m3u8
                if (!u.contains("streamvsmov", ignoreCase = true)) continue
                val host = u.toHttpUrlOrNull()?.host?.lowercase() ?: continue
                if (!hostSamples.containsKey(host)) hostSamples[host] = u
            }
            if (hostSamples.isNotEmpty()) {
                val probeResults = hostSamples.entries.toList().amap { (host, url) ->
                    host to isStreamVsmovAlive(url)
                }
                for ((host, alive) in probeResults) {
                    if (!alive) deadVsmovHosts.add(host)
                }
            }
        }

        // Ưu tiên 4K khả dụng lên đầu, kế đến 1080p / streamvsmov còn sống / 720p; đẩy host treo & secure-play xuống cuối
        val sourceList = prepared.sortedByDescending { item ->
            val u = item.m3u8.ifBlank { item.embed }.lowercase()
            val isSecure4k = u.contains("secure-play/media4k")
            val isVsmov = u.contains("streamvsmov")
            val isDeadVsmov = isVsmov && (u.toHttpUrlOrNull()?.host?.lowercase() in deadVsmovHosts)
            val isPlayable4k = !isSecure4k && !isDeadVsmov && is4kServer(item.label, u)
            val resScore = resolutionFromHint(item.label, u)
            when {
                isPlayable4k && isVsmov -> 260
                isPlayable4k -> 250
                isSecure4k -> 1
                isDeadVsmov -> 10
                resScore >= 1080 && isVsmov -> 210
                resScore >= 1080 -> 200
                resScore == 0 && isVsmov -> 190
                resScore == 0 -> 180
                resScore >= 720 -> 120
                resScore >= 480 -> 80
                else -> 40
            }
        }

        val embedOnly = ArrayList<String>()
        for (item in sourceList) {
            val label = item.label
            val m3u8 = item.m3u8
            val embed = item.embed
            val sub = item.sub

            if (sub.startsWith("http") && emittedSubs.add(sub)) {
                subtitleCallback(newSubtitleFile("Vietnamese", sub))
            }

            if (m3u8.startsWith("http")) {
                val reqHeaders = mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to "$mainUrl/"
                )
                val useProxy = !isCasting && !m3u8.contains("secure-play/media4k", ignoreCase = true)
                val playUrl = if (useProxy) HlsStreamProxy.wrapM3u8(m3u8, reqHeaders, optimizedClient, prewarm = !found) else m3u8
                val qHint = resolutionFromHint(label, m3u8)
                callback(
                    newExtractorLink(
                        source = name,
                        name = "$name • $label",
                        url = playUrl,
                        type = ExtractorLinkType.M3U8
                    ) {
                        this.referer = if (playUrl == m3u8) "$mainUrl/" else ""
                        this.quality = when {
                            is4kServer(label, m3u8) -> Qualities.P2160.value
                            qHint == 1080 -> Qualities.P1080.value
                            qHint == 720 -> Qualities.P720.value
                            qHint == 480 -> Qualities.P480.value
                            qHint == 360 -> Qualities.P360.value
                            else -> Qualities.P1080.value
                        }
                        this.headers = if (playUrl == m3u8) reqHeaders else emptyMap()
                    }
                )
                found = true
            } else if (embed.startsWith("http") && !embed.contains("secure-play/media4k", ignoreCase = true)) {
                embedOnly.add(embed)
            }
        }
        if (!found && embedOnly.isNotEmpty()) {
            val extResults = embedOnly.amap { embedUrl ->
                if (embedUrl.contains("streamc", ignoreCase = true)) {
                    val decUrl = StreamcDecryptor.resolve(http, embedUrl, mainUrl)
                    if (decUrl != null) {
                        val reqHeaders = mapOf("User-Agent" to CHROME_UA, "Referer" to embedUrl)
                        val playUrl = if (isCasting) decUrl else HlsStreamProxy.wrapM3u8(decUrl, reqHeaders, optimizedClient, prewarm = true)
                        callback(
                            newExtractorLink(name, "$name • StreamC", playUrl, ExtractorLinkType.M3U8) {
                                this.referer = if (playUrl == decUrl) embedUrl else ""
                                this.quality = Qualities.P1080.value
                                this.headers = if (playUrl == decUrl) reqHeaders else emptyMap()
                            }
                        )
                        return@amap true
                    }
                }
                runCatching { loadExtractor(embedUrl, "$mainUrl/", subtitleCallback, callback) }.getOrDefault(false)
            }
            if (extResults.any { it }) found = true
        }
        return found
    }
}
