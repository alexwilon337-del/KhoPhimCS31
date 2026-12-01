package com.xiaophim

import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.LoadResponse.Companion.addImdbId
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import okhttp3.Dns
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONArray
import org.json.JSONObject
import org.jsoup.nodes.Element
import java.net.InetAddress
import java.net.URLEncoder
import java.net.UnknownHostException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

class XiaoPhimProvider : MainAPI() {

    companion object {
        private const val CHROME_UA =
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    }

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

    private val domainConfigUrl =
        "https://raw.githubusercontent.com/alexwilon337-del/KhoPhimCS31/master/domains.json"
    private val domainConfigKey = "xiaophim"
    private var lastDomainCheck = 0L

    private val dohCache = ConcurrentHashMap<String, Pair<Long, List<InetAddress>>>()

    private val dohQueryClient: OkHttpClient by lazy {
        OkHttpClient.Builder()
            .dns(Dns.SYSTEM)
            .connectTimeout(5, TimeUnit.SECONDS)
            .readTimeout(5, TimeUnit.SECONDS)
            .build()
    }

    private val dohDns = object : Dns {
        override fun lookup(hostname: String): List<InetAddress> {
            if (hostname == "1.1.1.1" || hostname == "8.8.8.8" || hostname == "localhost") {
                return Dns.SYSTEM.lookup(hostname)
            }
            val now = System.currentTimeMillis()
            dohCache[hostname]?.let { (ts, addrs) ->
                if (now - ts < 5 * 60 * 1000L && addrs.isNotEmpty()) return addrs
            }
            val sysAddrs = try {
                Dns.SYSTEM.lookup(hostname)
            } catch (_: UnknownHostException) {
                emptyList()
            }
            if (sysAddrs.isNotEmpty() && sysAddrs.none { it.isLoopbackAddress || it.isAnyLocalAddress }) {
                return sysAddrs
            }
            val dohAddrs = resolveViaDoh(hostname)
            if (dohAddrs.isNotEmpty()) {
                dohCache[hostname] = now to dohAddrs
                return dohAddrs
            }
            if (sysAddrs.isNotEmpty()) return sysAddrs
            throw UnknownHostException("Unable to resolve host \"$hostname\" via system DNS or DoH")
        }
    }

    private fun resolveViaDoh(hostname: String): List<InetAddress> {
        val encoded = URLEncoder.encode(hostname, "UTF-8")
        val endpoints = listOf(
            "https://1.1.1.1/dns-query?name=$encoded&type=A",
            "https://8.8.8.8/resolve?name=$encoded&type=A"
        )
        for (url in endpoints) {
            try {
                val req = Request.Builder()
                    .url(url)
                    .header("Accept", "application/dns-json")
                    .build()
                dohQueryClient.newCall(req).execute().use { resp ->
                    if (!resp.isSuccessful) continue
                    val body = resp.body?.string() ?: continue
                    val answers = JSONObject(body).optJSONArray("Answer") ?: continue
                    val addrs = mutableListOf<InetAddress>()
                    for (i in 0 until answers.length()) {
                        val ans = answers.optJSONObject(i) ?: continue
                        if (ans.optInt("type") == 1) {
                            val ip = ans.optString("data").trim()
                            if (ip.isNotEmpty()) {
                                runCatching { InetAddress.getByName(ip) }.getOrNull()?.let { addrs.add(it) }
                            }
                        }
                    }
                    if (addrs.isNotEmpty()) return addrs
                }
            } catch (_: Exception) {
            }
        }
        return emptyList()
    }

    private val http: Requests by lazy {
        val client = app.baseClient.newBuilder()
            .dns(dohDns)
            .build()
        Requests(client)
    }

    private val headers get() = mapOf(
        "User-Agent" to CHROME_UA,
        "Referer" to "$mainUrl/"
    )

    private suspend fun ensureDomain() {
        val now = System.currentTimeMillis()
        if (lastDomainCheck != 0L && now - lastDomainCheck < 10 * 60 * 1000L) return
        try {
            val cfg = http.get("$domainConfigUrl?t=$now", timeout = 10L)
                .parsedSafe<Map<String, String>>()
            val d = cfg?.get(domainConfigKey)?.trim()?.trimEnd('/')
            if (!d.isNullOrBlank() && d.startsWith("http")) {
                mainUrl = d
                lastDomainCheck = now
            }
        } catch (_: Exception) {
        }
    }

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

    private fun JSONObject.str(key: String): String? {
        if (isNull(key)) return null
        return optString(key).trim().takeIf { it.isNotEmpty() }
    }

    private fun toSearchResponse(el: Element): SearchResponse? {
        val link = el.selectFirst("h4.item-title a, a.v-thumbnail") ?: return null
        val href = fixUrlNull(link.attr("href")) ?: return null
        val title = el.selectFirst("h4.item-title a")?.attr("title")?.trim()?.ifBlank { null }
            ?: el.selectFirst("h4.item-title a")?.text()?.trim()?.ifBlank { null }
            ?: return null
        val img = el.selectFirst("img")
        val poster = fixUrlNull(img?.attr("src")?.ifBlank { null } ?: img?.attr("data-src"))
        val badgeText = el.selectFirst(".pin-new strong")?.text()?.trim() ?: ""
        val epNum = Regex("\\d+").find(badgeText)?.value?.toIntOrNull()

        return newAnimeSearchResponse(title, href, TvType.TvSeries) {
            this.posterUrl = poster
            if (epNum != null) {
                addDubStatus(dubExist = false, subExist = true, subEpisodes = epNum)
            }
        }
    }

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        ensureDomain()
        val sep = if (request.data.contains("?")) "&" else "?"
        val doc = http.get("$mainUrl${request.data}${sep}page=$page", headers = headers, timeout = 15L).document
        val items = doc.select(".sw-item").mapNotNull { toSearchResponse(it) }
        val hasNext = items.size >= 24
        return newHomePageResponse(request.name, items, hasNext)
    }

    override suspend fun search(query: String): List<SearchResponse> {
        ensureDomain()
        val encoded = URLEncoder.encode(query, "UTF-8")
        val text = http.get(
            "$mainUrl/api/search?q=$encoded",
            headers = headers + ("Accept" to "application/json"),
            timeout = 15L
        ).text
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
                rawType == "single" -> TvType.Movie
                rawType == "hoathinh" -> TvType.Anime
                else -> TvType.TvSeries
            }
            val epCurr = m.str("episode_current") ?: ""
            val epNum = Regex("""(\d+)""").find(epCurr)?.groupValues?.getOrNull(1)?.toIntOrNull()

            list.add(
                newAnimeSearchResponse(title, "$mainUrl/phim/$slug", tvType) {
                    this.posterUrl = poster
                    if (epNum != null && tvType != TvType.Movie) {
                        addDubStatus(dubExist = false, subExist = true, subEpisodes = epNum)
                    }
                }
            )
        }
        return list
    }

    /**
     * Trích xuất JSON object của phim (chứa mảng `seasons`) từ script `self.__next_f.push([1,"..."])` của Next.js.
     */
    private fun extractMovieJsonFromHtml(doc: org.jsoup.nodes.Document): JSONObject? {
        val pushRegex = Regex("""self\.__next_f\.push\(\[1,(".*")\]\)""", RegexOption.DOT_MATCHES_ALL)
        for (script in doc.select("script")) {
            val data = script.data()
            if (!data.contains("seasons")) continue
            val m = pushRegex.find(data) ?: continue
            val rawLiteral = m.groupValues[1]
            val unescaped = try {
                JSONArray("[$rawLiteral]").getString(0)
            } catch (_: Exception) {
                continue
            }
            val seasonsKeyIdx = unescaped.indexOf("\"seasons\":")
            if (seasonsKeyIdx == -1) continue

            // Lùi về dấu `{` mở của object chứa `"seasons":`
            var depth = 0
            var startIdx = -1
            var inStr = false
            var escape = false
            // Tìm từ đầu chunk các `{` ở cùng cấp với `"seasons":` bằng cách quét xuôi tới `seasonsKeyIdx`
            val stack = ArrayDeque<Int>()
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
            startIdx = stack.lastOrNull() ?: continue

            // Quét xuôi từ `startIdx` để tìm dấu `}` đóng cân bằng
            depth = 0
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
                return try {
                    JSONObject(unescaped.substring(startIdx, endIdx + 1))
                } catch (_: Exception) {
                    null
                }
            }
        }
        return null
    }

    private fun isDubLabel(label: String): Boolean {
        val lower = label.lowercase()
        return listOf(
            "thuyết minh", "thuyet minh", "thuyetminh",
            "lồng tiếng", "long tieng", "longtieng",
            "dubbed", "voice", "tm"
        ).any { kw ->
            if (kw == "tm") Regex("""\btm\b""").containsMatchIn(lower) else lower.contains(kw)
        }
    }

    private fun buildSplitEpisodePayloads(ep: JSONObject): Pair<String?, String?> {
        val subSources = JSONArray()
        val dubSources = JSONArray()
        val seenSubUrls = HashSet<String>()
        val seenDubUrls = HashSet<String>()

        fun addTo(
            arr: JSONArray,
            seen: HashSet<String>,
            name: String,
            m3u8: String,
            embed: String,
            sub: String
        ) {
            val key = m3u8.ifBlank { embed }
            if (key.isBlank() || !seen.add(key)) return
            arr.put(
                JSONObject().apply {
                    put("name", name)
                    put("m3u8", m3u8)
                    put("embed", embed)
                    put("sub", sub)
                }
            )
        }

        val epSub = ep.str("subtitle_url") ?: ""
        val versions = ep.optJSONArray("versions")
        if (versions != null) {
            for (i in 0 until versions.length()) {
                val v = versions.optJSONObject(i) ?: continue
                val vName = v.str("name")
                    ?: v.str("display_name")
                    ?: v.str("server_name")
                    ?: "Server ${i + 1}"
                val hintLabel = listOfNotNull(
                    v.str("name"),
                    v.str("display_name"),
                    v.str("server_name")
                ).joinToString(" ")
                val m3u8 = v.str("link_m3u8") ?: ""
                val embed = v.str("link_embed") ?: ""
                val sub = v.str("subtitle_url") ?: epSub
                // Bỏ qua link 4K khóa phiên/XOR của web nếu đã có hoặc sẽ có link khác
                if (m3u8.contains("secure-play/media4k", ignoreCase = true)) continue

                if (isDubLabel(hintLabel)) {
                    addTo(dubSources, seenDubUrls, vName, m3u8, embed, "")
                } else {
                    addTo(subSources, seenSubUrls, vName, m3u8, embed, sub)
                }
            }
        }

        val topM3u8 = ep.str("link_m3u8") ?: ""
        val topEmbed = ep.str("link_embed") ?: ""
        if (!topM3u8.contains("secure-play/media4k", ignoreCase = true)) {
            if (subSources.length() == 0 && dubSources.length() == 0) {
                addTo(subSources, seenSubUrls, "Server Chính", topM3u8, topEmbed, epSub)
            } else if (subSources.length() > 0 && seenSubUrls.add(topM3u8.ifBlank { topEmbed })) {
                val key = topM3u8.ifBlank { topEmbed }
                if (key.isNotBlank() && !seenDubUrls.contains(key)) {
                    subSources.put(
                        JSONObject().apply {
                            put("name", "Server Chính")
                            put("m3u8", topM3u8)
                            put("embed", topEmbed)
                            put("sub", epSub)
                        }
                    )
                }
            }
        }

        val subPayload = if (subSources.length() > 0) {
            JSONObject().apply { put("sources", subSources) }.toString()
        } else null
        val dubPayload = if (dubSources.length() > 0) {
            JSONObject().apply { put("sources", dubSources) }.toString()
        } else null
        return Pair(subPayload, dubPayload)
    }

    override suspend fun load(url: String): LoadResponse? {
        ensureDomain()
        val html = http.get(url, headers = headers, timeout = 15L).text
        val doc = org.jsoup.Jsoup.parse(html)

        val movie = extractMovieJsonFromHtml(doc)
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

        val plot = movie?.str("content")
            ?: doc.selectFirst("meta[name=description]")?.attr("content")?.trim()

        val year = movie?.optInt("year", 0)?.takeIf { it > 1900 }
        val imdbId = movie?.str("imdb_id")?.takeIf { it.startsWith("tt") }
        val rawActors = movie?.str("actor")?.split(",")
            ?.mapNotNull { it.trim().takeIf { a -> a.isNotEmpty() } }
            ?: emptyList()

        val subEpisodes = ArrayList<Episode>()
        val dubEpisodes = ArrayList<Episode>()
        val seasonsArr = movie?.optJSONArray("seasons")
        if (seasonsArr != null) {
            for (sIdx in 0 until seasonsArr.length()) {
                val seasonObj = seasonsArr.optJSONObject(sIdx) ?: continue
                val seasonNum = seasonObj.optInt("season_number", sIdx + 1)
                val epsArr = seasonObj.optJSONArray("episodes") ?: continue
                for (eIdx in 0 until epsArr.length()) {
                    val ep = epsArr.optJSONObject(eIdx) ?: continue
                    val epNum = ep.optInt("episode_number", eIdx + 1)
                    val epRawName = ep.str("name") ?: ""
                    val epLabel = when {
                        epRawName.equals("Full", ignoreCase = true) -> "Full"
                        epRawName.isNotEmpty() && epRawName.all { it.isDigit() } -> "Tập $epRawName"
                        epRawName.isNotEmpty() -> epRawName
                        else -> "Tập $epNum"
                    }
                    val (subPayload, dubPayload) = buildSplitEpisodePayloads(ep)
                    if (subPayload != null) {
                        subEpisodes.add(
                            newEpisode(subPayload) {
                                this.name = epLabel
                                this.episode = epNum
                                this.season = seasonNum
                            }
                        )
                    }
                    if (dubPayload != null) {
                        dubEpisodes.add(
                            newEpisode(dubPayload) {
                                this.name = epLabel
                                this.episode = epNum
                                this.season = seasonNum
                            }
                        )
                    }
                }
            }
        }

        val rawType = (movie?.str("type") ?: "").lowercase()
        val isSingle = (rawType == "single" ||
            (subEpisodes.size <= 1 && dubEpisodes.size <= 1 &&
                (subEpisodes.firstOrNull()?.name == "Full" || dubEpisodes.firstOrNull()?.name == "Full"))) &&
            (seasonsArr?.length() ?: 1) <= 1

        if (isSingle && (subEpisodes.size + dubEpisodes.size == 1)) {
            val onlyEp = subEpisodes.firstOrNull() ?: dubEpisodes.first()
            return newMovieLoadResponse(title, url, TvType.Movie, onlyEp.data) {
                this.posterUrl = poster
                this.backgroundPosterUrl = background
                this.plot = plot
                this.year = year
                if (rawActors.isNotEmpty()) {
                    this.actors = rawActors.map { ActorData(Actor(it)) }
                }
                if (imdbId != null) addImdbId(imdbId)
            }
        }

        val tvType = if (rawType == "hoathinh") TvType.Anime else TvType.TvSeries
        return newAnimeLoadResponse(title, url, tvType) {
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = plot
            this.year = year
            if (rawActors.isNotEmpty()) {
                this.actors = rawActors.map { ActorData(Actor(it)) }
            }
            if (imdbId != null) addImdbId(imdbId)
            if (dubEpisodes.isNotEmpty()) {
                addEpisodes(DubStatus.Dubbed, dubEpisodes)
            }
            if (subEpisodes.isNotEmpty()) {
                addEpisodes(DubStatus.Subbed, subEpisodes)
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

        for (i in 0 until sources.length()) {
            val src = sources.optJSONObject(i) ?: continue
            val label = src.str("name") ?: "Server ${i + 1}"
            val rawM3u8 = src.str("m3u8") ?: ""
            val embed = src.str("embed") ?: ""
            val sub = src.str("sub") ?: ""

            val m3u8 = rawM3u8.ifBlank {
                Regex("""[?&]url=(https?://[^&]+)""").find(embed)?.groupValues?.getOrNull(1)
                    ?.let { java.net.URLDecoder.decode(it, "UTF-8") } ?: ""
            }

            if (sub.startsWith("http") &&
                !sub.contains("secure-play/media4k", ignoreCase = true) &&
                emittedSubs.add(sub)
            ) {
                subtitleCallback(newSubtitleFile("Vietnamese", sub))
            }

            if (m3u8.startsWith("http")) {
                callback(
                    newExtractorLink(
                        source = name,
                        name = "$name • $label",
                        url = m3u8,
                        type = ExtractorLinkType.M3U8
                    ) {
                        this.referer = "$mainUrl/"
                        this.quality = Qualities.P1080.value
                    }
                )
                found = true
            } else if (embed.startsWith("http")) {
                if (loadExtractor(embed, "$mainUrl/", subtitleCallback, callback)) {
                    found = true
                }
            }
        }
        return found
    }
}
