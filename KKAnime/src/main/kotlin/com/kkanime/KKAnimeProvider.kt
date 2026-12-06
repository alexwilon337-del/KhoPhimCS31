package com.kkanime

import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.LoadResponse.Companion.addImdbId
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import okhttp3.Dns
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONArray
import org.json.JSONObject
import java.net.Inet4Address
import java.net.InetAddress
import java.net.URLEncoder
import java.net.UnknownHostException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

class KKAnimeProvider : MainAPI() {

    companion object {
        private const val CHROME_UA =
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        private const val DEFAULT_CDN_IMAGE = "https://phimimg.com"
    }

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

    private val domainConfigUrl =
        "https://raw.githubusercontent.com/alexwilon337-del/KhoPhimCS31/master/domains.json"
    private val domainConfigKey = "kkanime"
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
                return sysAddrs.sortedBy { if (it is Inet4Address) 0 else 1 }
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

    private val apiHeaders = mapOf(
        "User-Agent" to CHROME_UA,
        "Accept" to "application/json"
    )

    private fun JSONObject.str(key: String): String? {
        if (isNull(key)) return null
        return optString(key).trim().takeIf { it.isNotEmpty() }
    }

    private fun resolveImage(raw: String?, cdnBase: String): String? {
        val clean = raw?.trim()?.takeIf { it.isNotEmpty() } ?: return null
        return if (clean.startsWith("http")) clean else "${cdnBase.trimEnd('/')}/${clean.trimStart('/')}"
    }

    private suspend fun ensureDomain(force: Boolean = false) {
        val now = System.currentTimeMillis()
        if (!force) {
            if (lastDomainCheck == 0L) lastDomainCheck = now
            return
        }
        if (now - lastDomainCheck < 60 * 1000L) return
        try {
            val cfg = http.get("$domainConfigUrl?t=$now", timeout = 3L)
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
        "danh-sach/hoat-hinh" to "Hoạt Hình Mới",
        "danh-sach/hoat-hinh?sort_lang=thuyet-minh" to "Anime Thuyết Minh",
        "danh-sach/hoat-hinh?sort_lang=long-tieng" to "Anime Lồng Tiếng",
        "danh-sach/hoat-hinh?country=nhat-ban" to "Anime Nhật Bản",
        "danh-sach/hoat-hinh?country=trung-quoc" to "Hoạt Hình Trung Quốc",
        "danh-sach/hoat-hinh?country=au-my" to "Hoạt Hình Âu Mỹ"
    )

    private fun isDubText(text: String): Boolean {
        val lower = text.lowercase()
        return listOf("thuyết minh", "thuyet minh", "lồng tiếng", "long tieng", "dub")
            .any { lower.contains(it) }
    }

    private fun parseSearchItems(data: JSONObject): List<SearchResponse> {
        val cdnBase = data.str("APP_DOMAIN_CDN_IMAGE") ?: DEFAULT_CDN_IMAGE
        val items = data.optJSONArray("items") ?: return emptyList()
        val list = ArrayList<SearchResponse>(items.length())
        for (i in 0 until items.length()) {
            val item = items.optJSONObject(i) ?: continue
            val slug = item.str("slug") ?: continue
            val title = item.str("name") ?: continue
            val poster = resolveImage(item.str("poster_url") ?: item.str("thumb_url"), cdnBase)
            val langText = item.str("lang") ?: ""
            val epCurr = item.str("episode_current") ?: ""
            val epNum = Regex("""(\d+)""").find(epCurr)?.groupValues?.getOrNull(1)?.toIntOrNull()
            val hasDub = isDubText(langText)
            val hasSub = !hasDub || langText.contains("vietsub", ignoreCase = true)
            val tvType = if (item.str("type") == "single") TvType.AnimeMovie else TvType.Anime

            list.add(
                newAnimeSearchResponse(title, "$mainUrl/phim/$slug", tvType) {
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

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        val sep = if (request.data.contains("?")) "&" else "?"
        val text = try {
            http.get("$mainUrl/v1/api/${request.data}${sep}page=$page", headers = apiHeaders, timeout = 8L).text
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get("$mainUrl/v1/api/${request.data}${sep}page=$page", headers = apiHeaders, timeout = 8L).text
        }
        val data = JSONObject(text).optJSONObject("data")
            ?: return newHomePageResponse(request.name, emptyList(), false)
        val items = parseSearchItems(data)
        val pagination = data.optJSONObject("params")?.optJSONObject("pagination")
        val currPage = pagination?.optInt("currentPage", page) ?: page
        val totalPages = pagination?.optInt("totalPages", currPage) ?: currPage
        return newHomePageResponse(request.name, items, currPage < totalPages || items.size >= 20)
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val encoded = URLEncoder.encode(query, "UTF-8")
        val text = try {
            http.get(
                "$mainUrl/v1/api/tim-kiem?keyword=$encoded&limit=24",
                headers = apiHeaders,
                timeout = 8L
            ).text
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get(
                "$mainUrl/v1/api/tim-kiem?keyword=$encoded&limit=24",
                headers = apiHeaders,
                timeout = 8L
            ).text
        }
        val data = JSONObject(text).optJSONObject("data") ?: return emptyList()
        return parseSearchItems(data)
    }

    override suspend fun load(url: String): LoadResponse? {
        val slug = url.trimEnd('/').substringAfterLast("/")
        val text = try {
            http.get("$mainUrl/phim/$slug", headers = apiHeaders, timeout = 8L).text
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get("$mainUrl/phim/$slug", headers = apiHeaders, timeout = 8L).text
        }
        val root = JSONObject(text)
        val movie = root.optJSONObject("movie") ?: return null

        val title = movie.str("name") ?: return null
        val poster = resolveImage(movie.str("poster_url") ?: movie.str("thumb_url"), DEFAULT_CDN_IMAGE)
        val background = resolveImage(movie.str("thumb_url") ?: movie.str("poster_url"), DEFAULT_CDN_IMAGE)
        val plot = movie.str("content")?.let { org.jsoup.Jsoup.parse(it).text() }
        val year = movie.optInt("year", 0).takeIf { it > 1900 }

        val tags = ArrayList<String>()
        movie.optJSONArray("category")?.let { cats ->
            for (i in 0 until cats.length()) {
                cats.optJSONObject(i)?.str("name")?.let { tags.add(it) }
            }
        }
        val actors = ArrayList<ActorData>()
        movie.optJSONArray("actor")?.let { arr ->
            for (i in 0 until arr.length()) {
                val a = arr.optString(i).trim()
                if (a.isNotEmpty() && a != "null" && a != "Đang cập nhật") {
                    actors.add(ActorData(Actor(a)))
                }
            }
        }

        val tmdbObj = movie.optJSONObject("tmdb")
        val seasonHint = tmdbObj?.optInt("season", 0)?.takeIf { it > 0 } ?: 1
        val imdbId = movie.optJSONObject("imdb")?.str("id")?.takeIf { it.startsWith("tt") }

        val subMap = LinkedHashMap<String, JSONArray>()
        val dubMap = LinkedHashMap<String, JSONArray>()
        val allLinks = JSONArray()

        val servers = root.optJSONArray("episodes")
        if (servers != null) {
            for (sIdx in 0 until servers.length()) {
                val sv = servers.optJSONObject(sIdx) ?: continue
                val svName = sv.str("server_name") ?: "Server ${sIdx + 1}"
                val targetMap = if (isDubText(svName)) dubMap else subMap
                val items = sv.optJSONArray("server_data") ?: continue
                for (eIdx in 0 until items.length()) {
                    val ep = items.optJSONObject(eIdx) ?: continue
                    val epName = ep.str("name") ?: "${eIdx + 1}"
                    val m3u8 = ep.str("link_m3u8") ?: ""
                    val embed = ep.str("link_embed") ?: ""
                    if (m3u8.isEmpty() && embed.isEmpty()) continue
                    val linkObj = JSONObject().apply {
                        put("server", svName)
                        put("m3u8", m3u8)
                        put("embed", embed)
                    }
                    targetMap.getOrPut(epName) { JSONArray() }.put(linkObj)
                    allLinks.put(linkObj)
                }
            }
        }

        val isSingle = movie.str("type") == "single" && subMap.size <= 1 && dubMap.size <= 1
        if (isSingle && allLinks.length() > 0 && (subMap.isEmpty() || dubMap.isEmpty())) {
            return newMovieLoadResponse(title, url, TvType.AnimeMovie, allLinks.toString()) {
                this.posterUrl = poster
                this.backgroundPosterUrl = background
                this.plot = plot
                this.year = year
                this.tags = tags
                this.actors = actors
                if (imdbId != null) addImdbId(imdbId)
            }
        }

        fun buildEpisodes(map: Map<String, JSONArray>): List<Episode> {
            val eps = ArrayList<Episode>(map.size)
            for ((epName, links) in map) {
                val epNum = Regex("""(\d+)""").find(epName)?.groupValues?.getOrNull(1)?.toIntOrNull()
                val label = when {
                    epName.equals("Full", ignoreCase = true) -> "Full"
                    epName.all { it.isDigit() } -> "Tập $epName"
                    else -> epName
                }
                eps.add(
                    newEpisode(links.toString()) {
                        this.name = label
                        this.episode = epNum ?: (eps.size + 1)
                        this.season = seasonHint
                    }
                )
            }
            return eps.sortedBy { it.episode ?: Int.MAX_VALUE }
        }

        val dubEpisodes = buildEpisodes(dubMap)
        val subEpisodes = buildEpisodes(subMap)

        return newAnimeLoadResponse(title, url, TvType.Anime) {
            this.engName = movie.str("origin_name")
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = plot
            this.year = year
            this.tags = tags
            this.actors = actors
            if (imdbId != null) addImdbId(imdbId)
            if (dubEpisodes.isNotEmpty()) addEpisodes(DubStatus.Dubbed, dubEpisodes)
            if (subEpisodes.isNotEmpty()) addEpisodes(DubStatus.Subbed, subEpisodes)
        }
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val arr = try {
            JSONArray(data)
        } catch (_: Exception) {
            return false
        }

        var found = false
        for (i in 0 until arr.length()) {
            val obj = arr.optJSONObject(i) ?: continue
            val serverName = obj.str("server") ?: "Server ${i + 1}"
            val m3u8 = obj.str("m3u8") ?: ""
            val embed = obj.str("embed") ?: ""

            if (m3u8.startsWith("http")) {
                callback(
                    newExtractorLink(
                        source = name,
                        name = "$name • $serverName",
                        url = m3u8,
                        type = ExtractorLinkType.M3U8
                    ) {
                        this.referer = ""
                        this.quality = Qualities.P1080.value
                        this.headers = mapOf("User-Agent" to CHROME_UA)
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
