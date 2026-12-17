package com.nguonc

import android.util.Base64
import com.khophim.common.DohDns
import com.khophim.common.EpisodeProgressHelper
import com.khophim.common.HlsStreamProxy
import com.khophim.common.TmdbCreditsHelper
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.LoadResponse.Companion.addImdbId
import com.lagradost.cloudstream3.network.WebViewResolver
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.net.URLEncoder
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

// Nguồn C (phim.nguonc.com) - dùng API JSON công khai, không cần đăng ký hay khóa API.
class NguonCProvider : MainAPI() {

    companion object {
        private const val CHROME_UA =
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    }

    override var mainUrl = "https://phim.nguonc.com"
    private val domainConfigUrl =
        "https://raw.githubusercontent.com/alexwilon337-del/KhoPhimCS31/master/domains.json"
    private val domainConfigKey = "nguonc"
    @Volatile
    private var lastDomainCheck = 0L

    private val domainCheckLock = Any()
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

    // Đọc chuỗi từ JSON, trả về null nếu rỗng hoặc là null
    private fun JSONObject.str(key: String): String? {
        if (isNull(key)) return null
        return optString(key).trim().takeIf { it.isNotEmpty() }
    }

    private suspend fun ensureDomain(force: Boolean = false) {
        val now = System.currentTimeMillis()
        synchronized(domainCheckLock) {
            if (!force) {
                if (lastDomainCheck == 0L) lastDomainCheck = now
                return
            }
            if (now - lastDomainCheck < 60 * 1000L) return
            lastDomainCheck = now
        }
        try {
            val cfg = http.get("$domainConfigUrl?t=$now", timeout = 3L)
                .parsedSafe<Map<String, String>>()
            val d = cfg?.get(domainConfigKey)?.trim()?.trimEnd('/')
            if (!d.isNullOrBlank() && d.startsWith("http")) {
                mainUrl = d
            }
        } catch (_: Exception) {
        }
    }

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
        fallbackCasts: List<String>
    ): ResolvedMeta {
        val origName = movie.str("original_name")
        val tmdbObj = movie.optJSONObject("tmdb")
        val tmdbId = tmdbObj?.optInt("id", 0) ?: 0
        val tmdbType = tmdbObj?.str("type")?.lowercase()
        val imdbId = movie.optJSONObject("imdb")?.str("id")?.takeIf { it.startsWith("tt") }
        val actors = TmdbCreditsHelper.fetchCast(
            http = http,
            tmdbId = tmdbId,
            isMovie = (tmdbType == "movie"),
            fallbackNames = fallbackCasts
        )

        val engName = origName?.takeIf { isMostlyAsciiLatin(it) }
        val japName = origName?.takeIf { !isMostlyAsciiLatin(it) }

        return ResolvedMeta(
            actors = actors,
            tmdbId = tmdbId,
            tmdbType = tmdbType,
            imdbId = imdbId,
            engName = engName,
            japName = japName
        )
    }

    private fun LoadResponse.applyMetadataIds(meta: ResolvedMeta) {
        if (!meta.imdbId.isNullOrBlank()) {
            addImdbId(meta.imdbId)
        }
        if (meta.tmdbId > 0) {
            val prefix = LoadResponse.simklIdPrefix
            LoadResponse.addIdToString(
                this.syncData[prefix],
                SimklSyncServices.Tmdb,
                meta.tmdbId.toString()
            )?.let { this.syncData[prefix] = it }
        }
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
        val poster = fixUrlNull(item.str("poster_url") ?: item.str("thumb_url"))
        val total = item.optInt("total_episodes", 1)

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
        val total = item.optInt("total_episodes", 1)
        if (total <= 1) return false
        val cur = (item.str("current_episode") ?: "").lowercase()
        if (cur.contains("hoàn tất") || cur.contains("hoan tat") || cur.contains("full")) return false
        val epNum = Regex("\\d+").find(cur)?.value?.toIntOrNull()
        if (epNum != null && epNum >= total) return false
        return true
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
            return newHomePageResponse(request.name, results, hasNext = hasMore && results.isNotEmpty())
        }

        val mappedPath = when (reqData) {
            "quoc-gia/au-my" -> "quoc-gia/my"
            else -> reqData
        }
        val json = apiGet("/api/films/$mappedPath?page=$page")
        val items = if (json != null) parseItems(json) else emptyList()
        val paginate = json?.optJSONObject("paginate")
        val hasNext = if (paginate != null) {
            paginate.optInt("current_page", page) < paginate.optInt("total_page", page)
        } else {
            items.isNotEmpty()
        }
        return newHomePageResponse(request.name, items, hasNext)
    }

    // ---------- Tìm kiếm ----------

    override suspend fun search(query: String): List<SearchResponse> {
        val keyword = URLEncoder.encode(query, "UTF-8")
        val json = apiGet("/api/films/search?keyword=$keyword") ?: return emptyList()
        return parseItems(json)
    }

    // ---------- Trang chi tiết phim ----------

    override suspend fun load(url: String): LoadResponse? {
        val slug = url.trimEnd('/').substringAfterLast("/").substringBefore("?")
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

        // Gom các tập: mỗi tập có thể có nhiều server, tách riêng Thuyết minh và Vietsub
        val dubMap = LinkedHashMap<String, JSONArray>()
        val subMap = LinkedHashMap<String, JSONArray>()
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
                    target.getOrPut(epName) { JSONArray() }.put(link)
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
            fallbackCasts = rawActors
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

    private fun buildEpisodes(map: Map<String, JSONArray>, season: Int?): List<Episode> {
        val list = ArrayList<Episode>()
        for ((epName, links) in map) {
            val number = Regex("\\d+").find(epName)?.value?.toIntOrNull()
            val label = if (epName.all { it.isDigit() }) "Tập $epName" else epName
            list.add(
                newEpisode(links.toString()) {
                    this.name = label
                    this.episode = number ?: 1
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

    private fun hexToBytes(hex: String): ByteArray {
        val len = hex.length
        val data = ByteArray(len / 2)
        for (i in 0 until len step 2) {
            data[i / 2] = ((Character.digit(hex[i], 16) shl 4) + Character.digit(hex[i + 1], 16)).toByte()
        }
        return data
    }

    private fun decodeBase64(base64: String): ByteArray {
        return try {
            Base64.decode(base64, Base64.DEFAULT)
        } catch (e: Throwable) {
            java.util.Base64.getDecoder().decode(base64)
        }
    }

    private val embedCache = ConcurrentHashMap<String, Pair<Long, String>>()
    private val emitLock = Any()

    private suspend fun resolveEmbed(embedUrl: String): String? {
        val now = System.currentTimeMillis()
        embedCache[embedUrl]?.let { (ts, cachedUrl) ->
            if (now - ts < 45 * 60 * 1000L) return cachedUrl
        }
        return try {
            val host = Regex("""^(https?://[^/]+)""").find(embedUrl)?.groupValues?.getOrNull(1)
                ?: embedUrl.substringBefore("/embed.php")
            val postBody = JSONObject().apply {
                put("action", "bootstrap")
                put("referrer", "$mainUrl/")
                put("frame_origins", JSONArray().put(mainUrl))
                put("request_grant", true)
                put("playlist_format", "hls")
                put("pretty_url", true)
                put("path_chunks", true)
                put("bootstrap_format", "aesgcm-v1")
            }.toString()

            val mediaType = "application/json".toMediaTypeOrNull()
            val requestBody = postBody.toRequestBody(mediaType)

            val res = http.post(
                embedUrl,
                headers = mapOf(
                    "Accept" to "application/json, */*",
                    "Origin" to host,
                    "User-Agent" to CHROME_UA
                ),
                referer = embedUrl,
                requestBody = requestBody,
                timeout = 6L
            ).text

            val envelope = JSONObject(res)
            if (envelope.optString("format") != "aesgcm-v1") return null
            val ivHex = envelope.optString("iv")
            val dataB64 = envelope.optString("data")
            if (ivHex.isEmpty() || dataB64.isEmpty()) return null

            val aad = "stream-bootstrap-v1\n$embedUrl".toByteArray(Charsets.UTF_8)
            val key = MessageDigest.getInstance("SHA-256").digest(aad)
            val iv = hexToBytes(ivHex)
            val ciphertextWithTag = decodeBase64(dataB64)

            val cipher = Cipher.getInstance("AES/GCM/NoPadding")
            val keySpec = SecretKeySpec(key, "AES")
            val gcmSpec = GCMParameterSpec(128, iv)
            cipher.init(Cipher.DECRYPT_MODE, keySpec, gcmSpec)
            cipher.updateAAD(aad)
            val decryptedBytes = cipher.doFinal(ciphertextWithTag)
            val decryptedJson = JSONObject(String(decryptedBytes, Charsets.UTF_8))

            val playlist = decryptedJson.optJSONObject("preissued")?.optString("playlist")?.takeIf { it.isNotBlank() }
            if (playlist != null) {
                if (embedCache.size >= 120) embedCache.clear()
                embedCache[embedUrl] = now to playlist
            }
            playlist
        } catch (e: Exception) {
            null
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
        } catch (e: Exception) {
            return false
        }

        val items = (0 until arr.length()).mapNotNull { arr.optJSONObject(it) }
        val prewarmed = java.util.concurrent.atomic.AtomicBoolean(false)
        val results = items.amap { obj ->
            val serverName = obj.str("server") ?: name
            val m3u8 = obj.str("m3u8")
            val embed = obj.str("embed")

            if (!m3u8.isNullOrBlank()) {
                val reqHeaders = mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to "$mainUrl/"
                )
                val playUrl = if (isCasting) {
                    m3u8
                } else {
                    HlsStreamProxy.wrapM3u8(m3u8, reqHeaders, optimizedClient, prewarm = prewarmed.compareAndSet(false, true))
                }
                val link = newExtractorLink(
                    source = name,
                    name = serverName,
                    url = playUrl,
                    type = ExtractorLinkType.M3U8
                ) {
                    this.referer = if (playUrl == m3u8) "$mainUrl/" else ""
                    this.quality = Qualities.P1080.value
                    this.headers = if (playUrl == m3u8) reqHeaders else emptyMap()
                }
                synchronized(emitLock) {
                    callback(link)
                }
                true
            } else if (!embed.isNullOrBlank()) {
                val streamUrl = if (embed.contains("streamc", ignoreCase = true)) {
                    resolveEmbed(embed) ?: try {
                        val resolver = WebViewResolver(
                            interceptUrl = Regex("""streamc\.xyz/eyJ|\.m3u8"""),
                            useOkhttp = false,
                            timeout = 5_000L
                        )
                        val intercepted = http.get(embed, referer = "$mainUrl/", interceptor = resolver).url
                        intercepted.takeIf { it != embed && (it.contains("/eyJ") || it.contains(".m3u8")) }
                    } catch (_: Exception) {
                        null
                    }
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
                    val playUrl = if (isCasting) {
                        streamUrl
                    } else {
                        HlsStreamProxy.wrapM3u8(streamUrl, reqHeaders, optimizedClient, prewarm = prewarmed.compareAndSet(false, true))
                    }
                    val link = newExtractorLink(
                        source = name,
                        name = "$name • $serverName",
                        url = playUrl,
                        type = ExtractorLinkType.M3U8
                    ) {
                        this.referer = if (playUrl == streamUrl) embed else ""
                        this.quality = Qualities.P1080.value
                        this.headers = if (playUrl == streamUrl) reqHeaders else emptyMap()
                    }
                    synchronized(emitLock) {
                        callback(link)
                    }
                    true
                } else {
                    loadExtractor(embed, "$mainUrl/", subtitleCallback, callback)
                }
            } else {
                false
            }
        }
        return results.any { it }
    }
}
