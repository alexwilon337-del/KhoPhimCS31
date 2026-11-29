package com.nguonc

import android.util.Base64
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.LoadResponse.Companion.addActors
import com.lagradost.cloudstream3.LoadResponse.Companion.addImdbId
import com.lagradost.cloudstream3.network.WebViewResolver
import com.lagradost.cloudstream3.utils.*
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.net.URLEncoder
import java.security.MessageDigest
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

// Nguồn C (phim.nguonc.com) - dùng API JSON công khai, không cần đăng ký hay khóa API.
class NguonCProvider : MainAPI() {

    companion object {
        // Nếu NguonC đổi tên miền thì chỉ cần sửa dòng này
        const val SITE = "https://phim.nguonc.com"
        private const val TMDB_API_KEY = "e6333b32409e02a4a6eba6fb7ff866bb"
    }

    override var mainUrl = SITE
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

    // Đọc chuỗi từ JSON, trả về null nếu rỗng hoặc là null
    private fun JSONObject.str(key: String): String? {
        if (isNull(key)) return null
        return optString(key).trim().takeIf { it.isNotEmpty() }
    }

    // Gọi API, lỗi thì trả về null (không làm sập app)
    private suspend fun apiGet(path: String): JSONObject? {
        return try {
            JSONObject(app.get("$SITE$path", headers = apiHeaders).text)
        } catch (e: Exception) {
            null
        }
    }

    private suspend fun tmdbGet(path: String, params: Map<String, String> = emptyMap()): JSONObject? {
        return try {
            val queryParams = HashMap(params)
            queryParams["api_key"] = TMDB_API_KEY
            val text = app.get(
                url = "https://api.themoviedb.org/3$path",
                params = queryParams,
                timeout = 10L
            ).text
            JSONObject(text)
        } catch (_: Exception) {
            null
        }
    }

    private suspend fun getActors(movie: JSONObject, fallbackCasts: List<String>): List<ActorData> {
        try {
            val tmdbObj = movie.optJSONObject("tmdb")
            var tmdbId = tmdbObj?.optInt("id", 0) ?: 0
            var tmdbType = tmdbObj?.optString("type")?.lowercase()?.ifBlank { null }

            // 1. Thử tìm bằng IMDb nếu chưa có tmdbId
            if (tmdbId <= 0) {
                val imdbId = movie.optJSONObject("imdb")?.optString("id")?.trim()?.ifBlank { null }
                if (!imdbId.isNullOrBlank()) {
                    val findJson = tmdbGet("/find/$imdbId", mapOf("external_source" to "imdb_id"))
                    if (findJson != null) {
                        val movies = findJson.optJSONArray("movie_results")
                        val tvs = findJson.optJSONArray("tv_results")
                        if (movies != null && movies.length() > 0) {
                            tmdbId = movies.getJSONObject(0).optInt("id", 0)
                            tmdbType = "movie"
                        } else if (tvs != null && tvs.length() > 0) {
                            tmdbId = tvs.getJSONObject(0).optInt("id", 0)
                            tmdbType = "tv"
                        }
                    }
                }
            }

            // 2. Thử tìm kiếm TMDB bằng tên phim (tên gốc hoặc tên tiếng Việt)
            if (tmdbId <= 0) {
                val query = movie.str("original_name") ?: movie.str("name")
                if (!query.isNullOrBlank()) {
                    val searchJson = tmdbGet("/search/multi", mapOf("query" to query))
                    val results = searchJson?.optJSONArray("results")
                    if (results != null && results.length() > 0) {
                        for (i in 0 until results.length()) {
                            val item = results.optJSONObject(i) ?: continue
                            val mediaType = item.optString("media_type")
                            if (mediaType == "movie" || mediaType == "tv") {
                                tmdbId = item.optInt("id", 0)
                                tmdbType = mediaType
                                break
                            }
                        }
                    }
                }
            }

            // 3. Nếu tìm được tmdbId, lấy credits
            if (tmdbId > 0) {
                val type = tmdbType ?: if (movie.optInt("total_episodes", 1) > 1) "tv" else "movie"
                var creditsJson = tmdbGet("/$type/$tmdbId/credits", mapOf("language" to "vi-VN"))
                var castArr = creditsJson?.optJSONArray("cast")
                if (castArr == null || castArr.length() == 0) {
                    creditsJson = tmdbGet("/$type/$tmdbId/credits")
                    castArr = creditsJson?.optJSONArray("cast")
                }
                if (castArr != null && castArr.length() > 0) {
                    val list = ArrayList<ActorData>()
                    val count = minOf(castArr.length(), 30)
                    for (i in 0 until count) {
                        val c = castArr.optJSONObject(i) ?: continue
                        val name = c.optString("name").trim()
                        if (name.isEmpty()) continue
                        val character = c.optString("character").trim().ifBlank { null }
                        val profilePath = c.optString("profile_path").trim().ifBlank { null }
                        val image = profilePath?.let { "https://image.tmdb.org/t/p/w500$it" }
                        list.add(ActorData(Actor(name, image), roleString = character))
                    }
                    if (list.isNotEmpty()) {
                        return list
                    }
                }
            }
        } catch (_: Exception) {
        }

        return fallbackCasts.map { ActorData(Actor(it, null), roleString = null) }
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
        val epCount = Regex("\\d+").find(rawEp)?.value?.toIntOrNull()
            ?: if (rawEp.contains("full", ignoreCase = true) || total <= 1) total else null

        return newAnimeSearchResponse(title, "$SITE/phim/$slug", TvType.Anime) {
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
            val results = ArrayList<SearchResponse>()
            val startPage = (page - 1) * 2 + 1
            var hasMore = false
            for (p in startPage..(startPage + 1)) {
                val json = apiGet("/api/films/phim-moi-cap-nhat?page=$p") ?: continue
                val arr = json.optJSONArray("items")
                    ?: json.optJSONObject("data")?.optJSONArray("items")
                    ?: continue
                for (i in 0 until arr.length()) {
                    val obj = arr.optJSONObject(i) ?: continue
                    if (isOngoing(obj)) {
                        toSearchResponse(obj)?.let { results.add(it) }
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
        val totalEpisodes = movie.optInt("total_episodes", 0)
        val langText = (movie.str("language") ?: "").lowercase()
        val rawActors = movie.str("casts")
            ?.split(",")
            ?.map { it.trim() }
            ?.filter { it.isNotEmpty() } ?: emptyList()
        val actorList = getActors(movie, rawActors)

        // Năm + thể loại
        var year: Int? = null
        val tags = ArrayList<String>()
        val category = movie.optJSONObject("category")
        if (category != null) {
            val keys = category.keys()
            while (keys.hasNext()) {
                val group = category.optJSONObject(keys.next()) ?: continue
                val groupName = group.optJSONObject("group")?.str("name") ?: ""
                val list = group.optJSONArray("list") ?: continue
                for (i in 0 until list.length()) {
                    val itemName = list.optJSONObject(i)?.str("name") ?: continue
                    if (groupName.contains("Năm", ignoreCase = true)) {
                        year = itemName.toIntOrNull()
                    } else if (groupName.contains("Thể loại", ignoreCase = true)) {
                        tags.add(itemName)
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
        val epNames = LinkedHashSet<String>()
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
                    val link = JSONObject()
                    link.put("server", serverName)
                    link.put("m3u8", ep.str("m3u8") ?: ep.str("link_m3u8") ?: "")
                    link.put("embed", ep.str("embed") ?: ep.str("link_embed") ?: "")
                    target.getOrPut(epName) { JSONArray() }.put(link)
                    allLinks.put(link)
                    epNames.add(epName)
                }
            }
        }

        val fullUrl = "$SITE/phim/$slug"
        val dubEpisodes = buildEpisodes(dubMap)
        val subEpisodes = buildEpisodes(subMap)

        return newAnimeLoadResponse(title, fullUrl, TvType.Anime) {
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = plot
            this.year = year
            this.tags = tags
            this.actors = actorList
            val imdbId = movie.optJSONObject("imdb")?.optString("id")?.trim()?.ifBlank { null }
            if (!imdbId.isNullOrBlank()) {
                addImdbId(imdbId)
            }
            val tmdbId = movie.optJSONObject("tmdb")?.optInt("id", 0) ?: 0
            if (tmdbId > 0) {
                this.syncData["tmdb"] = tmdbId.toString()
            }
            if (dubEpisodes.isNotEmpty()) addEpisodes(DubStatus.Dubbed, dubEpisodes)
            if (subEpisodes.isNotEmpty()) addEpisodes(DubStatus.Subbed, subEpisodes)
            if (dubEpisodes.isEmpty() && subEpisodes.isEmpty() && allLinks.length() > 0) {
                addEpisodes(
                    DubStatus.Subbed,
                    listOf(
                        newEpisode(allLinks.toString()) {
                            this.name = "Full"
                            this.episode = 1
                        }
                    )
                )
            }
        }
    }

    private suspend fun buildEpisodes(map: Map<String, JSONArray>): List<Episode> {
        val list = ArrayList<Episode>()
        for ((epName, links) in map) {
            val number = Regex("\\d+").find(epName)?.value?.toIntOrNull()
            val label = if (epName.all { it.isDigit() }) "Tập $epName" else epName
            list.add(
                newEpisode(links.toString()) {
                    this.name = label
                    this.episode = number ?: 1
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

    private suspend fun resolveEmbed(embedUrl: String): String? {
        return try {
            val host = embedUrl.substringBefore("/embed.php")
            val postBody = JSONObject().apply {
                put("action", "bootstrap")
                put("referrer", "$SITE/")
                put("frame_origins", JSONArray().put(SITE))
                put("request_grant", true)
                put("playlist_format", "hls")
                put("pretty_url", true)
                put("path_chunks", true)
                put("bootstrap_format", "aesgcm-v1")
            }.toString()

            val mediaType = "application/json".toMediaTypeOrNull()
            val requestBody = postBody.toRequestBody(mediaType)

            val res = app.post(
                embedUrl,
                headers = mapOf(
                    "Accept" to "application/json, */*",
                    "Origin" to host,
                    "User-Agent" to "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
                ),
                referer = embedUrl,
                requestBody = requestBody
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

            decryptedJson.optJSONObject("preissued")?.optString("playlist")?.takeIf { it.isNotBlank() }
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

        var found = false
        for (i in 0 until arr.length()) {
            val obj = arr.optJSONObject(i) ?: continue
            val serverName = obj.str("server") ?: name
            val m3u8 = obj.str("m3u8")
            val embed = obj.str("embed")

            if (!m3u8.isNullOrBlank()) {
                callback(
                    newExtractorLink(
                        source = name,
                        name = serverName,
                        url = m3u8,
                        type = ExtractorLinkType.M3U8
                    ) {
                        this.referer = "$SITE/"
                        this.quality = Qualities.Unknown.value
                    }
                )
                found = true
            } else if (!embed.isNullOrBlank()) {
                val streamUrl = resolveEmbed(embed) ?: try {
                    val resolver = WebViewResolver(
                        interceptUrl = Regex("""streamc\.xyz/eyJ|\.m3u8"""),
                        useOkhttp = false,
                        timeout = 15_000L
                    )
                    val intercepted = app.get(embed, referer = "$SITE/", interceptor = resolver).url
                    intercepted.takeIf { it != embed && (it.contains("/eyJ") || it.contains(".m3u8")) }
                } catch (_: Exception) {
                    null
                }
                if (streamUrl != null) {
                    callback(
                        newExtractorLink(
                            source = name,
                            name = "$name • $serverName",
                            url = streamUrl,
                            type = ExtractorLinkType.M3U8
                        ) {
                            this.referer = embed
                            this.quality = Qualities.Unknown.value
                        }
                    )
                    found = true
                } else if (loadExtractor(embed, "$SITE/", subtitleCallback, callback)) {
                    found = true
                }
            }
        }
        return found
    }
}
