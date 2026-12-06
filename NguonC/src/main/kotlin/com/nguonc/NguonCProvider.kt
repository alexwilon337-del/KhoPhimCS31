package com.nguonc

import android.util.Base64
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.LoadResponse.Companion.addAniListId
import com.lagradost.cloudstream3.LoadResponse.Companion.addImdbId
import com.lagradost.cloudstream3.LoadResponse.Companion.addMalId
import com.lagradost.cloudstream3.network.WebViewResolver
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.Dns
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.net.Inet4Address
import java.net.InetAddress
import java.net.URLEncoder
import java.net.UnknownHostException
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

// Nguồn C (phim.nguonc.com) - dùng API JSON công khai, không cần đăng ký hay khóa API.
class NguonCProvider : MainAPI() {

    companion object {
        // Nếu NguonC đổi tên miền thì chỉ cần sửa dòng này
        const val SITE = "https://phim.nguonc.com"
        private const val TMDB_API_KEY = "e6333b32409e02a4a6eba6fb7ff866bb"
        private const val CHROME_UA =
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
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

    // Đọc chuỗi từ JSON, trả về null nếu rỗng hoặc là null
    private fun JSONObject.str(key: String): String? {
        if (isNull(key)) return null
        return optString(key).trim().takeIf { it.isNotEmpty() }
    }

    // Gọi API, lỗi thì trả về null (không làm sập app)
    private suspend fun apiGet(path: String): JSONObject? {
        return try {
            JSONObject(http.get("$SITE$path", headers = apiHeaders, timeout = 15L).text)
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
                timeout = 3L
            ).text
            JSONObject(text)
        } catch (_: Exception) {
            null
        }
    }

    private data class ResolvedMeta(
        val actors: List<ActorData>,
        val tmdbId: Int = 0,
        val tmdbType: String? = null,
        val imdbId: String? = null,
        val malId: Int? = null,
        val aniListId: Int? = null,
        val engName: String? = null,
        val japName: String? = null,
        val duration: Int? = null,
        val hasAnimationGenre: Boolean = false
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

    private suspend fun findTmdbByImdb(imdbId: String): Pair<Int, String>? {
        val findJson = tmdbGet("/find/$imdbId", mapOf("external_source" to "imdb_id")) ?: return null
        val movies = findJson.optJSONArray("movie_results")
        if (movies != null && movies.length() > 0) {
            val id = movies.getJSONObject(0).optInt("id", 0)
            if (id > 0) return id to "movie"
        }
        val tvs = findJson.optJSONArray("tv_results")
        if (tvs != null && tvs.length() > 0) {
            val id = tvs.getJSONObject(0).optInt("id", 0)
            if (id > 0) return id to "tv"
        }
        return null
    }

    private suspend fun searchTmdbMulti(query: String, year: Int?, typeHint: String?): Pair<Int, String>? {
        val searchJson = tmdbGet("/search/multi", mapOf("query" to query)) ?: return null
        val results = searchJson.optJSONArray("results") ?: return null
        var firstMatch: Pair<Int, String>? = null
        val yearStr = year?.toString()
        for (i in 0 until results.length()) {
            val item = results.optJSONObject(i) ?: continue
            val mediaType = item.optString("media_type")
            if (mediaType != "movie" && mediaType != "tv") continue
            val id = item.optInt("id", 0)
            if (id <= 0) continue
            if (firstMatch == null) firstMatch = id to mediaType

            val itemYear = (item.optString("release_date").ifBlank { item.optString("first_air_date") })
                .take(4)
            val yearOk = yearStr == null || itemYear == yearStr
            val typeOk = typeHint == null || mediaType == typeHint
            if (yearOk && typeOk) return id to mediaType
        }
        return firstMatch
    }

    private fun parseCastList(castArr: JSONArray?): List<ActorData> {
        if (castArr == null || castArr.length() == 0) return emptyList()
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
        return list
    }

    private suspend fun armByTmdb(tmdbId: Int, seasonHint: Int?): Pair<Int?, Int?>? {
        return try {
            val text = app.get(
                "https://arm.haglund.dev/api/v2/themoviedb?id=$tmdbId",
                timeout = 2L
            ).text.trim()
            if (!text.startsWith("[")) return null
            val arr = JSONArray(text)
            if (arr.length() == 0) return null

            var picked: JSONObject? = null
            if (seasonHint != null && seasonHint > 0) {
                for (i in 0 until arr.length()) {
                    val obj = arr.optJSONObject(i) ?: continue
                    if (obj.optInt("themoviedb-season", -1) == seasonHint) {
                        picked = obj
                        break
                    }
                }
            }
            if (picked == null && (seasonHint == null || seasonHint <= 1)) {
                picked = arr.optJSONObject(0)
            }
            picked ?: return null
            val mal = if (picked.isNull("myanimelist")) null else picked.optInt("myanimelist", 0).takeIf { it > 0 }
            val ani = if (picked.isNull("anilist")) null else picked.optInt("anilist", 0).takeIf { it > 0 }
            if (mal != null || ani != null) mal to ani else null
        } catch (_: Exception) {
            null
        }
    }

    private suspend fun aniListByTitle(title: String): Triple<Int?, Int?, String?>? {
        return try {
            val payload = JSONObject().apply {
                put("query", "query(\$search:String){Media(search:\$search,type:ANIME){id idMal title{romaji english}}}")
                put("variables", JSONObject().put("search", title))
            }.toString().toRequestBody("application/json".toMediaTypeOrNull())
            val text = app.post(
                "https://graphql.anilist.co",
                headers = mapOf("Accept" to "application/json", "Content-Type" to "application/json"),
                requestBody = payload,
                timeout = 2L
            ).text
            val media = JSONObject(text).optJSONObject("data")?.optJSONObject("Media") ?: return null
            val ani = if (media.isNull("id")) null else media.optInt("id", 0).takeIf { it > 0 }
            val mal = if (media.isNull("idMal")) null else media.optInt("idMal", 0).takeIf { it > 0 }
            val tObj = media.optJSONObject("title")
            val romajiOrEng = tObj?.optString("english")?.ifBlank { null }
                ?: tObj?.optString("romaji")?.ifBlank { null }
            Triple(mal, ani, romajiOrEng)
        } catch (_: Exception) {
            null
        }
    }

    private suspend fun resolveMeta(
        movie: JSONObject,
        fallbackCasts: List<String>,
        year: Int?,
        isAnimeHint: Boolean,
        isSingleMovie: Boolean,
        seasonHint: Int?
    ): ResolvedMeta {
        val fallbackActors = fallbackCasts.map { ActorData(Actor(it, null), roleString = null) }
        val origName = movie.str("original_name")
        val title = movie.str("name")

        var actors = fallbackActors
        var tmdbId = 0
        var tmdbType: String? = null
        var imdbId = movie.optJSONObject("imdb")?.optString("id")?.trim()?.ifBlank { null }
        var malId: Int? = null
        var aniListId: Int? = null
        var tmdbOrigName: String? = null
        var aniEngName: String? = null
        var duration: Int? = null
        var hasAnimationGenre = false

        try {
            withTimeoutOrNull(1200L) {
                val tmdbObj = movie.optJSONObject("tmdb")
                tmdbId = tmdbObj?.optInt("id", 0) ?: 0
                tmdbType = tmdbObj?.optString("type")?.lowercase()?.ifBlank { null }

                if (tmdbId <= 0) {
                    imdbId?.takeIf { it.isNotBlank() }?.let { safeImdb ->
                        findTmdbByImdb(safeImdb)?.let { (id, type) ->
                            tmdbId = id
                            tmdbType = type
                        }
                    }
                }

                if (tmdbId <= 0) {
                    val query = origName ?: title
                    if (!query.isNullOrBlank()) {
                        val hint = if (isSingleMovie) "movie" else null
                        searchTmdbMulti(query, year, hint)?.let { (id, type) ->
                            tmdbId = id
                            tmdbType = type
                        }
                    }
                }

                if (tmdbId > 0) {
                    val type = tmdbType ?: if (isSingleMovie) "movie" else "tv"
                    tmdbType = type
                    val detailJson = tmdbGet(
                        "/$type/$tmdbId",
                        mapOf("language" to "vi-VN", "append_to_response" to "credits,external_ids")
                    )
                    if (detailJson != null) {
                        if (imdbId.isNullOrBlank()) {
                            imdbId = detailJson.optJSONObject("external_ids")
                                ?.optString("imdb_id")?.trim()?.ifBlank { null }
                        }
                        duration = detailJson.optInt("runtime", 0).takeIf { it > 0 }
                            ?: detailJson.optJSONArray("episode_run_time")
                                ?.optInt(0, 0)?.takeIf { it > 0 }
                        val genres = detailJson.optJSONArray("genres")
                        if (genres != null) {
                            for (i in 0 until genres.length()) {
                                if (genres.optJSONObject(i)?.optInt("id", 0) == 16) {
                                    hasAnimationGenre = true
                                    break
                                }
                            }
                        }
                        tmdbOrigName = detailJson.str("original_name") ?: detailJson.str("original_title")

                        val castList = parseCastList(
                            detailJson.optJSONObject("credits")?.optJSONArray("cast")
                        )
                        if (castList.isNotEmpty()) actors = castList
                    }
                }

                if ((isAnimeHint || hasAnimationGenre) && !isSingleMovie) {
                    if (tmdbId > 0) {
                        armByTmdb(tmdbId, seasonHint)?.let { (mal, ani) ->
                            malId = mal
                            aniListId = ani
                        }
                    }
                    if (malId == null) {
                        val animeQuery = (origName ?: tmdbOrigName)
                            ?.replace(Regex("""\s*\([^)]*\)\s*$"""), "")
                            ?.trim()
                        if (!animeQuery.isNullOrBlank()) {
                            aniListByTitle(animeQuery)?.let { (mal, ani, romajiOrEng) ->
                                if (mal != null) malId = mal
                                if (aniListId == null) aniListId = ani
                                if (!romajiOrEng.isNullOrBlank()) aniEngName = romajiOrEng
                            }
                        }
                    }
                }
            }
        } catch (_: Exception) {
        }

        val engName = listOfNotNull(origName, aniEngName, tmdbOrigName)
            .firstOrNull { isMostlyAsciiLatin(it) }
        val japName = listOfNotNull(tmdbOrigName, origName)
            .firstOrNull { !isMostlyAsciiLatin(it) } ?: origName

        return ResolvedMeta(
            actors = actors,
            tmdbId = tmdbId,
            tmdbType = tmdbType,
            imdbId = imdbId,
            malId = malId,
            aniListId = aniListId,
            engName = engName,
            japName = japName,
            duration = duration,
            hasAnimationGenre = hasAnimationGenre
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
        if (this is AnimeLoadResponse) {
            if (meta.malId != null && meta.malId > 0) addMalId(meta.malId)
            if (meta.aniListId != null && meta.aniListId > 0) addAniListId(meta.aniListId)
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
                    val link = JSONObject()
                    link.put("server", serverName)
                    link.put("m3u8", ep.str("m3u8") ?: ep.str("link_m3u8") ?: "")
                    link.put("embed", ep.str("embed") ?: ep.str("link_embed") ?: "")
                    target.getOrPut(epName) { JSONArray() }.put(link)
                    allLinks.put(link)
                }
            }
        }

        val tmdbObj = movie.optJSONObject("tmdb")
        val tmdbRawType = tmdbObj?.optString("type")?.lowercase()?.ifBlank { null }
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
            year = year,
            isAnimeHint = isAnimeHint,
            isSingleMovie = isSingleMovie,
            seasonHint = seasonHint
        )

        val isAnime = isAnimeHint || (!isSingleMovie && meta.hasAnimationGenre)
        val fullUrl = "$SITE/phim/$slug"

        if (isSingleMovie) {
            val movieType = if (isAnime || meta.hasAnimationGenre) TvType.AnimeMovie else TvType.Movie
            val dataPayload = if (allLinks.length() > 0) allLinks.toString() else ""
            return newMovieLoadResponse(title, fullUrl, movieType, dataPayload) {
                this.posterUrl = poster
                this.backgroundPosterUrl = background
                this.plot = plot
                this.year = year
                this.tags = tags
                this.duration = meta.duration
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

        return newAnimeLoadResponse(title, fullUrl, seriesType) {
            this.engName = meta.engName
            this.japName = meta.japName
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = plot
            this.year = year
            this.tags = tags
            this.duration = meta.duration
            this.actors = meta.actors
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

    private suspend fun resolveEmbed(embedUrl: String): String? {
        return try {
            val host = Regex("""^(https?://[^/]+)""").find(embedUrl)?.groupValues?.getOrNull(1)
                ?: embedUrl.substringBefore("/embed.php")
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

            val res = http.post(
                embedUrl,
                headers = mapOf(
                    "Accept" to "application/json, */*",
                    "Origin" to host,
                    "User-Agent" to "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
                ),
                referer = embedUrl,
                requestBody = requestBody,
                timeout = 18L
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

        val items = (0 until arr.length()).mapNotNull { arr.optJSONObject(it) }
        val results = items.amap { obj ->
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
                        this.headers = mapOf(
                            "User-Agent" to CHROME_UA,
                            "Referer" to "$SITE/"
                        )
                    }
                )
                true
            } else if (!embed.isNullOrBlank()) {
                val streamUrl = resolveEmbed(embed) ?: try {
                    val resolver = WebViewResolver(
                        interceptUrl = Regex("""streamc\.xyz/eyJ|\.m3u8"""),
                        useOkhttp = false,
                        timeout = 10_000L
                    )
                    val intercepted = http.get(embed, referer = "$SITE/", interceptor = resolver).url
                    intercepted.takeIf { it != embed && (it.contains("/eyJ") || it.contains(".m3u8")) }
                } catch (_: Exception) {
                    null
                }
                if (streamUrl != null) {
                    val embedOrigin = Regex("""^(https?://[^/]+)""").find(embed)?.groupValues?.getOrNull(1) ?: SITE
                    callback(
                        newExtractorLink(
                            source = name,
                            name = "$name • $serverName",
                            url = streamUrl,
                            type = ExtractorLinkType.M3U8
                        ) {
                            this.referer = embed
                            this.quality = Qualities.Unknown.value
                            this.headers = mapOf(
                                "User-Agent" to CHROME_UA,
                                "Referer" to embed,
                                "Origin" to embedOrigin
                            )
                        }
                    )
                    true
                } else {
                    loadExtractor(embed, "$SITE/", subtitleCallback, callback)
                }
            } else {
                false
            }
        }
        return results.any { it }
    }
}
