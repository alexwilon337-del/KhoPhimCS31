package com.khophim.common

import android.util.Base64
import com.lagradost.cloudstream3.LoadResponse
import com.lagradost.cloudstream3.LoadResponse.Companion.addAniListId
import com.lagradost.cloudstream3.LoadResponse.Companion.addImdbId
import com.lagradost.cloudstream3.LoadResponse.Companion.addMalId
import com.lagradost.cloudstream3.LoadResponse.Companion.addTMDbId
import com.lagradost.cloudstream3.SearchResponse
import com.lagradost.cloudstream3.network.WebViewResolver
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

const val CHROME_UA =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

private val resolution4kRegex = Regex("""(?:^|[^a-z0-9])(?:4k|2160p?|uhd|\d{4}x2160)(?:$|[^a-z0-9])""", RegexOption.IGNORE_CASE)
private val resolution2kRegex = Regex("""(?:^|[^a-z0-9])(?:2k|1440p?|qhd|\d{4}x1440)(?:$|[^a-z0-9])""", RegexOption.IGNORE_CASE)
private val resolution1080Regex = Regex("""(?:^|[^a-z0-9])(?:1080p?|fhd|full\s*hd|\d{4}x1080)(?:$|[^a-z0-9])""", RegexOption.IGNORE_CASE)
private val resolution720Regex = Regex("""(?:^|[^a-z0-9])(?:720p?|\d{3,4}x720)(?:$|[^a-z0-9])""", RegexOption.IGNORE_CASE)
private val resolution480Regex = Regex("""(?:^|[^a-z0-9])(?:480p?|sd|\d{3,4}x480)(?:$|[^a-z0-9])""", RegexOption.IGNORE_CASE)
private val resolution360Regex = Regex("""(?:^|[^a-z0-9])(?:360p?|\d{3,4}x360)(?:$|[^a-z0-9])""", RegexOption.IGNORE_CASE)

/** Nhận diện nguồn 4K/2160p/UHD theo biên từ để không bắt nhầm mã hash ngẫu nhiên (vd: `tH4K74AQ`). */
fun is4kHint(label: String?, url: String? = null): Boolean =
    (!label.isNullOrBlank() && resolution4kRegex.containsMatchIn(label)) ||
        (!url.isNullOrBlank() && resolution4kRegex.containsMatchIn(url))

/** Suy đoán độ phân giải (2160/1440/1080/720/480/360 hoặc 0 nếu chưa rõ) theo biên từ từ nhãn/URL. */
fun resolutionFromHint(label: String?, url: String? = null): Int {
    val l = label.orEmpty()
    val u = url.orEmpty()
    return when {
        is4kHint(l, u) -> 2160
        resolution2kRegex.containsMatchIn(l) || resolution2kRegex.containsMatchIn(u) -> 1440
        resolution1080Regex.containsMatchIn(l) || resolution1080Regex.containsMatchIn(u) -> 1080
        resolution720Regex.containsMatchIn(l) || resolution720Regex.containsMatchIn(u) -> 720
        resolution480Regex.containsMatchIn(l) || resolution480Regex.containsMatchIn(u) -> 480
        resolution360Regex.containsMatchIn(l) || resolution360Regex.containsMatchIn(u) -> 360
        else -> 0
    }
}

/** Đọc chuỗi JSON an toàn, lọc bỏ rỗng và giá trị `"null"`. */
fun JSONObject.str(key: String): String? {
    if (isNull(key)) return null
    val v = optString(key).trim()
    return v.takeIf { it.isNotEmpty() && !it.equals("null", ignoreCase = true) }
}

/** Tự động cập nhật domain mới nhất từ `bit.ly` (nếu có) hoặc `domains.json` với khóa 60 giây. */
class DomainUpdater(
    private val configKey: String,
    private val shortLinkUrl: String? = null
) {
    private val domainConfigUrl =
        "https://raw.githubusercontent.com/alexwilon337-del/KhoPhimCS31/master/domains.json"
    private val lock = Any()

    @Volatile
    private var lastCheck = 0L

    private fun extractOrigin(url: String?): String? {
        if (url.isNullOrBlank()) return null
        return Regex("""^(https?://[^/?#]+)""", RegexOption.IGNORE_CASE)
            .find(url.trim())
            ?.groupValues?.getOrNull(1)
            ?.trimEnd('/')
    }

    suspend fun ensure(
        http: Requests,
        force: Boolean = false,
        noRedirectClient: OkHttpClient? = null,
        onResolved: (String) -> Unit
    ) {
        val now = System.currentTimeMillis()
        synchronized(lock) {
            if (!force) return
            if (now - lastCheck < 60 * 1000L) return
            lastCheck = now
        }

        if (!shortLinkUrl.isNullOrBlank() && noRedirectClient != null) {
            val fromShortLink = try {
                withContext(Dispatchers.IO) {
                    val req = Request.Builder()
                        .url(shortLinkUrl)
                        .header("User-Agent", CHROME_UA)
                        .build()
                    noRedirectClient.newCall(req).execute().use { resp ->
                        extractOrigin(resp.header("Location"))
                    }
                }
            } catch (_: Exception) {
                null
            }
            if (!fromShortLink.isNullOrBlank() && !fromShortLink.contains("bit.ly", ignoreCase = true)) {
                onResolved(fromShortLink)
                return
            }
        }

        try {
            val cfg = http.get("$domainConfigUrl?t=$now", timeout = 4L)
                .parsedSafe<Map<String, String>>()
            val resolved = extractOrigin(cfg?.get(configKey))
            if (!resolved.isNullOrBlank()) {
                onResolved(resolved)
            }
        } catch (_: Exception) {
        }
    }
}

/** Giải mã playlist AES-256-GCM của host `streamc`, kèm cache 45 phút và fallback WebView. */
object StreamcDecryptor {
    private const val CACHE_TTL_MS = 45 * 60 * 1000L
    private const val MAX_CACHE = 120
    private val embedCache = ConcurrentHashMap<String, Pair<Long, String>>()

    fun decodeBase64Bytes(b64: String): ByteArray {
        val clean = b64.trim()
        return try {
            Base64.decode(clean, Base64.DEFAULT)
        } catch (_: Throwable) {
            try {
                Base64.decode(clean, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
            } catch (_: Throwable) {
                java.util.Base64.getDecoder().decode(clean)
            }
        }
    }

    fun invalidate(embedUrl: String) {
        embedCache.remove(embedUrl.trim())
    }

    private fun hexToBytes(hex: String): ByteArray {
        val len = hex.length
        val data = ByteArray(len / 2)
        for (i in 0 until len step 2) {
            val hi = Character.digit(hex[i], 16)
            val lo = Character.digit(hex[i + 1], 16)
            if (hi < 0 || lo < 0) throw IllegalArgumentException("Invalid hex char")
            data[i / 2] = ((hi shl 4) + lo).toByte()
        }
        return data
    }

    suspend fun resolve(http: Requests, embedUrl: String, mainUrl: String): String? {
        val cleanEmbed = embedUrl.trim()
        if (!cleanEmbed.startsWith("http", ignoreCase = true)) return null
        val cleanMain = mainUrl.trim().trimEnd('/')
        val now = System.currentTimeMillis()
        embedCache[cleanEmbed]?.let { (ts, cached) ->
            if (now - ts < CACHE_TTL_MS) return cached
            embedCache.remove(cleanEmbed)
        }

        val originHost = Regex("""^(https?://[^/?#]+)""", RegexOption.IGNORE_CASE)
            .find(cleanEmbed)?.groupValues?.getOrNull(1)?.trimEnd('/') ?: cleanEmbed

        val decrypted = try {
            val postBody = JSONObject().apply {
                put("action", "bootstrap")
                put("referrer", "$cleanMain/")
                put("frame_origins", JSONArray().put(cleanMain))
                put("request_grant", true)
                put("playlist_format", "hls")
                put("pretty_url", true)
                put("path_chunks", true)
                put("bootstrap_format", "aesgcm-v1")
            }.toString().toRequestBody("application/json".toMediaTypeOrNull())

            var res = ""
            for (attempt in 0 until 2) {
                try {
                    val resp = http.post(
                        cleanEmbed,
                        headers = mapOf(
                            "Accept" to "application/json, */*",
                            "Origin" to originHost,
                            "User-Agent" to CHROME_UA
                        ),
                        referer = cleanEmbed,
                        requestBody = postBody,
                        timeout = 5L
                    )
                    res = resp.text
                    if (res.isNotBlank() && res.trimStart().startsWith("{")) break
                } catch (_: Exception) {
                    if (attempt == 1) throw Exception("streamc bootstrap failed")
                }
            }

            val envelope = JSONObject(res)
            if (envelope.optString("format") == "aesgcm-v1") {
                val ivHex = envelope.optString("iv").trim()
                val dataB64 = envelope.optString("data").trim()
                if (ivHex.isNotEmpty() && ivHex.length % 2 == 0 && dataB64.isNotEmpty()) {
                    val aad = "stream-bootstrap-v1\n$cleanEmbed".toByteArray(Charsets.UTF_8)
                    val key = MessageDigest.getInstance("SHA-256").digest(aad)
                    val cipher = Cipher.getInstance("AES/GCM/NoPadding")
                    cipher.init(
                        Cipher.DECRYPT_MODE,
                        SecretKeySpec(key, "AES"),
                        GCMParameterSpec(128, hexToBytes(ivHex))
                    )
                    cipher.updateAAD(aad)
                    val decryptedJson = JSONObject(
                        String(cipher.doFinal(decodeBase64Bytes(dataB64)), Charsets.UTF_8)
                    )
                    decryptedJson.optJSONObject("preissued")
                        ?.str("playlist")
                        ?.let { raw ->
                            when {
                                raw.startsWith("http://", ignoreCase = true) ||
                                    raw.startsWith("https://", ignoreCase = true) -> raw
                                raw.startsWith("//") -> "https:$raw"
                                raw.startsWith("/") -> "$originHost$raw"
                                else -> "$originHost/$raw"
                            }
                        }
                } else null
            } else null
        } catch (_: Exception) {
            null
        }

        val resolved = decrypted ?: try {
            val resolver = WebViewResolver(
                interceptUrl = Regex("""(?:\.m3u8|/eyJ)"""),
                useOkhttp = false,
                timeout = 4_000L
            )
            val intercepted = http.get(cleanEmbed, referer = "$cleanMain/", interceptor = resolver).url
            intercepted.takeIf {
                it.startsWith("http", ignoreCase = true) &&
                    it != cleanEmbed &&
                    (it.contains("/eyJ") || it.contains(".m3u8"))
            }
        } catch (_: Exception) {
            null
        }

        if (resolved != null) {
            if (embedCache.size >= MAX_CACHE) {
                for ((k, entry) in embedCache.entries.toList()) {
                    if (now - entry.first >= CACHE_TTL_MS) embedCache.remove(k)
                }
                if (embedCache.size >= MAX_CACHE) {
                    embedCache.entries.sortedBy { it.value.first }.take(30).forEach { embedCache.remove(it.key) }
                }
            }
            embedCache[cleanEmbed] = now to resolved
        }
        return resolved
    }
}

/** Ánh xạ nhanh TMDB ID -> MAL/AniList/IMDb ID để kích hoạt Cloudstream AniSkip / TheIntroDB cho Anime. */
object AnimeMappingHelper {
    private const val CACHE_TTL_MS = 60 * 60 * 1000L
    private const val MAX_CACHE = 200

    data class ExternalIds(
        val malId: Int? = null,
        val aniListId: Int? = null,
        val imdbId: String? = null
    )

    private val cache = ConcurrentHashMap<Int, Pair<Long, ExternalIds>>()

    /** Trích riêng object `"mappings":{...}` (vài trăm byte cuối) thay vì parse toàn bộ JSON ~624KB của ani.zip. */
    private fun extractMappingsObject(text: String): JSONObject? {
        val keyIdx = text.lastIndexOf("\"mappings\":")
        if (keyIdx != -1) {
            val start = text.indexOf('{', keyIdx + "\"mappings\":".length)
            if (start != -1) {
                var depth = 0
                var inStr = false
                var esc = false
                for (i in start until text.length) {
                    val c = text[i]
                    if (esc) {
                        esc = false
                        continue
                    }
                    if (c == '\\' && inStr) {
                        esc = true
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
                                return runCatching { JSONObject(text.substring(start, i + 1)) }.getOrNull()
                            }
                        }
                    }
                }
            }
        }
        return runCatching { JSONObject(text).optJSONObject("mappings") }.getOrNull()
    }

    suspend fun fetchByTmdb(http: Requests, tmdbId: Int): ExternalIds {
        if (tmdbId <= 0) return ExternalIds()
        val now = System.currentTimeMillis()
        cache[tmdbId]?.let { (ts, cached) ->
            if (now - ts < CACHE_TTL_MS) return cached
        }

        val resolved = try {
            val text = http.get("https://api.ani.zip/mappings?themoviedb_id=$tmdbId", timeout = 3L).text
            val mappings = extractMappingsObject(text)
            ExternalIds(
                malId = mappings?.optInt("mal_id", 0)?.takeIf { it > 0 },
                aniListId = mappings?.optInt("anilist_id", 0)?.takeIf { it > 0 },
                imdbId = mappings?.str("imdb_id")?.takeIf { it.startsWith("tt") }
            )
        } catch (_: Exception) {
            ExternalIds()
        }

        if (resolved.malId != null || resolved.aniListId != null || resolved.imdbId != null) {
            if (cache.size >= MAX_CACHE) {
                cache.entries.sortedBy { it.value.first }.take(50).forEach { cache.remove(it.key) }
            }
            cache[tmdbId] = now to resolved
        }
        return resolved
    }
}

fun LoadResponse.applySkipSyncIds(
    tmdbId: Int = 0,
    imdbId: String? = null,
    animeIds: AnimeMappingHelper.ExternalIds? = null
) {
    val effectiveImdb = imdbId?.takeIf { it.startsWith("tt") } ?: animeIds?.imdbId
    if (!effectiveImdb.isNullOrBlank()) addImdbId(effectiveImdb)
    if (tmdbId > 0) addTMDbId(tmdbId.toString())
    animeIds?.malId?.let { addMalId(it) }
    animeIds?.aniListId?.let { addAniListId(it) }
}

/**
 * Khử trùng lặp danh sách phim cùng trang và qua nhiều trang phân trang trên từng hàng trang chủ
 * (chống trùng do API dịch trang, trùng URL ngay trên web gốc, trùng tên khác slug, và race khi nạp trang song song).
 */
object PageDeduplicator {
    private const val MAX_TRACKED_ROWS = 64
    private const val CONCURRENT_PAGE1_WINDOW_MS = 2_500L
    private val originRegex = Regex("""^https?://[^/]+""", RegexOption.IGNORE_CASE)
    private val tagBracketRegex = Regex("""[\[(]([^\])]+)[\])]""")
    private val noiseTagRegex = Regex(
        """^(?:vietsub|viet\s*sub|thuyết\s*minh|thuyet\s*minh|thuyetminh|lồng\s*tiếng|long\s*tieng|longtieng|phụ\s*đề|phu\s*de|tm|vs|tm\s*[-+&]\s*vs|hd|fhd|4k|2k|1080p|720p|480p|full|cam|3d|sub|dub|raw|end|ongoing)$""",
        RegexOption.IGNORE_CASE
    )
    private val nonWordRegex = Regex("""[^\p{L}\p{N}]+""")

    private class RowState {
        val pageMap = HashMap<Int, Set<String>>()

        @Volatile
        var lastAccessAt: Long = System.currentTimeMillis()
        var lastHighPageAt: Long = 0L
    }

    private val rowBuckets = ConcurrentHashMap<String, RowState>()

    private fun canonicalUrlKey(item: SearchResponse): String {
        val raw = item.url.trim().substringBefore('?').substringBefore('#').trimEnd('/')
        val decoded = if (raw.contains('%')) {
            runCatching { java.net.URLDecoder.decode(raw, "UTF-8") }.getOrDefault(raw)
        } else {
            raw
        }
        val path = decoded.replace(originRegex, "")
        return "u:" + path.ifEmpty { decoded }.lowercase()
    }

    private fun canonicalTitleKey(item: SearchResponse): String? {
        val stripped = tagBracketRegex.replace(item.name.trim()) { m ->
            if (noiseTagRegex.matches(m.groupValues[1].trim())) " " else " ${m.groupValues[1]} "
        }
        val norm = nonWordRegex.replace(stripped.lowercase(), " ").trim()
        // Giữ nguyên số phần/season/năm để không bao giờ gộp nhầm Phần 1 và Phần 2 thành một
        return if (norm.length >= 2) "t:$norm" else null
    }

    private fun keysOf(item: SearchResponse): Pair<String, String?> =
        canonicalUrlKey(item) to canonicalTitleKey(item)

    fun dedupeList(items: List<SearchResponse>): List<SearchResponse> {
        if (items.size <= 1) return items
        val seen = HashSet<String>(items.size * 2)
        val out = ArrayList<SearchResponse>(items.size)
        for (item in items) {
            val (uKey, tKey) = keysOf(item)
            if (seen.contains(uKey) || (tKey != null && seen.contains(tKey))) continue
            seen.add(uKey)
            if (tKey != null) seen.add(tKey)
            out.add(item)
        }
        return out
    }

    fun dedupePage(rowKey: String, page: Int, items: List<SearchResponse>): List<SearchResponse> {
        val now = System.currentTimeMillis()
        if (rowBuckets.size >= MAX_TRACKED_ROWS && !rowBuckets.containsKey(rowKey)) {
            rowBuckets.entries.minByOrNull { it.value.lastAccessAt }?.key?.let { rowBuckets.remove(it) }
        }
        val state = rowBuckets[rowKey] ?: run {
            val fresh = RowState()
            rowBuckets.putIfAbsent(rowKey, fresh) ?: fresh
        }
        state.lastAccessAt = now

        synchronized(state) {
            val concurrentPage1 = page <= 1 && (now - state.lastHighPageAt) < CONCURRENT_PAGE1_WINDOW_MS
            if (page <= 1 && !concurrentPage1) {
                state.pageMap.clear()
            } else if (page > 1) {
                state.lastHighPageAt = now
                if (state.pageMap.size > 40) {
                    val oldest = state.pageMap.keys.sorted().take(state.pageMap.size - 30)
                    for (k in oldest) state.pageMap.remove(k)
                }
            }

            val seenBefore = HashSet<String>()
            for ((storedPage, keys) in state.pageMap) {
                if (storedPage < page || (concurrentPage1 && storedPage != page)) {
                    seenBefore.addAll(keys)
                }
            }

            val seenThisPage = HashSet<String>(items.size * 2)
            val allKeysThisPage = HashSet<String>(items.size * 2)
            val out = ArrayList<SearchResponse>(items.size)
            for (item in items) {
                val (uKey, tKey) = keysOf(item)
                val dupBefore = seenBefore.contains(uKey) || (tKey != null && seenBefore.contains(tKey))
                val dupHere = seenThisPage.contains(uKey) || (tKey != null && seenThisPage.contains(tKey))
                allKeysThisPage.add(uKey)
                if (tKey != null) allKeysThisPage.add(tKey)
                if (!dupBefore && !dupHere) {
                    seenThisPage.add(uKey)
                    if (tKey != null) seenThisPage.add(tKey)
                    out.add(item)
                }
            }
            state.pageMap[page] = allKeysThisPage
            return out
        }
    }
}
