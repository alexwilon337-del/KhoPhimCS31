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
import com.khophim.common.evictCacheEntries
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
import java.text.Normalizer
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

// Nguồn C (phim.nguonc.com) - dùng API JSON công khai, không cần đăng ký hay khóa API.
class NguonCProvider : MainAPI() {

    companion object {
        private const val MAX_PAGINATION_PAGES = 1500
        private const val MAX_API_BYTES = 4 * 1024 * 1024
        private const val MAX_NOT_FOUND_BYTES = 64 * 1024
        private const val MAX_PLAYLIST_BYTES = 2 * 1024 * 1024
        private const val MAX_DIRECT_PROBE_CONCURRENCY = 6
        private const val MAX_DIRECT_PROBES = 6
        private const val MAX_STREAMC_CONCURRENCY = 4
        private const val MAX_EXTRACTOR_CONCURRENCY = 4
        private const val MAX_EXTRACTOR_CALLS = 8

        private val SEASON_PATTERNS = listOf(
            Regex("""(?:phần|phan|mùa|mua|season|series)\s*(\d+)""", RegexOption.IGNORE_CASE),
            Regex("""(?:^|\s)S0?(\d{1,2})(?:\s|$)""")
        )
        private val END_WORD_REGEX = Regex("""\bend\b""")
        private val FULL_EP_REGEX = Regex("""\bfull\b(?!\s*hd\b)""", RegexOption.IGNORE_CASE)
        private val EP_PAIR_REGEX = Regex("""(\d+)\s*/\s*(\d+)""")
        private val EP_PREFIX_REGEX = Regex("""^(?:tập|tap|ep|episode)\s*\.?\s*""", RegexOption.IGNORE_CASE)
        private val EP_LABELED_REGEX = Regex("""(?:tập|tap|ep|episode)[\s.:#-]*(\d+(?:\.\d+)?)""", RegexOption.IGNORE_CASE)
        private val EP_LEADING_REGEX = Regex("""^(\d+(?:\.\d+)?)(?![\p{L}\d.])(?!\s*(?:k|p|fps|hz|bit|mb|gb|phút|phut|min)\b)""", RegexOption.IGNORE_CASE)
        private val SPECIAL_LABEL_REGEX = Regex(
            """(?<![\p{L}])(ngoại\s*truyện|ngoai\s*truyen|phim\s*ngắn|phim\s*ngan|special|bonus|extra|recap|movie|ova|ona|oad|sp|pv)(?![\p{L}])""",
            RegexOption.IGNORE_CASE
        )
        private val SPECIAL_AFTER_NUM_REGEX = Regex("""^[\s.:#_\-/]*(\d+(?:\.\d+)?)(?![\p{L}\d.])""")
        private val SPECIAL_BEFORE_NUM_REGEX = Regex("""(?<![\p{L}\d.])(\d+(?:\.\d+)?)[\s.:#_\-/]*$""")
        private val SPECIAL_ANY_NUM_REGEX = Regex("""(?<![\p{L}\d.])(\d+(?:\.\d+)?)(?![\p{L}\d.])""")
        private val MULTI_SPACE_REGEX = Regex("""\s+""")
        private val MAP_URI_REGEX = Regex("URI=\"([^\"]+)\"", RegexOption.IGNORE_CASE)
        private val SPECIAL_KIND_RANK = mapOf(
            "ova" to 1,
            "ona" to 2,
            "oad" to 3,
            "sp" to 4,
            "ngoai_truyen" to 5,
            "extra" to 6,
            "bonus" to 7,
            "recap" to 8,
            "pv" to 9,
            "movie" to 10,
            "phim_ngan" to 11
        )
        private val STREAM_INF_RES_REGEX = Regex("""RESOLUTION=(\d+)x(\d+)""", RegexOption.IGNORE_CASE)
        private val STREAM_INF_BW_REGEX = Regex("""(?:^|[,:\s])BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)
        private val ASIAN_COUNTRY_KEYWORDS = listOf("Hàn", "Trung", "Nhật", "Thái", "Đài", "Hồng Kông", "Việt")
        private val EMBED_DIRECT_PARAMS = listOf("url", "file", "src", "link", "m3u8")
        private val VIDEO_EXTENSIONS = listOf(".mp4", ".mkv", ".webm", ".m4v", ".mov", ".avi", ".flv")
        private val MEDIA_EXTENSIONS = listOf(".m3u8", ".mpd") + VIDEO_EXTENSIONS
        private const val FALLBACK_API_BASE = "https://phim.nguonc.com/api"
        private val API_DATA_KEYS = listOf("items", "movie", "data", "episodes", "paginate")
        private val PHIM_SLUG_REGEX = Regex("""/(?:phim|api/film)/([^/]+)""", RegexOption.IGNORE_CASE)
        private const val PHIMAPI_DEFAULT_ORIGIN = "https://phimapi.com"
        private const val PHIMAPI_CACHE_TTL_MS = 10 * 60 * 1000L
        private const val PHIMAPI_MISS_TTL_MS = 5 * 60 * 1000L
        private const val MAX_PHIMAPI_CACHE = 32
        private val DIACRITICS_REGEX = Regex("""\p{InCombiningDiacriticalMarks}+""")
        private val NON_ALNUM_SPACE_REGEX = Regex("""[^a-z0-9\s]+""")

        private fun strictOriginOf(url: String): String? {
            val httpUrl = url.toHttpUrlOrNull() ?: return null
            val scheme = httpUrl.scheme.lowercase(Locale.ROOT)
            if (scheme != "https" && scheme != "http") return null
            val defaultPort = if (scheme == "https") 443 else 80
            val portSuffix = if (httpUrl.port != defaultPort) ":${httpUrl.port}" else ""
            return "$scheme://${httpUrl.host}$portSuffix"
        }

        private val FALLBACK_ORIGIN: String =
            strictOriginOf(FALLBACK_API_BASE) ?: "https://phim.nguonc.com"

        private fun buildApiUrl(base: String, path: String): String {
            val trimmedBase = base.trim().trimEnd('/')
            val httpBase = trimmedBase.toHttpUrlOrNull()
            val apiBase = if (httpBase != null) {
                val basePath = httpBase.encodedPath.trimEnd('/')
                val baseOrigin = strictOriginOf(trimmedBase) ?: FALLBACK_ORIGIN
                when {
                    basePath.isEmpty() -> "$baseOrigin/api"
                    basePath.endsWith("/api", ignoreCase = true) -> "$baseOrigin$basePath"
                    else -> "$baseOrigin$basePath/api"
                }
            } else {
                if (trimmedBase.endsWith("/api", ignoreCase = true)) trimmedBase else "$trimmedBase/api"
            }
            val cleanPath = path.trim()
            var normalizedPath = if (cleanPath.startsWith("/")) cleanPath else "/$cleanPath"
            while (true) {
                normalizedPath = when {
                    normalizedPath.equals("/api", ignoreCase = true) -> ""
                    normalizedPath.startsWith("/api/", ignoreCase = true) -> normalizedPath.substring(4)
                    normalizedPath.startsWith("/api?", ignoreCase = true) -> normalizedPath.substring(4)
                    else -> break
                }
            }
            return "$apiBase$normalizedPath"
        }
    }

    @Volatile
    override var mainUrl = FALLBACK_ORIGIN
    private val domainUpdater = DomainUpdater("nguonc")
    @Volatile
    private var phimApiOrigin = PHIMAPI_DEFAULT_ORIGIN
    private val phimApiDomainUpdater = DomainUpdater("kkanime")
    private val phimApiCache = ConcurrentHashMap<String, PhimApiCacheEntry>()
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

    private val apiClient: OkHttpClient by lazy {
        optimizedClient.newBuilder()
            .connectTimeout(4, TimeUnit.SECONDS)
            .readTimeout(6, TimeUnit.SECONDS)
            .callTimeout(6, TimeUnit.SECONDS)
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

    private val phimApiClient: OkHttpClient by lazy {
        optimizedClient.newBuilder()
            .connectTimeout(2500, TimeUnit.MILLISECONDS)
            .readTimeout(3500, TimeUnit.MILLISECONDS)
            .callTimeout(4000, TimeUnit.MILLISECONDS)
            .build()
    }

    private fun currentMainOrigin(): String =
        strictOriginOf(mainUrl) ?: FALLBACK_ORIGIN

    private suspend fun ensureDomain(force: Boolean = false) =
        domainUpdater.ensure(http, force) { resolved ->
            strictOriginOf(resolved)?.let { mainUrl = it }
        }

    private fun originOf(url: String): String =
        strictOriginOf(url) ?: currentMainOrigin()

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
        val path = url.substringBefore('?').substringBefore('#').lowercase(Locale.ROOT)
        return when {
            path.endsWith(".mpd") -> ExtractorLinkType.DASH
            VIDEO_EXTENSIONS.any { path.endsWith(it) } -> ExtractorLinkType.VIDEO
            else -> ExtractorLinkType.M3U8
        }
    }

    private fun isLikelyStreamcEmbed(url: String): Boolean {
        val parsed = url.toHttpUrlOrNull() ?: return false
        val host = parsed.host.lowercase(Locale.ROOT)
        val path = parsed.encodedPath.lowercase(Locale.ROOT)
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
            if (isLikelyStreamcEmbed(normalized)) continue
            val path = normalized.substringBefore('?').substringBefore('#').lowercase(Locale.ROOT)
            if (MEDIA_EXTENSIONS.any { path.endsWith(it) } || path.contains("/eyj")) return normalized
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

    private fun readUtf8Bounded(body: ResponseBody, maxBytes: Int): String? {
        val declaredLen = body.contentLength()
        if (declaredLen > maxBytes.toLong()) return null
        val input = body.byteStream()
        val buffer = ByteArray(16 * 1024)
        val initialCap = if (declaredLen in 1L..maxBytes.toLong()) declaredLen.toInt() else minOf(maxBytes, 8 * 1024)
        val out = ByteArrayOutputStream(initialCap)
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
        data class Ok(val json: JSONObject, val updatedMainUrl: Boolean = false) : ApiFetchResult()
        data class NotFound(val isJson: Boolean) : ApiFetchResult()
        data class RateLimited(val retryAfterMs: Long) : ApiFetchResult()
        data class ServerError(val code: Int) : ApiFetchResult()
        data class DomainIssue(val retryableSameDomain: Boolean) : ApiFetchResult()
    }

    private fun parseRetryAfterMs(headerValue: String?): Long {
        val raw = headerValue?.trim()?.takeIf { it.isNotEmpty() } ?: return 600L
        val retrySec = raw.toLongOrNull()
        if (retrySec != null) {
            return when {
                retrySec <= 0L -> 300L
                retrySec > 2L -> 2_000L
                else -> (retrySec * 1000L).coerceIn(300L, 2_000L)
            }
        }
        return try {
            val fmt = SimpleDateFormat("EEE, dd MMM yyyy HH:mm:ss zzz", Locale.US).apply {
                timeZone = TimeZone.getTimeZone("GMT")
            }
            val parsed = fmt.parse(raw) ?: return 600L
            val delta = parsed.time - System.currentTimeMillis()
            if (delta <= 0L) 300L else delta.coerceIn(300L, 2_000L)
        } catch (_: Exception) {
            600L
        }
    }

    private suspend fun fetchApiJson(
        path: String,
        baseUrl: String = currentMainOrigin(),
        allowDomainUpdate: Boolean = true
    ): ApiFetchResult = withContext(Dispatchers.IO) {
        val reqUrl = buildApiUrl(baseUrl, path)
        val reqHttpUrl = reqUrl.toHttpUrlOrNull()
            ?: return@withContext ApiFetchResult.DomainIssue(retryableSameDomain = false)
        val reqBuilder = Request.Builder().url(reqHttpUrl)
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
                    return@use ApiFetchResult.RateLimited(parseRetryAfterMs(resp.header("Retry-After")))
                }
                if (code in 500..599) {
                    return@use ApiFetchResult.ServerError(code)
                }
                if (code == 404 || code == 422) {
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
                val hasDataKey = API_DATA_KEYS.any { json.has(it) }
                val statusValue = json.str("status")
                if (!hasDataKey && (statusValue == null || statusValue.equals("error", ignoreCase = true))) {
                    return@use ApiFetchResult.DomainIssue(retryableSameDomain = false)
                }
                // Tự động theo domain mới nếu API redirect 301/302 sang domain khác và trả JSON hợp lệ
                val finalHttpUrl = resp.request.url
                val isHttpsDowngrade = reqHttpUrl.scheme.equals("https", ignoreCase = true) &&
                    finalHttpUrl.scheme.equals("http", ignoreCase = true)
                val looksLikeApiPayload = hasDataKey || statusValue.equals("success", ignoreCase = true)
                var updatedMainUrl = false
                if (allowDomainUpdate &&
                    resp.priorResponse != null &&
                    !isHttpsDowngrade &&
                    looksLikeApiPayload &&
                    finalHttpUrl.host.contains('.') &&
                    !finalHttpUrl.host.equals(reqHttpUrl.host, ignoreCase = true) &&
                    finalHttpUrl.encodedPath.equals(reqHttpUrl.encodedPath, ignoreCase = true) &&
                    (finalHttpUrl.scheme.equals("https", ignoreCase = true) ||
                        finalHttpUrl.scheme.equals("http", ignoreCase = true))
                ) {
                    strictOriginOf(finalHttpUrl.toString())?.let { newOrigin ->
                        mainUrl = newOrigin
                        updatedMainUrl = true
                    }
                }
                ApiFetchResult.Ok(json, updatedMainUrl)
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

    private suspend fun tryFallbackApi(
        path: String,
        triedUrls: MutableSet<String>,
        expectedOrigin: String,
        promoteMainUrlOnOk: Boolean
    ): JSONObject? {
        val fallbackUrl = buildApiUrl(FALLBACK_API_BASE, path)
        if (!triedUrls.add(fallbackUrl)) return null
        val res = fetchApiJson(path, FALLBACK_API_BASE, allowDomainUpdate = promoteMainUrlOnOk)
        if (res is ApiFetchResult.Ok) {
            if (promoteMainUrlOnOk && !res.updatedMainUrl && currentMainOrigin() == expectedOrigin) {
                mainUrl = FALLBACK_ORIGIN
            }
            return res.json
        }
        return null
    }

    // Gọi API, xử lý 429/5xx/404/422 đúng cách; cập nhật domain từ domains.json và fallback về FALLBACK_API_BASE nếu lỗi
    private suspend fun apiGet(path: String): JSONObject? {
        val beforeUrl = currentMainOrigin()
        val triedUrls = HashSet<String>(4)
        triedUrls.add(buildApiUrl(beforeUrl, path))
        return when (val first = fetchApiJson(path, beforeUrl, allowDomainUpdate = true)) {
            is ApiFetchResult.Ok -> first.json
            is ApiFetchResult.NotFound -> {
                if (first.isJson) {
                    return if (beforeUrl != FALLBACK_ORIGIN) {
                        tryFallbackApi(path, triedUrls, expectedOrigin = beforeUrl, promoteMainUrlOnOk = true)
                    } else {
                        null
                    }
                }
                ensureDomain(force = true)
                val updatedOrigin = currentMainOrigin()
                if (updatedOrigin != beforeUrl && triedUrls.add(buildApiUrl(updatedOrigin, path))) {
                    val second = fetchApiJson(path, updatedOrigin, allowDomainUpdate = true)
                    if (second is ApiFetchResult.Ok) return second.json
                }
                tryFallbackApi(path, triedUrls, expectedOrigin = updatedOrigin, promoteMainUrlOnOk = true)
            }
            is ApiFetchResult.RateLimited -> {
                delay(first.retryAfterMs)
                val retry = fetchApiJson(path, beforeUrl, allowDomainUpdate = true)
                if (retry is ApiFetchResult.Ok) return retry.json
                tryFallbackApi(path, triedUrls, expectedOrigin = beforeUrl, promoteMainUrlOnOk = false)
            }
            is ApiFetchResult.ServerError -> {
                delay(350L)
                when (val retry = fetchApiJson(path, beforeUrl, allowDomainUpdate = true)) {
                    is ApiFetchResult.Ok -> retry.json
                    is ApiFetchResult.DomainIssue -> {
                        ensureDomain(force = true)
                        val updatedOrigin = currentMainOrigin()
                        if (updatedOrigin != beforeUrl && triedUrls.add(buildApiUrl(updatedOrigin, path))) {
                            val second = fetchApiJson(path, updatedOrigin, allowDomainUpdate = true)
                            if (second is ApiFetchResult.Ok) return second.json
                        }
                        tryFallbackApi(path, triedUrls, expectedOrigin = updatedOrigin, promoteMainUrlOnOk = true)
                    }
                    else -> tryFallbackApi(path, triedUrls, expectedOrigin = beforeUrl, promoteMainUrlOnOk = false)
                }
            }
            is ApiFetchResult.DomainIssue -> {
                ensureDomain(force = true)
                val updatedOrigin = currentMainOrigin()
                if (updatedOrigin != beforeUrl && triedUrls.add(buildApiUrl(updatedOrigin, path))) {
                    val second = fetchApiJson(path, updatedOrigin, allowDomainUpdate = true)
                    if (second is ApiFetchResult.Ok) return second.json
                    return tryFallbackApi(path, triedUrls, expectedOrigin = updatedOrigin, promoteMainUrlOnOk = true)
                }
                tryFallbackApi(path, triedUrls, expectedOrigin = beforeUrl, promoteMainUrlOnOk = true)?.let { return it }
                if (first.retryableSameDomain) {
                    delay(200L)
                    (fetchApiJson(path, beforeUrl, allowDomainUpdate = true) as? ApiFetchResult.Ok)?.json
                } else {
                    null
                }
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
        for (raw in names) {
            if (raw.isNullOrBlank()) continue
            for (p in SEASON_PATTERNS) {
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

    private fun toSearchResponse(item: JSONObject, baseUrl: String = currentMainOrigin()): SearchResponse? {
        val slug = item.str("slug")?.trim('/')?.takeIf { it.isNotEmpty() } ?: return null
        val title = item.str("name") ?: return null
        // NguonC: thumb_url là poster dọc (300x450), poster_url là ảnh nền ngang (2048x1152)
        val poster = fixUrlNull(item.str("thumb_url") ?: item.str("poster_url"))
        val total = EpisodeProgressHelper.parsePositiveInt(item.opt("total_episodes")) ?: 1

        // Nhãn DUB / SUB + số tập hiện ngoài poster
        val langText = (item.str("language") ?: "").lowercase()
        val hasDub = dubWords.any { langText.contains(it) }
        val hasSub = subWords.any { langText.contains(it) } || !hasDub
        val rawEp = item.str("current_episode") ?: ""
        val isFullMovie = total <= 1 && FULL_EP_REGEX.containsMatchIn(rawEp)
        val epCount = EpisodeProgressHelper.parseEpCountFromBadge(
            rawEp,
            isMovie = isFullMovie
        ) ?: if (isFullMovie) total else null

        return newAnimeSearchResponse(title, "$baseUrl/phim/$slug", TvType.Anime) {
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
        val cur = (item.str("current_episode") ?: "").lowercase(Locale.ROOT)
        if (cur.contains("hoàn tất") || cur.contains("hoan tat") ||
            cur.contains("hoàn thành") || cur.contains("hoan thanh") ||
            cur.contains("trọn bộ") || cur.contains("tron bo") ||
            cur.contains("complete") ||
            cur.contains("trailer") || cur.contains("sắp chiếu") || cur.contains("sap chieu") ||
            cur.contains("teaser") || cur.contains("preview") ||
            FULL_EP_REGEX.containsMatchIn(cur) || END_WORD_REGEX.containsMatchIn(cur)
        ) {
            return false
        }
        val pair = EP_PAIR_REGEX.find(cur)
        val pairCur = pair?.groupValues?.getOrNull(1)?.toIntOrNull()
        val pairTotal = pair?.groupValues?.getOrNull(2)?.toIntOrNull()
        if (pairCur != null && pairTotal != null && pairTotal > 0) {
            return pairCur < pairTotal
        }
        val total = EpisodeProgressHelper.parsePositiveInt(item.opt("total_episodes")) ?: 0
        val epNum = pairCur ?: EpisodeProgressHelper.parseEpCountFromBadge(cur)
        if (total > 1) return epNum == null || epNum < total
        return cur.contains("tập") || cur.contains("tap") ||
            cur.contains("đang chiếu") || cur.contains("dang chieu") || cur.contains("ongoing")
    }

    private fun parseItems(json: JSONObject): List<SearchResponse> {
        val arr = json.optJSONArray("items")
            ?: json.optJSONObject("data")?.optJSONArray("items")
            ?: return emptyList()
        val baseUrl = currentMainOrigin()
        val result = ArrayList<SearchResponse>(arr.length())
        for (i in 0 until arr.length()) {
            val obj = arr.optJSONObject(i) ?: continue
            val res = toSearchResponse(obj, baseUrl) ?: continue
            result.add(res)
        }
        return result
    }

    private fun parsePaginateObj(json: JSONObject): JSONObject? =
        json.optJSONObject("paginate")
            ?: json.optJSONObject("data")?.optJSONObject("paginate")
            ?: json.optJSONObject("params")?.optJSONObject("pagination")

    private fun hasMoreFromPaginate(paginate: JSONObject, requestedPage: Int): Boolean {
        val curr = EpisodeProgressHelper.parsePositiveInt(
            if (!paginate.isNull("current_page")) paginate.opt("current_page") else paginate.opt("currentPage")
        ) ?: requestedPage
        val total = EpisodeProgressHelper.parsePositiveInt(
            when {
                !paginate.isNull("total_page") -> paginate.opt("total_page")
                !paginate.isNull("total_pages") -> paginate.opt("total_pages")
                !paginate.isNull("totalPages") -> paginate.opt("totalPages")
                !paginate.isNull("last_page") -> paginate.opt("last_page")
                else -> null
            }
        )
        if (total == null) {
            val totalItems = EpisodeProgressHelper.parsePositiveInt(paginate.opt("total_items"))
            val perPage = EpisodeProgressHelper.parsePositiveInt(paginate.opt("items_per_page"))
            if (totalItems != null && perPage != null) {
                val computed = (totalItems.toLong() + perPage.toLong() - 1L) / perPage.toLong()
                return curr.toLong() < computed && requestedPage.toLong() < computed && requestedPage < MAX_PAGINATION_PAGES
            }
            return false
        }
        return curr < total && requestedPage < total && requestedPage < MAX_PAGINATION_PAGES
    }

    // ---------- Trang chủ ----------

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        val safePage = page.coerceAtLeast(1)
        if (safePage > MAX_PAGINATION_PAGES) {
            return newHomePageResponse(request.name, emptyList(), false)
        }
        val reqData = request.data
        if (reqData == "phim-dang-chieu" || reqData == "danh-sach/phim-dang-chieu") {
            val startPage = (safePage - 1) * 2 + 1
            if (startPage > MAX_PAGINATION_PAGES) {
                return newHomePageResponse(request.name, emptyList(), false)
            }
            val pagesToFetch = if (startPage + 1 <= MAX_PAGINATION_PAGES) {
                listOf(startPage, startPage + 1)
            } else {
                listOf(startPage)
            }
            val pageResponses = pagesToFetch.amap { p ->
                p to apiGet("/api/films/phim-moi-cap-nhat?page=$p")
            }
            val baseUrl = currentMainOrigin()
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
                        toSearchResponse(obj, baseUrl)?.let { res ->
                            if (seenUrls.add(res.url)) results.add(res)
                        }
                    }
                }
                val paginate = parsePaginateObj(json)
                if (p >= highestPage) {
                    highestPage = p
                    hasMore = if (paginate != null) {
                        hasMoreFromPaginate(paginate, p)
                    } else {
                        arr.length() >= 10 && p < MAX_PAGINATION_PAGES
                    }
                }
            }
            val deduped = PageDeduplicator.dedupePage("nguonc|$reqData", safePage, results)
            return newHomePageResponse(request.name, deduped, hasNext = hasMore && deduped.isNotEmpty())
        }

        val mappedPath = when (reqData) {
            "quoc-gia/au-my" -> "quoc-gia/my"
            else -> reqData
        }
        val json = apiGet("/api/films/$mappedPath?page=$safePage")
        val rawItems = if (json != null) parseItems(json) else emptyList()
        val paginate = json?.let { parsePaginateObj(it) }
        val hasMore = if (paginate != null) {
            hasMoreFromPaginate(paginate, safePage)
        } else {
            rawItems.size >= 10 && safePage < MAX_PAGINATION_PAGES
        }
        val items = PageDeduplicator.dedupePage("nguonc|$reqData", safePage, rawItems)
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

    private data class SpecialMeta(
        val kind: String,
        val kindRank: Int,
        val num: Int?,
        val subFraction: Int,
        val mergeKey: String,
        val displayLabel: String
    )

    private fun parseSpecialMeta(rawName: String): SpecialMeta? {
        val trimmed = rawName.trim()
        if (trimmed.isEmpty()) return null
        val cleaned = EP_PREFIX_REGEX.replace(trimmed, "").trim().ifEmpty { trimmed }
        val match = SPECIAL_LABEL_REGEX.find(cleaned) ?: return null
        val rawTag = match.groupValues[1].lowercase(Locale.ROOT).replace(MULTI_SPACE_REGEX, " ")
        val (kind, displayPrefix) = when {
            rawTag == "ova" -> "ova" to "OVA"
            rawTag == "ona" -> "ona" to "ONA"
            rawTag == "oad" -> "oad" to "OAD"
            rawTag == "special" -> "sp" to "Special"
            rawTag == "sp" -> "sp" to "SP"
            rawTag == "ngoại truyện" || rawTag == "ngoai truyen" -> "ngoai_truyen" to "Ngoại truyện"
            rawTag == "extra" -> "extra" to "Extra"
            rawTag == "bonus" -> "bonus" to "Bonus"
            rawTag == "recap" -> "recap" to "Recap"
            rawTag == "pv" -> "pv" to "PV"
            rawTag == "movie" -> "movie" to "Movie"
            rawTag == "phim ngắn" || rawTag == "phim ngan" -> "phim_ngan" to "Phim ngắn"
            else -> rawTag to match.groupValues[1].replaceFirstChar { it.uppercase(Locale.ROOT) }
        }
        val after = cleaned.substring(match.range.last + 1)
        val before = cleaned.substring(0, match.range.first)
        val numToken = SPECIAL_AFTER_NUM_REGEX.find(after)?.groupValues?.getOrNull(1)
            ?: SPECIAL_BEFORE_NUM_REGEX.find(before)?.groupValues?.getOrNull(1)
            ?: SPECIAL_ANY_NUM_REGEX.find(cleaned)?.groupValues?.getOrNull(1)
        val num = numToken?.substringBefore('.')?.toIntOrNull()
        val subFraction = if (numToken != null && numToken.contains('.')) {
            numToken.substringAfter('.').toIntOrNull() ?: 0
        } else {
            0
        }
        val rank = SPECIAL_KIND_RANK[kind] ?: 99
        val mergeKey = if (num != null) {
            if (subFraction > 0) "$kind:$num.$subFraction" else "$kind:$num"
        } else {
            "$kind:${cleaned.lowercase(Locale.ROOT).replace(MULTI_SPACE_REGEX, " ")}"
        }
        val displayLabel = if (num != null) {
            if (subFraction > 0) "$displayPrefix $num.$subFraction" else "$displayPrefix $num"
        } else {
            cleaned.replace(MULTI_SPACE_REGEX, " ")
        }
        return SpecialMeta(
            kind = kind,
            kindRank = rank,
            num = num,
            subFraction = subFraction,
            mergeKey = mergeKey,
            displayLabel = displayLabel
        )
    }

    private fun normalizeEpKey(rawName: String): String {
        val trimmed = rawName.trim()
        if (trimmed.equals("Full", ignoreCase = true)) return "full"
        parseSpecialMeta(trimmed)?.let { return it.mergeKey }
        val stripped = EP_PREFIX_REGEX.replace(trimmed, "").trim()
        if (stripped.equals("Full", ignoreCase = true)) return "full"
        if (stripped.isNotEmpty() && stripped.all { it.isDigit() }) {
            return (stripped.toIntOrNull() ?: stripped).toString()
        }
        val decParts = stripped.split('.')
        if (decParts.size == 2 && decParts[0].isNotEmpty() && decParts[1].isNotEmpty() &&
            decParts[0].all { it.isDigit() } && decParts[1].all { it.isDigit() }
        ) {
            val whole = decParts[0].toIntOrNull() ?: decParts[0]
            val frac = decParts[1].toIntOrNull() ?: decParts[1]
            return if (frac == 0) "$whole" else "$whole.$frac"
        }
        return (stripped.ifEmpty { trimmed }).lowercase(Locale.ROOT)
    }

    override suspend fun load(url: String): LoadResponse? {
        val pathOnly = url.toHttpUrlOrNull()?.encodedPath ?: url.substringBefore("?").substringBefore("#")
        val trimmedPath = pathOnly.trimEnd('/')
        val slug = PHIM_SLUG_REGEX.find(trimmedPath)?.groupValues?.getOrNull(1)?.trim()
            ?.takeIf { it.isNotEmpty() }
            ?: if (trimmedPath.equals("/phim", ignoreCase = true) ||
                trimmedPath.equals("/api/film", ignoreCase = true)
            ) {
                ""
            } else {
                trimmedPath.substringAfterLast("/").trim()
            }
        if (slug.isBlank()) return null
        val json = apiGet("/api/film/$slug") ?: return null
        val movie = json.optJSONObject("movie")
            ?: json.optJSONObject("data")?.optJSONObject("movie")
            ?: json.optJSONObject("data")?.optJSONObject("item")
            ?: return null

        val title = movie.str("name") ?: return null
        val mainOrigin = currentMainOrigin()
        val poster = fixUrlNull(movie.str("thumb_url") ?: movie.str("poster_url"))
        val background = fixUrlNull(movie.str("poster_url") ?: movie.str("thumb_url"))
        val plot = movie.str("description")?.let { stripHtml(it).takeIf { s -> s.isNotEmpty() } }
        val totalEpisodes = EpisodeProgressHelper.parsePositiveInt(movie.opt("total_episodes")) ?: 0
        val langText = (movie.str("language") ?: "").lowercase()
        val rawActors = ArrayList<String>()
        val castsArr = movie.optJSONArray("casts") ?: movie.optJSONArray("actor")
        if (castsArr != null) {
            for (i in 0 until castsArr.length()) {
                val rawItem = castsArr.opt(i)
                val actor = when (rawItem) {
                    is JSONObject -> rawItem.str("name")
                    is JSONArray, null, JSONObject.NULL -> null
                    else -> rawItem.toString().trim()
                } ?: continue
                if (actor.isNotEmpty() && !actor.equals("null", ignoreCase = true) &&
                    !actor.equals("Đang cập nhật", ignoreCase = true)
                ) {
                    rawActors.add(actor)
                }
            }
        } else {
            movie.str("casts")
                ?.split(",")
                ?.map { it.trim() }
                ?.filter {
                    it.isNotEmpty() && !it.equals("Đang cập nhật", ignoreCase = true)
                }
                ?.let { rawActors.addAll(it) }
        }

        // Năm + thể loại + định dạng + quốc gia
        var year: Int? = movie.str("year")?.toIntOrNull()?.takeIf { it in 1888..2100 }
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
                        groupName.contains("Năm", ignoreCase = true) ->
                            year = itemName.toIntOrNull()?.takeIf { it in 1888..2100 } ?: year
                        groupName.contains("Thể loại", ignoreCase = true) ->
                            if (!tags.contains(itemName)) tags.add(itemName)
                        groupName.contains("Định dạng", ignoreCase = true) ->
                            if (!formats.contains(itemName)) formats.add(itemName)
                        groupName.contains("Quốc gia", ignoreCase = true) ->
                            if (!countries.contains(itemName)) countries.add(itemName)
                    }
                }
            }
        } else {
            movie.optJSONArray("category")?.let { catArr ->
                for (i in 0 until catArr.length()) {
                    val itemName = catArr.optJSONObject(i)?.str("name") ?: continue
                    if (!tags.contains(itemName)) tags.add(itemName)
                }
            }
        }

        // Nếu tên server không ghi rõ loại thì đoán theo ngôn ngữ của phim
        val langHasDub = dubWords.any { langText.contains(it) }
        val langHasSub = subWords.any { langText.contains(it) }
        val defaultKind = if (langHasDub && !langHasSub) "dub" else "sub"

        val tmdbObj = movie.optJSONObject("tmdb")
        val tmdbRawType = tmdbObj?.str("type")?.lowercase(Locale.ROOT)?.trim()
        val tmdbSeason = EpisodeProgressHelper.parsePositiveInt(tmdbObj?.opt("season")) ?: 0
        val metaTmdbId = EpisodeProgressHelper.parsePositiveInt(tmdbObj?.opt("id")) ?: 0
        val origName = movie.str("original_name") ?: movie.str("origin_name") ?: ""

        // Gom các tập: mỗi tập có thể có nhiều server, tách riêng Thuyết minh và Vietsub
        val dubMap = LinkedHashMap<String, Pair<String, JSONArray>>()
        val subMap = LinkedHashMap<String, Pair<String, JSONArray>>()
        val allLinks = JSONArray()
        val servers = movie.optJSONArray("episodes")
            ?: json.optJSONArray("episodes")
            ?: json.optJSONObject("data")?.optJSONArray("episodes")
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
                    val epM3u8 = normalizeStreamUrl(ep.str("m3u8") ?: ep.str("link_m3u8"), mainOrigin) ?: ""
                    val epEmbed = normalizeStreamUrl(ep.str("embed") ?: ep.str("link_embed"), mainOrigin) ?: ""
                    if (epM3u8.isEmpty() && epEmbed.isEmpty()) continue
                    val epKey = normalizeEpKey(epName)
                    val link = JSONObject()
                    link.put("server", serverName)
                    link.put("m3u8", epM3u8)
                    link.put("embed", epEmbed)
                    link.put("slug", slug)
                    link.put("epKey", epKey)
                    link.put("kind", kind)
                    link.put("tmdbId", metaTmdbId)
                    link.put("tmdbType", tmdbRawType.orEmpty())
                    link.put("tmdbSeason", tmdbSeason)
                    link.put("title", title)
                    link.put("origName", origName)
                    link.put("year", year ?: 0)
                    target.getOrPut(epKey) { epName to JSONArray() }.second.put(link)
                    allLinks.put(link)
                }
            }
        }

        val isMovieFormat = formats.any { it.contains("Phim lẻ", ignoreCase = true) } ||
            (tmdbRawType == "movie" && formats.none { it.contains("Phim bộ", ignoreCase = true) })
        val isSingleMovie = isMovieFormat && totalEpisodes <= 1 && dubMap.size <= 1 && subMap.size <= 1

        val isAnimeHint = formats.any { it.contains("Hoạt hình", ignoreCase = true) || it.contains("Anime", ignoreCase = true) } ||
            tags.any { it.contains("Hoạt hình", ignoreCase = true) || it.contains("Anime", ignoreCase = true) }
        val isAsianCountry = countries.any { c ->
            ASIAN_COUNTRY_KEYWORDS.any { c.contains(it, ignoreCase = true) }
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
        val fullUrl = "$mainOrigin/phim/$slug"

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
        val (dubEpisodes, dubMaxRegular) = buildEpisodes(dubMap, episodeSeason)
        val (subEpisodes, subMaxRegular) = buildEpisodes(subMap, episodeSeason)
        val rawMaxRegular = maxOf(dubMaxRegular, subMaxRegular)
        val actualMaxEp = if (rawMaxRegular > 0) rawMaxRegular else maxOf(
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

    private data class ParsedEpEntry(
        val label: String,
        val isSpecial: Boolean,
        val specialKindRank: Int,
        val baseNum: Int?,
        val subFraction: Int,
        val sourceOrder: Int,
        val links: JSONArray
    )

    private fun parseEpisodeParts(rawName: String, links: JSONArray, sourceOrder: Int): ParsedEpEntry {
        val epName = rawName.trim()
        val special = parseSpecialMeta(epName)
        if (special != null) {
            return ParsedEpEntry(
                label = special.displayLabel.ifEmpty { "Special" },
                isSpecial = true,
                specialKindRank = special.kindRank,
                baseNum = special.num,
                subFraction = special.subFraction,
                sourceOrder = sourceOrder,
                links = links
            )
        }
        val numToken = when {
            epName.isEmpty() -> null
            epName.all { it.isDigit() } -> epName
            else -> EP_LABELED_REGEX.find(epName)?.groupValues?.getOrNull(1)
                ?: EP_LEADING_REGEX.find(epName)?.groupValues?.getOrNull(1)
        }
        val baseNum = numToken?.substringBefore('.')?.toIntOrNull()?.takeIf { it > 0 }
        val subFraction = if (numToken != null && numToken.contains('.')) {
            numToken.substringAfter('.').toIntOrNull() ?: 0
        } else {
            0
        }
        val label = when {
            epName.isEmpty() -> "Tập ${sourceOrder + 1}"
            epName.equals("Full", ignoreCase = true) -> "Full"
            epName.all { it.isDigit() } -> "Tập $epName"
            else -> epName
        }
        return ParsedEpEntry(
            label = label,
            isSpecial = false,
            specialKindRank = 0,
            baseNum = baseNum,
            subFraction = subFraction,
            sourceOrder = sourceOrder,
            links = links
        )
    }

    private fun buildEpisodes(map: Map<String, Pair<String, JSONArray>>, season: Int?): Pair<List<Episode>, Int> {
        if (map.isEmpty()) return emptyList<Episode>() to 0
        val parsed = ArrayList<ParsedEpEntry>(map.size)
        var order = 0
        for ((_, entry) in map) {
            val (rawName, links) = entry
            parsed.add(parseEpisodeParts(rawName, links, order++))
        }
        val sorted = parsed.sortedWith(
            compareBy<ParsedEpEntry>(
                { it.isSpecial },
                { it.specialKindRank },
                { it.baseNum ?: Int.MAX_VALUE },
                { it.subFraction },
                { it.sourceOrder },
                { it.label }
            )
        )
        val usedRegularNums = HashSet<Int>()
        for (item in sorted) {
            if (!item.isSpecial && item.baseNum != null && item.subFraction == 0) {
                usedRegularNums.add(item.baseNum)
            }
        }
        val maxRegular = usedRegularNums.maxOrNull() ?: 0
        var nextFallback = maxRegular + 1
        val list = ArrayList<Episode>(sorted.size)
        for (item in sorted) {
            val assignedNum = when {
                !item.isSpecial && item.baseNum != null && item.subFraction == 0 -> item.baseNum
                !item.isSpecial && item.label.equals("Full", ignoreCase = true) && usedRegularNums.add(1) -> 1
                else -> nextFallback++
            }
            list.add(
                newEpisode(item.links.toString()) {
                    this.name = item.label
                    this.episode = assignedNum
                    if (season != null && season > 0) {
                        this.season = season
                    }
                }
            )
        }
        return list to maxRegular
    }

    // ---------- Lấy link phát ----------

    private fun safeResolutionHint(serverName: String, url: String): Int {
        val cleanLabel = EP_LABELED_REGEX.replace(serverName, " ")
        return resolutionFromHint(cleanLabel, url)
    }

    private fun parsePlaylistMaxQuality(playlist: String?): Int {
        if (playlist.isNullOrBlank() || !playlist.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return 0
        var best = 0
        for (m in STREAM_INF_RES_REGEX.findAll(playlist)) {
            val w = m.groupValues[1].toIntOrNull() ?: continue
            val h = m.groupValues[2].toIntOrNull() ?: continue
            val q = when {
                h >= 4000 || w >= 7500 -> 4320
                h >= 2000 || w >= 3800 -> 2160
                h >= 1400 || w >= 2500 -> 1440
                h >= 1000 || w >= 1900 -> 1080
                h >= 700 || w >= 1200 -> 720
                h >= 460 || w >= 800 -> 480
                h >= 340 || w >= 600 -> 360
                else -> 0
            }
            if (q > best) best = q
        }
        return best
    }

    private fun isUsableHlsPlaylist(text: String?): Boolean {
        if (text.isNullOrBlank()) return false
        val trimmed = text.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (!trimmed.startsWith("#EXTM3U", ignoreCase = true)) return false
        if (trimmed.contains("#ENC-AESGCM", ignoreCase = true)) return false
        if (trimmed.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return true
        return trimmed.lineSequence().any { line ->
            val t = line.trim()
            t.isNotEmpty() && !t.startsWith("#")
        }
    }

    private fun sniffBinaryMediaType(buf: ByteArray, len: Int): ExtractorLinkType? {
        if (len < 4) return null
        if (len >= 8 && buf[4] == 'f'.code.toByte() && buf[5] == 't'.code.toByte() &&
            buf[6] == 'y'.code.toByte() && buf[7] == 'p'.code.toByte()
        ) return ExtractorLinkType.VIDEO
        if ((buf[0].toInt() and 0xFF) == 0x1A && (buf[1].toInt() and 0xFF) == 0x45 &&
            (buf[2].toInt() and 0xFF) == 0xDF && (buf[3].toInt() and 0xFF) == 0xA3
        ) return ExtractorLinkType.VIDEO
        if (buf[0] == 'F'.code.toByte() && buf[1] == 'L'.code.toByte() && buf[2] == 'V'.code.toByte()) {
            return ExtractorLinkType.VIDEO
        }
        if (len >= 189 && (buf[0].toInt() and 0xFF) == 0x47 && (buf[188].toInt() and 0xFF) == 0x47) {
            return ExtractorLinkType.VIDEO
        }
        return null
    }

    private data class MediaReadResult(
        val playlistText: String?,
        val detectedType: ExtractorLinkType? = null,
        val isInvalidBody: Boolean = false
    )

    private fun readPlaylistOrSniff(body: ResponseBody, contentType: String): MediaReadResult {
        val isMpegUrl = contentType.contains("mpegurl")
        if (!isMpegUrl) {
            if (contentType.startsWith("video/") || contentType.startsWith("audio/")) {
                return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.VIDEO)
            }
            if (contentType.contains("dash+xml")) {
                return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.DASH)
            }
        }
        val input = body.byteStream()
        val buffer = ByteArray(16 * 1024)
        var headLen = 0
        while (headLen < 512) {
            val n = input.read(buffer, headLen, buffer.size - headLen)
            if (n < 0) break
            headLen += n
        }
        if (headLen == 0) {
            return MediaReadResult(playlistText = null, isInvalidBody = true)
        }
        if (!isMpegUrl) {
            sniffBinaryMediaType(buffer, headLen)?.let { binType ->
                return MediaReadResult(playlistText = null, detectedType = binType)
            }
        }
        val headText = String(buffer, 0, headLen, Charsets.UTF_8)
        val trimmedHead = headText.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (!trimmedHead.startsWith("#EXTM3U", ignoreCase = true)) {
            if (trimmedHead.contains("<MPD", ignoreCase = true)) {
                return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.DASH)
            }
            return MediaReadResult(playlistText = null, isInvalidBody = true)
        }
        if (body.contentLength() > MAX_PLAYLIST_BYTES.toLong()) {
            return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.M3U8)
        }
        val out = ByteArrayOutputStream(maxOf(headLen, 4096))
        out.write(buffer, 0, headLen)
        var total = headLen
        while (true) {
            val n = input.read(buffer)
            if (n < 0) break
            total += n
            if (total > MAX_PLAYLIST_BYTES) {
                return MediaReadResult(playlistText = null, detectedType = ExtractorLinkType.M3U8)
            }
            out.write(buffer, 0, n)
        }
        val fullText = out.toString("UTF-8").trimStart { it.isWhitespace() || it == '\uFEFF' }
        return if (isUsableHlsPlaylist(fullText)) {
            MediaReadResult(playlistText = fullText, detectedType = ExtractorLinkType.M3U8)
        } else {
            MediaReadResult(playlistText = null, isInvalidBody = true)
        }
    }

    private data class ResolvedServerLink(
        val label: String,
        val streamUrl: String,
        val referer: String,
        val headers: Map<String, String>,
        val type: ExtractorLinkType,
        val qHint: Int,
        val prefetchedPlaylist: String? = null,
        val verifiedAlive: Boolean = false,
        val isPreferredLang: Boolean = true
    )

    private data class StreamcResolution(
        val url: String,
        val prefetchedPlaylist: String?,
        val headers: Map<String, String>,
        val referer: String,
        val type: ExtractorLinkType = ExtractorLinkType.M3U8,
        val verifiedAlive: Boolean = false,
        val probeState: Int = 0
    )

    private data class MediaProbeResponse(
        val code: Int,
        val finalUrl: String,
        val readResult: MediaReadResult?
    )

    private suspend fun probePlaylistForStreamc(
        url: String,
        headers: Map<String, String>
    ): MediaProbeResponse = withContext(Dispatchers.IO) {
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
                if (!resp.isSuccessful) return@use MediaProbeResponse(code, finalUrl, null)
                val body = resp.body ?: return@use MediaProbeResponse(code, finalUrl, MediaReadResult(null, isInvalidBody = true))
                val contentType = body.contentType()?.toString()?.lowercase(Locale.ROOT).orEmpty()
                MediaProbeResponse(code, finalUrl, readPlaylistOrSniff(body, contentType))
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

    private sealed class MediaProbeOutcome {
        data class Valid(val resolution: StreamcResolution) : MediaProbeOutcome()
        data class AuthDenied(val url: String) : MediaProbeOutcome()
        data class Dead(val url: String) : MediaProbeOutcome()
        data class Transient(val resolution: StreamcResolution) : MediaProbeOutcome()
    }

    private fun extractFirstMediaSegmentUrl(playlistText: String, baseUrlStr: String): String? {
        if (playlistText.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return null
        val baseUrl = baseUrlStr.toHttpUrlOrNull() ?: return null
        var mapFallback: String? = null
        var expectSeg = false
        for (rawLine in playlistText.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-MAP", ignoreCase = true) && mapFallback == null) {
                    val uri = MAP_URI_REGEX.find(line)?.groupValues?.getOrNull(1)
                    if (!uri.isNullOrBlank()) {
                        mapFallback = baseUrl.resolve(uri)?.toString()
                    }
                } else if (line.startsWith("#EXTINF", ignoreCase = true)) {
                    expectSeg = true
                }
                continue
            }
            if (expectSeg) {
                return baseUrl.resolve(line)?.toString() ?: mapFallback
            }
        }
        return mapFallback
    }

    private fun extractBestVariantUrl(playlistText: String, baseUrlStr: String): String? {
        if (!playlistText.contains("#EXT-X-STREAM-INF", ignoreCase = true)) return null
        val baseUrl = baseUrlStr.toHttpUrlOrNull() ?: return null
        var expectVariant = false
        var curRes = 0
        var curBw = 0L
        var bestUrl: String? = null
        var bestRes = -1
        var bestBw = -1L
        for (rawLine in playlistText.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    expectVariant = true
                    val resMatch = STREAM_INF_RES_REGEX.find(line)
                    val w = resMatch?.groupValues?.getOrNull(1)?.toIntOrNull() ?: 0
                    val h = resMatch?.groupValues?.getOrNull(2)?.toIntOrNull() ?: 0
                    curRes = maxOf(h, if (w > 0) (w * 9) / 16 else 0)
                    curBw = STREAM_INF_BW_REGEX.find(line)?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                }
                continue
            }
            if (expectVariant) {
                val resolved = baseUrl.resolve(line)?.toString()
                if (resolved != null && (bestUrl == null || curRes > bestRes || (curRes == bestRes && curBw > bestBw))) {
                    bestUrl = resolved
                    bestRes = curRes
                    bestBw = curBw
                }
                expectVariant = false
                curRes = 0
                curBw = 0L
            }
        }
        return bestUrl
    }

    private suspend fun probeFirstSegment(segUrl: String, headers: Map<String, String>): Int =
        withContext(Dispatchers.IO) {
            val reqBuilder = Request.Builder()
                .url(segUrl)
                .header("Range", "bytes=0-511")
            for ((k, v) in headers) {
                if (v.isNotEmpty()) reqBuilder.header(k, v)
            }
            val call = streamcProbeClient.newCall(reqBuilder.build())
            val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
                if (cause != null) call.cancel()
            }
            try {
                call.execute().use { resp ->
                    when (resp.code) {
                        401, 403, 404, 410 -> resp.code
                        400, 405, 416 -> 0
                        in 200..299 -> {
                            val contentType = resp.header("Content-Type")?.lowercase(Locale.ROOT).orEmpty()
                            val stream = resp.body?.byteStream() ?: return@use 404
                            val buf = ByteArray(64)
                            var read = 0
                            while (read < buf.size) {
                                val n = stream.read(buf, read, buf.size - read)
                                if (n <= 0) break
                                read += n
                            }
                            if (read <= 0) return@use 404
                            val isTextLike = contentType.contains("text/html") ||
                                contentType.contains("application/json") ||
                                contentType.contains("text/plain") ||
                                contentType.contains("xml")
                            if (isTextLike) {
                                val head = String(buf, 0, read, Charsets.UTF_8).trimStart()
                                if (contentType.contains("text/html") || head.startsWith("<") || head.startsWith("{")) {
                                    return@use 403
                                }
                            }
                            0
                        }
                        else -> 0
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                coroutineContext.ensureActive()
                0 // Do not falsely demote slow CDNs on segment read timeout
            } finally {
                cancelHandle?.dispose()
            }
        }

    private fun withPreservedExtraHeaders(
        base: Map<String, String>,
        primary: Map<String, String>
    ): Map<String, String> {
        var merged: LinkedHashMap<String, String>? = null
        for ((k, v) in primary) {
            val cleanKey = k.trim()
            if (cleanKey.isEmpty() || v.isBlank()) continue
            if (cleanKey.equals("User-Agent", ignoreCase = true) ||
                cleanKey.equals("Referer", ignoreCase = true) ||
                cleanKey.equals("Origin", ignoreCase = true)
            ) continue
            if (merged == null) {
                merged = LinkedHashMap<String, String>(base.size + 2).apply { putAll(base) }
            }
            merged[cleanKey] = v
        }
        return merged ?: base
    }

    private suspend fun probeMediaCandidate(
        candidateUrl: String,
        primaryReferer: String,
        primaryHeaders: Map<String, String>,
        fallbackOrigin: String,
        tryOwnOriginOnAuthFail: Boolean
    ): MediaProbeOutcome {
        val initialType = detectLinkType(candidateUrl)
        if (initialType != ExtractorLinkType.M3U8) {
            return MediaProbeOutcome.Valid(
                StreamcResolution(candidateUrl, null, primaryHeaders, primaryReferer, type = initialType, verifiedAlive = true)
            )
        }
        val attempts = ArrayList<Pair<String, Map<String, String>>>(3)
        attempts.add(primaryReferer to primaryHeaders)
        val bareHeaders = withPreservedExtraHeaders(mapOf("User-Agent" to CHROME_UA), primaryHeaders)
        if (attempts.none { it.second == bareHeaders }) {
            attempts.add("" to bareHeaders)
        }
        if (tryOwnOriginOnAuthFail) {
            val ownOrigin = originOf(candidateUrl)
            val ownRef = "$ownOrigin/"
            val ownHeaders = withPreservedExtraHeaders(
                mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to ownRef,
                    "Origin" to ownOrigin
                ),
                primaryHeaders
            )
            if (attempts.none { it.second == ownHeaders }) {
                attempts.add(ownRef to ownHeaders)
            }
        }

        var lastCode = 0
        var lastRead: MediaReadResult? = null
        var sawAuthFail = false
        for ((idx, attempt) in attempts.withIndex()) {
            val (reqRef, reqHdr) = attempt
            val resp = try {
                probePlaylistForStreamc(candidateUrl, reqHdr)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                if (idx == 0) {
                    return MediaProbeOutcome.Transient(
                        StreamcResolution(candidateUrl, null, primaryHeaders, primaryReferer, type = initialType, verifiedAlive = false)
                    )
                }
                continue
            }

            lastCode = resp.code
            lastRead = resp.readResult
            if (resp.code in 200..299) {
                val read = resp.readResult
                val safeFinal = normalizeStreamUrl(resp.finalUrl, fallbackOrigin) ?: candidateUrl
                if (read != null && read.detectedType != null) {
                    val playlist = if (read.detectedType == ExtractorLinkType.M3U8) read.playlistText else null
                    if (playlist != null) {
                        val firstSeg = extractFirstMediaSegmentUrl(playlist, safeFinal)
                        if (firstSeg != null) {
                            val segCode = probeFirstSegment(firstSeg, reqHdr)
                            if (segCode == 401 || segCode == 403) {
                                sawAuthFail = true
                                lastCode = segCode
                                continue
                            }
                            if (segCode == 404 || segCode == 410) {
                                lastCode = segCode
                                if (!sawAuthFail) {
                                    return MediaProbeOutcome.Dead(candidateUrl)
                                }
                                continue
                            }
                        } else {
                            // Verify the best variant of a master playlist (1 level deep) so dead variants don't suppress backups
                            val variantUrl = extractBestVariantUrl(playlist, safeFinal)
                            if (variantUrl != null) {
                                val varResp = try {
                                    probePlaylistForStreamc(variantUrl, reqHdr)
                                } catch (e: CancellationException) {
                                    throw e
                                } catch (_: Exception) {
                                    return MediaProbeOutcome.Transient(
                                        StreamcResolution(safeFinal, playlist, reqHdr, reqRef, type = read.detectedType, verifiedAlive = false)
                                    )
                                }
                                if (varResp.code == 401 || varResp.code == 403) {
                                    sawAuthFail = true
                                    lastCode = varResp.code
                                    continue
                                }
                                if (varResp.code == 404 || varResp.code == 410) {
                                    lastCode = varResp.code
                                    if (!sawAuthFail) {
                                        return MediaProbeOutcome.Dead(candidateUrl)
                                    }
                                    continue
                                }
                                if (varResp.code !in 200..299) {
                                    return MediaProbeOutcome.Transient(
                                        StreamcResolution(safeFinal, playlist, reqHdr, reqRef, type = read.detectedType, verifiedAlive = false)
                                    )
                                }
                                val varRead = varResp.readResult
                                if (varRead == null || varRead.detectedType == null) {
                                    if (sawAuthFail) continue
                                    return MediaProbeOutcome.Dead(candidateUrl)
                                }
                                val varPl = if (varRead.detectedType == ExtractorLinkType.M3U8) varRead.playlistText else null
                                if (varPl != null) {
                                    val safeVarFinal = normalizeStreamUrl(varResp.finalUrl, fallbackOrigin) ?: variantUrl
                                    val varFirstSeg = extractFirstMediaSegmentUrl(varPl, safeVarFinal)
                                    if (varFirstSeg != null) {
                                        val segCode = probeFirstSegment(varFirstSeg, reqHdr)
                                        if (segCode == 401 || segCode == 403) {
                                            sawAuthFail = true
                                            lastCode = segCode
                                            continue
                                        }
                                        if (segCode == 404 || segCode == 410) {
                                            lastCode = segCode
                                            if (!sawAuthFail) {
                                                return MediaProbeOutcome.Dead(candidateUrl)
                                            }
                                            continue
                                        }
                                    }
                                }
                            }
                        }
                    }
                    return MediaProbeOutcome.Valid(
                        StreamcResolution(
                            url = safeFinal,
                            prefetchedPlaylist = playlist,
                            headers = reqHdr,
                            referer = reqRef,
                            type = read.detectedType,
                            verifiedAlive = true
                        )
                    )
                }
                if (sawAuthFail) {
                    continue
                }
                return MediaProbeOutcome.Dead(candidateUrl)
            }
            if (resp.code == 401 || resp.code == 403) {
                sawAuthFail = true
                continue
            }
            break
        }

        return when {
            sawAuthFail || lastCode == 401 || lastCode == 403 ->
                MediaProbeOutcome.AuthDenied(candidateUrl)
            lastCode == 404 || lastCode == 410 || lastRead?.isInvalidBody == true ->
                MediaProbeOutcome.Dead(candidateUrl)
            else ->
                MediaProbeOutcome.Transient(
                    StreamcResolution(candidateUrl, null, primaryHeaders, primaryReferer, type = initialType, verifiedAlive = false)
                )
        }
    }

    private suspend fun probePrefetchedPlaylist(
        url: String,
        referer: String,
        headers: Map<String, String>,
        playlist: String,
        fallbackOrigin: String
    ): MediaProbeOutcome {
        val firstSeg = extractFirstMediaSegmentUrl(playlist, url)
        if (firstSeg != null) {
            return when (probeFirstSegment(firstSeg, headers)) {
                401, 403 -> MediaProbeOutcome.AuthDenied(url)
                404, 410 -> MediaProbeOutcome.Dead(url)
                else -> MediaProbeOutcome.Valid(
                    StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = true)
                )
            }
        }
        val variantUrl = extractBestVariantUrl(playlist, url)
        if (variantUrl != null) {
            val varResp = try {
                probePlaylistForStreamc(variantUrl, headers)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                return MediaProbeOutcome.Transient(
                    StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = false)
                )
            }
            when (varResp.code) {
                401, 403 -> return MediaProbeOutcome.AuthDenied(url)
                404, 410 -> return MediaProbeOutcome.Dead(url)
                !in 200..299 -> return MediaProbeOutcome.Transient(
                    StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = false)
                )
            }
            val varRead = varResp.readResult
            if (varRead == null || varRead.detectedType == null) {
                return MediaProbeOutcome.Dead(url)
            }
            val varPl = if (varRead.detectedType == ExtractorLinkType.M3U8) varRead.playlistText else null
            if (varPl != null) {
                val safeVarFinal = normalizeStreamUrl(varResp.finalUrl, fallbackOrigin) ?: variantUrl
                val varFirstSeg = extractFirstMediaSegmentUrl(varPl, safeVarFinal)
                if (varFirstSeg != null) {
                    return when (probeFirstSegment(varFirstSeg, headers)) {
                        401, 403 -> MediaProbeOutcome.AuthDenied(url)
                        404, 410 -> MediaProbeOutcome.Dead(url)
                        else -> MediaProbeOutcome.Valid(
                            StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = true)
                        )
                    }
                }
            }
        }
        return MediaProbeOutcome.Valid(
            StreamcResolution(url, playlist, headers, referer, type = ExtractorLinkType.M3U8, verifiedAlive = true)
        )
    }

    private suspend fun resolveStreamcWithRetry(embed: String): StreamcResolution? {
        val embedOrigin = originOf(embed)
        val embedHeaders = mapOf(
            "User-Agent" to CHROME_UA,
            "Referer" to embed,
            "Origin" to embedOrigin
        )
        val mainOrigin = currentMainOrigin()
        val wasCached = StreamcDecryptor.isCached(embed)
        val firstResolved = try {
            StreamcDecryptor.resolvePlaylist(http, embed, mainOrigin)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            null
        } ?: return null
        val first = normalizeStreamUrl(firstResolved.url, embedOrigin) ?: return null
        val firstHdrs = firstResolved.headers.ifEmpty { embedHeaders }
        val firstReferer = firstHdrs.entries.firstOrNull { it.key.equals("Referer", ignoreCase = true) }?.value
            ?.trim()?.takeIf { it.isNotEmpty() } ?: embed
        val firstPlaylist = firstResolved.playlistText?.takeIf { isUsableHlsPlaylist(it) }
        val firstProbe = if (firstPlaylist != null) {
            probePrefetchedPlaylist(first, firstReferer, firstHdrs, firstPlaylist, embedOrigin)
        } else {
            probeMediaCandidate(first, firstReferer, firstHdrs, embedOrigin, tryOwnOriginOnAuthFail = true)
        }
        when (firstProbe) {
            is MediaProbeOutcome.Valid -> return firstProbe.resolution
            is MediaProbeOutcome.Transient -> return firstProbe.resolution
            is MediaProbeOutcome.AuthDenied, is MediaProbeOutcome.Dead -> {
                val firstState = if (firstProbe is MediaProbeOutcome.AuthDenied) 1 else 2
                // Chỉ invalidate và chạy lại nếu URL đầu lấy từ cache cũ; tránh mở lại WebView 2 lần cho link vừa lấy
                if (!wasCached) {
                    if (firstState == 2) StreamcDecryptor.invalidate(embed)
                    return StreamcResolution(first, null, firstHdrs, firstReferer, type = detectLinkType(first), verifiedAlive = false, probeState = firstState)
                }
                StreamcDecryptor.invalidate(embed)
                val refreshedResolved = try {
                    StreamcDecryptor.resolvePlaylist(http, embed, mainOrigin)
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    null
                }
                val refreshed = normalizeStreamUrl(refreshedResolved?.url, embedOrigin)
                val refreshedHdrs = refreshedResolved?.headers?.takeIf { it.isNotEmpty() } ?: embedHeaders
                if (refreshed == null || (refreshed == first && refreshedHdrs == firstHdrs)) {
                    if (firstState == 2 && refreshed == first) StreamcDecryptor.invalidate(embed)
                    return StreamcResolution(first, null, firstHdrs, firstReferer, type = detectLinkType(first), verifiedAlive = false, probeState = firstState)
                }
                val refreshedReferer = refreshedHdrs.entries.firstOrNull { it.key.equals("Referer", ignoreCase = true) }?.value
                    ?.trim()?.takeIf { it.isNotEmpty() } ?: embed
                val refreshedPlaylist = refreshedResolved?.playlistText?.takeIf { isUsableHlsPlaylist(it) }
                val secondProbe = if (refreshedPlaylist != null) {
                    probePrefetchedPlaylist(refreshed, refreshedReferer, refreshedHdrs, refreshedPlaylist, embedOrigin)
                } else {
                    probeMediaCandidate(refreshed, refreshedReferer, refreshedHdrs, embedOrigin, tryOwnOriginOnAuthFail = true)
                }
                return when (secondProbe) {
                    is MediaProbeOutcome.Valid -> secondProbe.resolution
                    is MediaProbeOutcome.Transient -> secondProbe.resolution
                    is MediaProbeOutcome.AuthDenied -> StreamcResolution(refreshed, null, refreshedHdrs, refreshedReferer, type = detectLinkType(refreshed), verifiedAlive = false, probeState = 1)
                    is MediaProbeOutcome.Dead -> {
                        StreamcDecryptor.invalidate(embed)
                        StreamcResolution(refreshed, null, refreshedHdrs, refreshedReferer, type = detectLinkType(refreshed), verifiedAlive = false, probeState = 2)
                    }
                }
            }
        }
    }

    private fun putEmbedIfAbsent(map: LinkedHashMap<String, String>, url: String, serverName: String) {
        if (!map.containsKey(url)) {
            map[url] = serverName
        }
    }

    private fun selectEmbedsForExtractor(embedOnly: Map<String, String>, limit: Int): List<String> {
        if (embedOnly.size <= 1 || limit <= 0) return embedOnly.keys.take(limit)
        val sorted = embedOnly.entries.sortedByDescending { (url, srv) ->
            resolutionSortRank(safeResolutionHint(srv, url))
        }
        val byHost = LinkedHashMap<String, ArrayDeque<String>>()
        for ((url, _) in sorted) {
            val host = url.toHttpUrlOrNull()?.host?.lowercase(Locale.ROOT) ?: url
            val queue = byHost[host] ?: ArrayDeque<String>().also { byHost[host] = it }
            queue.addLast(url)
        }
        val result = ArrayList<String>(minOf(limit, embedOnly.size))
        while (result.size < limit && byHost.isNotEmpty()) {
            val iter = byHost.entries.iterator()
            while (iter.hasNext() && result.size < limit) {
                val queue = iter.next().value
                if (queue.isNotEmpty()) {
                    result.add(queue.removeFirst())
                }
                if (queue.isEmpty()) {
                    iter.remove()
                }
            }
        }
        return result
    }

    private data class CachedPhimApiEp(
        val epKey: String,
        val slugKey: String,
        val isTrailer: Boolean,
        val streamUrl: String,
        val refOrigin: String,
        val referer: String,
        val qHint: Int
    )

    private data class CachedPhimApiServer(
        val serverName: String,
        val srvKind: String,
        val episodes: List<CachedPhimApiEp>
    )

    private data class CachedPhimApiMovie(
        val origin: String,
        val servers: List<CachedPhimApiServer>
    )

    private data class PhimApiCacheEntry(
        val timestamp: Long,
        val movie: CachedPhimApiMovie?,
        val isMiss: Boolean
    )

    private data class PhimApiLookupMeta(
        val slug: String,
        val epKey: String,
        val kind: String,
        val tmdbId: Int,
        val tmdbType: String,
        val tmdbSeason: Int,
        val title: String,
        val origName: String,
        val year: Int
    )

    private sealed class ExternalJsonResult {
        data class Ok(val json: JSONObject) : ExternalJsonResult()
        object NotFound : ExternalJsonResult()
        data class TransientError(val allowDomainRetry: Boolean = true) : ExternalJsonResult()
    }

    private fun normalizeCompareTitle(raw: String?): String {
        val cleaned = raw?.trim()?.takeIf { it.isNotEmpty() } ?: return ""
        val decomposed = Normalizer.normalize(cleaned, Normalizer.Form.NFD)
        return DIACRITICS_REGEX.replace(decomposed, "")
            .replace('đ', 'd')
            .replace('Đ', 'd')
            .lowercase(Locale.ROOT)
            .let { NON_ALNUM_SPACE_REGEX.replace(it, " ") }
            .replace(MULTI_SPACE_REGEX, " ")
            .trim()
    }

    private fun phimApiStatusIsOk(json: JSONObject): Boolean {
        val statusRaw = json.opt("status") ?: return false
        return (statusRaw is Boolean && statusRaw) ||
            statusRaw.toString().equals("true", ignoreCase = true) ||
            statusRaw.toString().equals("success", ignoreCase = true)
    }

    private fun phimApiStatusIsFalse(json: JSONObject): Boolean {
        val statusRaw = json.opt("status") ?: return false
        return (statusRaw is Boolean && !statusRaw) ||
            statusRaw.toString().equals("false", ignoreCase = true) ||
            statusRaw.toString().equals("error", ignoreCase = true)
    }

    private fun effectiveMetaSeason(meta: PhimApiLookupMeta): Int =
        meta.tmdbSeason.takeIf { it > 0 }
            ?: if (meta.tmdbType == "movie") 0 else (parseSeasonFromTitle(meta.title, meta.origName) ?: 0)

    private fun phimApiMatchScore(movieObj: JSONObject, meta: PhimApiLookupMeta): Int {
        val tmdbObj = movieObj.optJSONObject("tmdb")
        val returnedTmdbId = EpisodeProgressHelper.parsePositiveInt(tmdbObj?.opt("id")) ?: 0
        val returnedTmdbType = tmdbObj?.str("type")?.lowercase(Locale.ROOT)?.trim().orEmpty()
        val returnedSeason = EpisodeProgressHelper.parsePositiveInt(tmdbObj?.opt("season")) ?: 0
        val returnedYear = EpisodeProgressHelper.parsePositiveInt(movieObj.opt("year")) ?: 0

        if (meta.tmdbType.isNotEmpty() && returnedTmdbType.isNotEmpty() && returnedTmdbType != meta.tmdbType) {
            return 0
        }
        val expectedSeason = effectiveMetaSeason(meta)
        val returnedEffectiveSeason = returnedSeason.takeIf { it > 0 }
            ?: if (meta.tmdbType == "movie") 0 else (
                parseSeasonFromTitle(
                    movieObj.str("name"),
                    movieObj.str("origin_name"),
                    movieObj.str("original_name")
                ) ?: 0
                )
        if (meta.tmdbType != "movie") {
            if (expectedSeason > 0 && returnedEffectiveSeason > 0 && expectedSeason != returnedEffectiveSeason) {
                return 0
            }
            if (expectedSeason > 1 && returnedEffectiveSeason == 0) {
                return 0
            }
            if (expectedSeason == 0 && returnedEffectiveSeason > 1) {
                return 0
            }
        } else if (meta.tmdbSeason > 0 && returnedSeason > 0 && meta.tmdbSeason != returnedSeason) {
            return 0
        }
        if (meta.tmdbId > 0 && returnedTmdbId > 0) {
            return if (returnedTmdbId == meta.tmdbId) 2 else 0
        }

        val targetTitles = HashSet<String>(2)
        normalizeCompareTitle(meta.title).takeIf { it.isNotEmpty() }?.let { targetTitles.add(it) }
        normalizeCompareTitle(meta.origName).takeIf { it.isNotEmpty() }?.let { targetTitles.add(it) }
        if (targetTitles.isEmpty()) return 0

        val candidateTitles = HashSet<String>(3)
        normalizeCompareTitle(movieObj.str("name")).takeIf { it.isNotEmpty() }?.let { candidateTitles.add(it) }
        normalizeCompareTitle(movieObj.str("origin_name")).takeIf { it.isNotEmpty() }?.let { candidateTitles.add(it) }
        normalizeCompareTitle(movieObj.str("original_name")).takeIf { it.isNotEmpty() }?.let { candidateTitles.add(it) }
        if (targetTitles.none { it in candidateTitles }) return 0

        if (meta.year > 0 && returnedYear > 0 && kotlin.math.abs(returnedYear - meta.year) > 1) {
            return 0
        }
        return 1
    }

    private suspend fun fetchExternalJson(url: String): ExternalJsonResult = withContext(Dispatchers.IO) {
        val reqHttpUrl = url.toHttpUrlOrNull() ?: return@withContext ExternalJsonResult.NotFound
        val reqBuilder = Request.Builder().url(reqHttpUrl)
        for ((k, v) in apiHeaders) {
            if (v.isNotEmpty()) reqBuilder.header(k, v)
        }
        val call = phimApiClient.newCall(reqBuilder.build())
        val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
            if (cause != null) call.cancel()
        }
        try {
            call.execute().use { resp ->
                val code = resp.code
                if (code == 404 || code == 410 || code == 422) {
                    return@use ExternalJsonResult.NotFound
                }
                if (code == 429 || code in 500..504) {
                    return@use ExternalJsonResult.TransientError(allowDomainRetry = false)
                }
                if (code in 505..599 || code !in 200..299) {
                    return@use ExternalJsonResult.TransientError(allowDomainRetry = true)
                }
                val body = resp.body ?: return@use ExternalJsonResult.TransientError(allowDomainRetry = false)
                val text = readUtf8Bounded(body, MAX_API_BYTES)?.trim()
                    ?: return@use ExternalJsonResult.TransientError(allowDomainRetry = false)
                if (!text.startsWith("{")) return@use ExternalJsonResult.TransientError(allowDomainRetry = true)
                val json = try {
                    JSONObject(text)
                } catch (_: Exception) {
                    return@use ExternalJsonResult.TransientError(allowDomainRetry = false)
                }
                if (phimApiStatusIsFalse(json)) {
                    return@use ExternalJsonResult.NotFound
                }
                ExternalJsonResult.Ok(json)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            coroutineContext.ensureActive()
            ExternalJsonResult.TransientError(allowDomainRetry = true)
        } finally {
            cancelHandle?.dispose()
        }
    }

    private fun extractPhimApiLookupMeta(items: List<JSONObject>): PhimApiLookupMeta? {
        val source = items.firstOrNull {
            !it.str("slug").isNullOrBlank() ||
                (EpisodeProgressHelper.parsePositiveInt(it.opt("tmdbId")) ?: 0) > 0 ||
                !it.str("title").isNullOrBlank() ||
                !it.str("origName").isNullOrBlank()
        } ?: return null
        val slug = source.str("slug").orEmpty().trim()
        val epKey = source.str("epKey").orEmpty().trim().lowercase(Locale.ROOT)
        val kind = source.str("kind").orEmpty().trim().lowercase(Locale.ROOT)
        val tmdbId = EpisodeProgressHelper.parsePositiveInt(source.opt("tmdbId")) ?: 0
        val rawTmdbType = source.str("tmdbType").orEmpty().trim().lowercase(Locale.ROOT)
        val tmdbType = when (rawTmdbType) {
            "movie", "tv" -> rawTmdbType
            else -> if (epKey == "full") "movie" else "tv"
        }
        val tmdbSeason = EpisodeProgressHelper.parsePositiveInt(source.opt("tmdbSeason")) ?: 0
        val title = source.str("title").orEmpty().trim()
        val origName = source.str("origName").orEmpty().trim()
        val year = EpisodeProgressHelper.parsePositiveInt(source.opt("year")) ?: 0
        if (epKey.isEmpty()) return null
        if (tmdbId <= 0 && slug.isEmpty() && title.isEmpty() && origName.isEmpty()) return null
        return PhimApiLookupMeta(
            slug = slug,
            epKey = epKey,
            kind = kind,
            tmdbId = tmdbId,
            tmdbType = tmdbType,
            tmdbSeason = tmdbSeason,
            title = title,
            origName = origName,
            year = year
        )
    }

    private fun parsePhimApiMovie(json: JSONObject, origin: String): CachedPhimApiMovie? {
        val episodes = json.optJSONArray("episodes") ?: return null
        val servers = ArrayList<CachedPhimApiServer>(episodes.length())
        for (s in 0 until episodes.length()) {
            val server = episodes.optJSONObject(s) ?: continue
            val serverName = server.str("server_name") ?: "KKPhim ${s + 1}"
            if (serverName.contains("trailer", ignoreCase = true)) continue
            val srvKind = kindOf(serverName)
            val serverData = server.optJSONArray("server_data")
                ?: server.optJSONArray("items") ?: continue
            val parsedEps = ArrayList<CachedPhimApiEp>(serverData.length())
            for (i in 0 until serverData.length()) {
                val ep = serverData.optJSONObject(i) ?: continue
                val epName = ep.str("name").orEmpty()
                val epSlug = ep.str("slug").orEmpty()
                val isTrailer = epName.contains("trailer", ignoreCase = true) ||
                    epSlug.contains("trailer", ignoreCase = true)
                val embedRaw = normalizeStreamUrl(ep.str("link_embed") ?: ep.str("embed"), origin)
                val directFromM3u8 = normalizeStreamUrl(ep.str("link_m3u8") ?: ep.str("m3u8"), origin)
                    ?.takeIf { !isLikelyStreamcEmbed(it) }
                val streamUrl: String
                val refOrigin: String
                val referer: String
                if (directFromM3u8 != null) {
                    streamUrl = directFromM3u8
                    refOrigin = if (embedRaw != null && !isLikelyStreamcEmbed(embedRaw)) {
                        originOf(embedRaw)
                    } else {
                        origin
                    }
                    referer = "$refOrigin/"
                } else if (embedRaw != null) {
                    streamUrl = extractDirectUrlFromEmbed(embedRaw) ?: continue
                    refOrigin = originOf(embedRaw)
                    referer = embedRaw
                } else {
                    continue
                }
                parsedEps.add(
                    CachedPhimApiEp(
                        epKey = if (epName.isNotEmpty()) normalizeEpKey(epName) else "",
                        slugKey = if (epSlug.isNotEmpty()) normalizeEpKey(epSlug.replace('-', ' ')) else "",
                        isTrailer = isTrailer,
                        streamUrl = streamUrl,
                        refOrigin = refOrigin,
                        referer = referer,
                        qHint = safeResolutionHint(serverName, streamUrl)
                    )
                )
            }
            if (parsedEps.isNotEmpty()) {
                servers.add(CachedPhimApiServer(serverName, srvKind, parsedEps))
            }
        }
        return if (servers.isEmpty()) null else CachedPhimApiMovie(origin, servers)
    }

    private fun cachePhimApiEntry(key: String, movie: CachedPhimApiMovie?, isMiss: Boolean) {
        val now = System.currentTimeMillis()
        evictCacheEntries(
            cache = phimApiCache,
            maxSize = MAX_PHIMAPI_CACHE,
            dropCount = MAX_PHIMAPI_CACHE / 4,
            timestampOf = { it.timestamp },
            isExpired = { curNow, entry ->
                val ttl = if (entry.isMiss) PHIMAPI_MISS_TTL_MS else PHIMAPI_CACHE_TTL_MS
                curNow < entry.timestamp || curNow - entry.timestamp >= ttl
            }
        )
        phimApiCache[key] = PhimApiCacheEntry(timestamp = now, movie = movie, isMiss = isMiss)
    }

    private suspend fun fetchPhimApiStep(
        origin: String,
        path: String,
        allowDomainRetry: Boolean
    ): Pair<String, ExternalJsonResult> {
        val first = fetchExternalJson("$origin$path")
        if (!allowDomainRetry || first !is ExternalJsonResult.TransientError || !first.allowDomainRetry) {
            return origin to first
        }
        phimApiDomainUpdater.ensure(http, force = true) { resolved ->
            strictOriginOf(resolved)?.let { phimApiOrigin = it }
        }
        val afterOrigin = phimApiOrigin
        if (afterOrigin != origin) {
            return afterOrigin to fetchExternalJson("$afterOrigin$path")
        }
        return origin to first
    }

    private suspend fun fetchPhimApiMovie(meta: PhimApiLookupMeta): CachedPhimApiMovie? {
        val normTitle = normalizeCompareTitle(meta.title)
        val normOrig = normalizeCompareTitle(meta.origName)
        val expectedSeason = effectiveMetaSeason(meta)
        val cacheKey = "${meta.tmdbType}:${meta.tmdbId}:s$expectedSeason|${meta.slug}|$normTitle|$normOrig|${meta.year}"
        val now = System.currentTimeMillis()
        phimApiCache[cacheKey]?.let { cached ->
            val ttl = if (cached.isMiss) PHIMAPI_MISS_TTL_MS else PHIMAPI_CACHE_TTL_MS
            if (now >= cached.timestamp && now - cached.timestamp < ttl) {
                return if (cached.isMiss) null else cached.movie
            }
            phimApiCache.remove(cacheKey, cached)
        }

        val initialOrigin = phimApiOrigin

        // 1) Chạy song song TMDB exact lookup và slug lookup để giảm độ trễ worst-case xuống 1 RTT
        val (tmdbPair, slugPair) = coroutineScope {
            val tmdbJob = if (meta.tmdbId > 0) {
                async {
                    fetchPhimApiStep(
                        initialOrigin,
                        "/tmdb/${meta.tmdbType}/${meta.tmdbId}",
                        allowDomainRetry = true
                    )
                }
            } else null
            val slugJob = if (meta.slug.isNotEmpty()) {
                val encodedSlug = URLEncoder.encode(meta.slug, "UTF-8").replace("+", "%20")
                async {
                    fetchPhimApiStep(
                        initialOrigin,
                        "/phim/$encodedSlug",
                        allowDomainRetry = true
                    )
                }
            } else null
            Pair(tmdbJob?.await(), slugJob?.await())
        }

        var sawTransient = false
        for (pair in listOfNotNull(tmdbPair, slugPair)) {
            val (stepOrigin, res) = pair
            when (res) {
                is ExternalJsonResult.Ok -> {
                    val movieObj = res.json.optJSONObject("movie")
                    if (phimApiStatusIsOk(res.json) && movieObj != null &&
                        phimApiMatchScore(movieObj, meta) > 0
                    ) {
                        val parsed = parsePhimApiMovie(res.json, stepOrigin)
                        if (parsed != null) {
                            cachePhimApiEntry(cacheKey, parsed, isMiss = false)
                            return parsed
                        }
                    }
                }
                is ExternalJsonResult.TransientError -> sawTransient = true
                is ExternalJsonResult.NotFound -> {}
            }
        }
        if (sawTransient) return null

        val activeOrigin = phimApiOrigin

        // 2) Tìm kiếm song song theo tên gốc và tên tiếng Việt, chọn slug khớp cao nhất trên cả hai kết quả
        val queries = ArrayList<String>(2)
        val preferTitleFirst = expectedSeason > 1 &&
            parseSeasonFromTitle(meta.origName) == null &&
            parseSeasonFromTitle(meta.title) != null
        if (preferTitleFirst) {
            if (meta.title.isNotEmpty()) queries.add(meta.title)
            if (meta.origName.isNotEmpty() && normTitle != normOrig) queries.add(meta.origName)
        } else {
            if (meta.origName.isNotEmpty()) queries.add(meta.origName)
            if (meta.title.isNotEmpty() && normTitle != normOrig) queries.add(meta.title)
        }
        val triedSlugs = HashSet<String>(4)
        if (meta.slug.isNotEmpty()) triedSlugs.add(meta.slug.lowercase(Locale.ROOT))

        if (queries.isNotEmpty()) {
            val searchResults = coroutineScope {
                queries.map { query ->
                    val encodedQuery = URLEncoder.encode(query, "UTF-8")
                    async {
                        fetchPhimApiStep(
                            activeOrigin,
                            "/v1/api/tim-kiem?keyword=$encodedQuery&limit=5",
                            allowDomainRetry = true
                        )
                    }
                }.map { it.await() }
            }

            val bestBySlug = LinkedHashMap<String, Pair<String, Int>>() // lowerSlug -> (slug, bestScore)
            for ((_, res) in searchResults) {
                when (res) {
                    is ExternalJsonResult.Ok -> {
                        val itemsArr = res.json.optJSONObject("data")?.optJSONArray("items") ?: continue
                        for (i in 0 until itemsArr.length()) {
                            val item = itemsArr.optJSONObject(i) ?: continue
                            val candSlug = item.str("slug")?.trim().takeIf { !it.isNullOrEmpty() } ?: continue
                            val lowerSlug = candSlug.lowercase(Locale.ROOT)
                            if (lowerSlug in triedSlugs) continue
                            val score = phimApiMatchScore(item, meta)
                            if (score > 0) {
                                val prev = bestBySlug[lowerSlug]
                                if (prev == null || score > prev.second) {
                                    bestBySlug[lowerSlug] = candSlug to score
                                }
                            }
                        }
                    }
                    is ExternalJsonResult.TransientError -> sawTransient = true
                    is ExternalJsonResult.NotFound -> {}
                }
            }

            val detailOrigin = phimApiOrigin
            val rankedSlugs = bestBySlug.values.sortedByDescending { it.second }.take(2)
            for ((candSlug, _) in rankedSlugs) {
                val lowerSlug = candSlug.lowercase(Locale.ROOT)
                if (!triedSlugs.add(lowerSlug)) continue
                val encBestSlug = URLEncoder.encode(candSlug, "UTF-8").replace("+", "%20")
                when (val detailRes = fetchExternalJson("$detailOrigin/phim/$encBestSlug")) {
                    is ExternalJsonResult.Ok -> {
                        val movieObj = detailRes.json.optJSONObject("movie")
                        if (phimApiStatusIsOk(detailRes.json) && movieObj != null &&
                            phimApiMatchScore(movieObj, meta) > 0
                        ) {
                            val parsed = parsePhimApiMovie(detailRes.json, detailOrigin)
                            if (parsed != null) {
                                cachePhimApiEntry(cacheKey, parsed, isMiss = false)
                                return parsed
                            }
                        }
                    }
                    is ExternalJsonResult.TransientError -> sawTransient = true
                    is ExternalJsonResult.NotFound -> {}
                }
            }
        }

        if (sawTransient) return null
        cachePhimApiEntry(cacheKey, null, isMiss = true)
        return null
    }

    private suspend fun collectPhimApiCandidates(
        meta: PhimApiLookupMeta
    ): Pair<List<ResolvedServerLink>, List<ResolvedServerLink>> {
        val movie = fetchPhimApiMovie(meta) ?: return emptyList<ResolvedServerLink>() to emptyList()
        val preferred = ArrayList<ResolvedServerLink>()
        val fallback = ArrayList<ResolvedServerLink>()
        val seenUrls = HashSet<String>()
        val isMovieEp = meta.tmdbType == "movie" &&
            (meta.epKey == "full" || meta.epKey.startsWith("full ") || meta.epKey == "1")

        for (server in movie.servers) {
            val isPreferred = meta.kind.isEmpty() || server.srvKind.isEmpty() || server.srvKind == meta.kind
            val singleMovieFallback = isMovieEp && server.episodes.size == 1
            for (ep in server.episodes) {
                if (ep.isTrailer) continue
                val keyMatches = (ep.epKey.isNotEmpty() && ep.epKey == meta.epKey) ||
                    (ep.slugKey.isNotEmpty() && ep.slugKey == meta.epKey) ||
                    singleMovieFallback
                if (!keyMatches) continue
                if (!seenUrls.add(ep.streamUrl)) continue
                val headers = mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to ep.referer,
                    "Origin" to ep.refOrigin
                )
                val link = ResolvedServerLink(
                    label = "$name (KKPhim) • ${server.serverName}",
                    streamUrl = ep.streamUrl,
                    referer = ep.referer,
                    headers = headers,
                    type = detectLinkType(ep.streamUrl),
                    qHint = ep.qHint,
                    isPreferredLang = isPreferred
                )
                if (isPreferred) preferred.add(link) else fallback.add(link)
            }
        }
        return preferred to fallback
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

        val items = (0 until arr.length()).mapNotNull { arr.optJSONObject(it) }
        if (items.isEmpty()) return false
        val mainOrigin = currentMainOrigin()

        val rawDirectLinks = ArrayList<ResolvedServerLink>(items.size)
        val pendingStreamc = LinkedHashMap<String, String>() // streamcUrl -> serverName
        val embedOnly = LinkedHashMap<String, String>() // embedUrl -> serverName

        for ((idx, obj) in items.withIndex()) {
            val serverName = obj.str("server") ?: "$name ${idx + 1}"
            val m3u8 = normalizeStreamUrl(obj.str("m3u8") ?: obj.str("link_m3u8"), mainOrigin)
            val embed = normalizeStreamUrl(obj.str("embed") ?: obj.str("link_embed"), mainOrigin)

            if (m3u8 != null && !isLikelyStreamcEmbed(m3u8)) {
                val isStreamcMedia = m3u8.contains("streamc", ignoreCase = true)
                val streamcEmbed = embed?.takeIf { isStreamcMedia }
                val refOrigin = when {
                    streamcEmbed != null -> originOf(streamcEmbed)
                    isStreamcMedia -> originOf(m3u8)
                    embed != null -> originOf(embed)
                    else -> mainOrigin
                }
                val reqReferer = streamcEmbed ?: "$refOrigin/"
                val reqHeaders = mapOf(
                    "User-Agent" to CHROME_UA,
                    "Referer" to reqReferer,
                    "Origin" to refOrigin
                )
                val qHint = safeResolutionHint(serverName, m3u8)
                rawDirectLinks.add(
                    ResolvedServerLink(
                        label = "$name • $serverName",
                        streamUrl = m3u8,
                        referer = reqReferer,
                        headers = reqHeaders,
                        type = detectLinkType(m3u8),
                        qHint = qHint
                    )
                )
                if (embed != null && !embed.contains("secure-play/media4k", ignoreCase = true)) {
                    if (isLikelyStreamcEmbed(embed)) {
                        if (!pendingStreamc.containsKey(embed)) pendingStreamc[embed] = serverName
                    } else {
                        val directFromEmbed = extractDirectUrlFromEmbed(embed)
                        if (directFromEmbed != null) {
                            if (directFromEmbed != m3u8) {
                                val embedOrigin = originOf(embed)
                                rawDirectLinks.add(
                                    ResolvedServerLink(
                                        label = "$name • $serverName",
                                        streamUrl = directFromEmbed,
                                        referer = embed,
                                        headers = mapOf(
                                            "User-Agent" to CHROME_UA,
                                            "Referer" to embed,
                                            "Origin" to embedOrigin
                                        ),
                                        type = detectLinkType(directFromEmbed),
                                        qHint = safeResolutionHint(serverName, directFromEmbed)
                                    )
                                )
                            }
                        } else {
                            putEmbedIfAbsent(embedOnly, embed, serverName)
                        }
                    }
                }
            } else {
                if (m3u8 != null && isLikelyStreamcEmbed(m3u8)) {
                    if (!pendingStreamc.containsKey(m3u8)) pendingStreamc[m3u8] = serverName
                }
                if (embed != null && embed != m3u8) {
                    if (isLikelyStreamcEmbed(embed)) {
                        if (!pendingStreamc.containsKey(embed)) pendingStreamc[embed] = serverName
                    } else {
                        val directFromEmbed = extractDirectUrlFromEmbed(embed)
                        if (directFromEmbed != null) {
                            val embedOrigin = originOf(embed)
                            rawDirectLinks.add(
                                ResolvedServerLink(
                                    label = "$name • $serverName",
                                    streamUrl = directFromEmbed,
                                    referer = embed,
                                    headers = mapOf(
                                        "User-Agent" to CHROME_UA,
                                        "Referer" to embed,
                                        "Origin" to embedOrigin
                                    ),
                                    type = detectLinkType(directFromEmbed),
                                    qHint = safeResolutionHint(serverName, directFromEmbed)
                                )
                            )
                        } else {
                            putEmbedIfAbsent(embedOnly, embed, serverName)
                        }
                    }
                }
            }
        }

        // Deduplicate and sort direct links before bounded probing so top candidates are verified first
        val uniqueDirect = ArrayList<ResolvedServerLink>(rawDirectLinks.size)
        val seenRawDirect = HashSet<String>(rawDirectLinks.size)
        for (link in rawDirectLinks.sortedByDescending { resolutionSortRank(it.qHint) }) {
            if (seenRawDirect.add(link.streamUrl)) uniqueDirect.add(link)
        }

        val verifiedLinks = ArrayList<ResolvedServerLink>(uniqueDirect.size)
        val authDeniedDirect = ArrayList<ResolvedServerLink>()
        val deadLastResort = ArrayList<ResolvedServerLink>()
        val toProbe = uniqueDirect.take(MAX_DIRECT_PROBES)
        val unprobedTail = if (uniqueDirect.size > MAX_DIRECT_PROBES) uniqueDirect.drop(MAX_DIRECT_PROBES) else emptyList()

        if (toProbe.isNotEmpty()) {
            val probeSem = Semaphore(MAX_DIRECT_PROBE_CONCURRENCY)
            val probeResults = toProbe.amap { candidate ->
                probeSem.withPermit {
                    candidate to probeMediaCandidate(
                        candidateUrl = candidate.streamUrl,
                        primaryReferer = candidate.referer,
                        primaryHeaders = candidate.headers,
                        fallbackOrigin = originOf(candidate.streamUrl),
                        tryOwnOriginOnAuthFail = true
                    )
                }
            }
            for ((candidate, outcome) in probeResults) {
                when (outcome) {
                    is MediaProbeOutcome.Valid -> {
                        val res = outcome.resolution
                        val effQ = maxOf(candidate.qHint, parsePlaylistMaxQuality(res.prefetchedPlaylist))
                        verifiedLinks.add(
                            candidate.copy(
                                streamUrl = res.url,
                                referer = res.referer,
                                headers = res.headers,
                                type = res.type,
                                qHint = effQ,
                                prefetchedPlaylist = res.prefetchedPlaylist,
                                verifiedAlive = true
                            )
                        )
                    }
                    is MediaProbeOutcome.Transient -> {
                        val res = outcome.resolution
                        val effQ = maxOf(candidate.qHint, parsePlaylistMaxQuality(res.prefetchedPlaylist))
                        verifiedLinks.add(
                            candidate.copy(
                                streamUrl = res.url,
                                referer = res.referer,
                                headers = res.headers,
                                type = res.type,
                                qHint = effQ,
                                prefetchedPlaylist = res.prefetchedPlaylist,
                                verifiedAlive = false
                            )
                        )
                    }
                    is MediaProbeOutcome.AuthDenied -> {
                        authDeniedDirect.add(candidate)
                    }
                    is MediaProbeOutcome.Dead -> {
                        deadLastResort.add(candidate.copy(verifiedAlive = false))
                    }
                }
            }
        }
        verifiedLinks.addAll(unprobedTail)

        // Ưu tiên giải mã StreamC (aesgcm-v2) trước khi phải tìm/probe dự phòng trên phimapi.com để giảm độ trễ mở phim
        val bestVerifiedDirectQHint = verifiedLinks
            .filter { it.verifiedAlive && it.isPreferredLang }
            .maxOfOrNull { it.qHint } ?: 0
        val streamcToResolve = (when {
            bestVerifiedDirectQHint >= 2160 -> emptyList()
            bestVerifiedDirectQHint >= 1080 -> pendingStreamc.entries.filter { (url, srv) ->
                safeResolutionHint(srv, url) > bestVerifiedDirectQHint
            }
            else -> pendingStreamc.entries.toList()
        }).sortedByDescending { (url, srv) -> resolutionSortRank(safeResolutionHint(srv, url)) }

        var hedgedPhimApi: Pair<List<ResolvedServerLink>, List<ResolvedServerLink>>? = null
        val hasVerifiedDirect = verifiedLinks.any { it.verifiedAlive }
        if (streamcToResolve.isNotEmpty()) {
            val precomputedPhimApiMeta = if (!hasVerifiedDirect) extractPhimApiLookupMeta(items) else null
            val (streamcEntries, fetchedHedge) = coroutineScope {
                val streamcSem = Semaphore(MAX_STREAMC_CONCURRENCY)
                val streamcJob = async {
                    streamcToResolve.amap { (streamcUrl, srvName) ->
                        streamcSem.withPermit {
                            val streamcRes = resolveStreamcWithRetry(streamcUrl) ?: return@withPermit null
                            val effQ = maxOf(
                                safeResolutionHint(srvName, streamcRes.url),
                                parsePlaylistMaxQuality(streamcRes.prefetchedPlaylist)
                            )
                            streamcRes.probeState to ResolvedServerLink(
                                label = "$name • $srvName",
                                streamUrl = streamcRes.url,
                                referer = streamcRes.referer,
                                headers = streamcRes.headers,
                                type = streamcRes.type,
                                qHint = effQ,
                                prefetchedPlaylist = streamcRes.prefetchedPlaylist,
                                verifiedAlive = streamcRes.verifiedAlive
                            )
                        }
                    }.filterNotNull()
                }
                val earlyEntries = if (precomputedPhimApiMeta != null) {
                    withTimeoutOrNull(1_200L) { streamcJob.await() }
                } else {
                    streamcJob.await()
                }
                val hedgeResult: Pair<List<ResolvedServerLink>, List<ResolvedServerLink>>? = if (earlyEntries != null) {
                    null
                } else {
                    val hedgeMeta = precomputedPhimApiMeta
                    val phimApiJob = if (hedgeMeta != null) {
                        async { collectPhimApiCandidates(hedgeMeta) }
                    } else null
                    val entries = streamcJob.await()
                    val streamcHasAlive = entries.any { it.first == 0 && it.second.verifiedAlive }
                    val res = if (streamcHasAlive) {
                        phimApiJob?.cancel()
                        null
                    } else {
                        phimApiJob?.await()
                    }
                    return@coroutineScope entries to res
                }
                earlyEntries to hedgeResult
            }
            hedgedPhimApi = fetchedHedge
            for ((state, link) in streamcEntries) {
                when (state) {
                    1 -> authDeniedDirect.add(link)
                    2 -> deadLastResort.add(link)
                    else -> verifiedLinks.add(link)
                }
            }
        }

        var hasVerifiedPreferredPhimApi = false
        val phimApiTransient = ArrayList<ResolvedServerLink>()
        val phimApiMeta = if (verifiedLinks.none { it.verifiedAlive } && (pendingStreamc.isNotEmpty() || embedOnly.isEmpty())) {
            extractPhimApiLookupMeta(items)
        } else {
            null
        }
        if (phimApiMeta != null) {
            val (preferredPhimApi, fallbackPhimApi) = hedgedPhimApi ?: collectPhimApiCandidates(phimApiMeta)
            for ((groupIdx, group) in listOf(preferredPhimApi, fallbackPhimApi).withIndex()) {
                if (group.isEmpty()) continue
                val isPreferredGroup = (groupIdx == 0)
                val batch = group
                    .sortedByDescending { resolutionSortRank(it.qHint) }
                    .take(MAX_DIRECT_PROBES)
                val probeSem = Semaphore(MAX_DIRECT_PROBE_CONCURRENCY)
                val batchResults = batch.amap { candidate ->
                    probeSem.withPermit {
                        candidate to probeMediaCandidate(
                            candidateUrl = candidate.streamUrl,
                            primaryReferer = candidate.referer,
                            primaryHeaders = candidate.headers,
                            fallbackOrigin = originOf(candidate.streamUrl),
                            tryOwnOriginOnAuthFail = true
                        )
                    }
                }
                for ((candidate, outcome) in batchResults) {
                    when (outcome) {
                        is MediaProbeOutcome.Valid -> {
                            val res = outcome.resolution
                            val effQ = maxOf(candidate.qHint, parsePlaylistMaxQuality(res.prefetchedPlaylist))
                            verifiedLinks.add(
                                candidate.copy(
                                    streamUrl = res.url,
                                    referer = res.referer,
                                    headers = res.headers,
                                    type = res.type,
                                    qHint = effQ,
                                    prefetchedPlaylist = res.prefetchedPlaylist,
                                    verifiedAlive = true
                                )
                            )
                            if (isPreferredGroup) hasVerifiedPreferredPhimApi = true
                        }
                        is MediaProbeOutcome.Transient -> {
                            val res = outcome.resolution
                            val effQ = maxOf(candidate.qHint, parsePlaylistMaxQuality(res.prefetchedPlaylist))
                            phimApiTransient.add(
                                candidate.copy(
                                    streamUrl = res.url,
                                    referer = res.referer,
                                    headers = res.headers,
                                    type = res.type,
                                    qHint = effQ,
                                    prefetchedPlaylist = res.prefetchedPlaylist,
                                    verifiedAlive = false
                                )
                            )
                        }
                        is MediaProbeOutcome.AuthDenied -> {
                            authDeniedDirect.add(candidate)
                        }
                        is MediaProbeOutcome.Dead -> {
                            deadLastResort.add(candidate.copy(verifiedAlive = false))
                        }
                    }
                }
                if (hasVerifiedPreferredPhimApi) break
            }
        }
        if (phimApiTransient.isNotEmpty()) {
            verifiedLinks.addAll(phimApiTransient)
        }

        val sortedLinks = verifiedLinks.sortedWith(
            compareByDescending<ResolvedServerLink> { if (it.verifiedAlive) 1 else 0 }
                .thenByDescending { if (it.isPreferredLang) 1 else 0 }
                .thenByDescending { resolutionSortRank(it.qHint) }
                .thenByDescending { if (it.prefetchedPlaylist != null) 1 else 0 }
        )
        val seenUrls = HashSet<String>(sortedLinks.size)
        val dedupedLinks = ArrayList<ResolvedServerLink>(sortedLinks.size)
        for (link in sortedLinks) {
            if (seenUrls.add(link.streamUrl)) {
                dedupedLinks.add(link)
            }
        }

        val distinctEmbeds = selectEmbedsForExtractor(
            embedOnly.filterKeys { !isLikelyStreamcEmbed(it) },
            MAX_EXTRACTOR_CALLS
        )

        // Only pair a distinct M3U8 mirror when resolution and exact long path+query match
        val topLink = dedupedLinks.firstOrNull()
        val topMirrorKey = topLink
            ?.takeIf { it.type == ExtractorLinkType.M3U8 }
            ?.let { mirrorPairKey(it.streamUrl, it.qHint) }
        val topFallback = if (topLink != null && topMirrorKey != null) {
            dedupedLinks.drop(1).firstOrNull { candidate ->
                candidate.type == ExtractorLinkType.M3U8 &&
                    candidate.streamUrl != topLink.streamUrl &&
                    candidate.isPreferredLang == topLink.isPreferredLang &&
                    (!topLink.verifiedAlive || candidate.verifiedAlive) &&
                    mirrorPairKey(candidate.streamUrl, candidate.qHint) == topMirrorKey
            }
        } else {
            null
        }

        val callbackLock = Any()
        val emittedAny = AtomicBoolean(false)
        val safeCallback: (ExtractorLink) -> Unit = { link ->
            emittedAny.set(true)
            synchronized(callbackLock) { callback(link) }
        }
        val safeSubtitleCallback: (SubtitleFile) -> Unit = { sub ->
            synchronized(callbackLock) { subtitleCallback(sub) }
        }

        var found = false
        var prewarmed = false
        var hasVerifiedHighRes = false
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
            if (resolved.verifiedAlive && resolved.isPreferredLang && resolved.qHint >= 1080) hasVerifiedHighRes = true
        }

        if (!hasVerifiedHighRes && distinctEmbeds.isNotEmpty()) {
            val embedsToRun = if (found) distinctEmbeds.take(MAX_EXTRACTOR_CONCURRENCY) else distinctEmbeds
            val extTimeout = if (found) 3_500L else 8_000L
            val extSem = Semaphore(MAX_EXTRACTOR_CONCURRENCY)
            val extResults = embedsToRun.amap { embedUrl ->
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

        // Last resort 1: if zero working/transient/extractor links succeeded, emit 401/403 links
        if (!found && !emittedAny.get() && authDeniedDirect.isNotEmpty()) {
            for (resolved in authDeniedDirect.sortedByDescending { resolutionSortRank(it.qHint) }.distinctBy { it.streamUrl }) {
                val isM3u8 = resolved.type == ExtractorLinkType.M3U8
                val playUrl = if (isCasting || !isM3u8) {
                    resolved.streamUrl
                } else {
                    HlsStreamProxy.wrapM3u8(
                        upstreamUrl = resolved.streamUrl,
                        headers = resolved.headers,
                        baseClient = optimizedClient,
                        prewarm = false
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
            }
        }

        // Last resort 2: emit probed-dead candidates if still empty (e.g. geo/TLS-blocked OkHttp probe while player may succeed)
        if (!found && !emittedAny.get() && deadLastResort.isNotEmpty()) {
            for (resolved in deadLastResort.sortedByDescending { resolutionSortRank(it.qHint) }.distinctBy { it.streamUrl }) {
                val isM3u8 = resolved.type == ExtractorLinkType.M3U8
                val playUrl = if (isCasting || !isM3u8) {
                    resolved.streamUrl
                } else {
                    HlsStreamProxy.wrapM3u8(
                        upstreamUrl = resolved.streamUrl,
                        headers = resolved.headers,
                        baseClient = optimizedClient,
                        prewarm = false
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
            }
        }
        return found || emittedAny.get()
    }
}
