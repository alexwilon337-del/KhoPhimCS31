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
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.net.ConnectException
import java.security.MessageDigest
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec
import kotlin.math.abs

const val CHROME_UA =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

private const val RES_END = """(?:[pi]?(?:24|25|30|48|50|60|120)?(?:fps)?(?:$|[^a-z0-9])|[pi](?:8|10|12)bit(?:$|[^a-z0-9]))"""
private val resolution8kRegex = Regex("""(?:^|[^a-z0-9])(?:8k|4320$RES_END|\d{4}x4320(?:$|[^a-z0-9]))""", RegexOption.IGNORE_CASE)
private val resolution4kRegex = Regex("""(?:^|[^a-z0-9])(?:4k(?:(?:24|25|30|50|60|120)(?:fps)?|(?:8|10|12)bit)?(?:$|[^a-z0-9])|uhd(?:4k)?(?:$|[^a-z0-9])|2160$RES_END|\d{4}x2160(?:$|[^a-z0-9])|3840x1[5-9]\d\d(?:$|[^a-z0-9])|4096x(?:1[6-9]\d\d|2\d\d\d)(?:$|[^a-z0-9]))""", RegexOption.IGNORE_CASE)
private val resolution2kRegex = Regex("""(?:^|[^a-z0-9])(?:2k(?:(?:24|25|30|50|60|120)(?:fps)?|(?:8|10|12)bit)?(?:$|[^a-z0-9])|w?qhd(?:$|[^a-z0-9])|1440$RES_END|2560x(?:10[5-9]\d|1[1-4]\d\d)(?:$|[^a-z0-9])|\d{4}x1440(?:$|[^a-z0-9]))""", RegexOption.IGNORE_CASE)
private val resolution1080Regex = Regex("""(?:^|[^a-z0-9])(?:(?:fhd|full\s*hd)(?:1080)?(?:$|[^a-z0-9])|1080$RES_END|1920x(?:8\d\d|9\d\d|10\d\d)(?:$|[^a-z0-9])|\d{4}x1080(?:$|[^a-z0-9]))""", RegexOption.IGNORE_CASE)
private val resolution720Regex = Regex("""(?:^|[^a-z0-9])(?:hd720(?:$|[^a-z0-9])|720$RES_END|1280x(?:5\d\d|6\d\d|7[0-2]\d)(?:$|[^a-z0-9])|\d{3,4}x720(?:$|[^a-z0-9]))""", RegexOption.IGNORE_CASE)
private val resolution480Regex = Regex("""(?:^|[^a-z0-9])(?:480$RES_END|\d{3,4}x480(?:$|[^a-z0-9]))""", RegexOption.IGNORE_CASE)
private val resolutionSdLabelRegex = Regex("""(?:^|[^a-z0-9])sd(?:$|[^a-z0-9])""", RegexOption.IGNORE_CASE)
private val resolution360Regex = Regex("""(?:^|[^a-z0-9])(?:360$RES_END|\d{3,4}x360(?:$|[^a-z0-9]))""", RegexOption.IGNORE_CASE)

private val urlStripHostQueryRegex = Regex("""^(?:https?:)?//[^/?#]+""", RegexOption.IGNORE_CASE)
private val base64TokenSegmentRegex = Regex("""[A-Za-z0-9_-]{24,}""")
private val episodeNumberHintRegex = Regex(
    """(?:^|[^\p{L}\p{N}])(?:tập|tap|ep|episode)[\s.:#-]*\d+(?!\s*(?:p|i|k|fps|bit)(?:$|[^a-z0-9]))(?=$|[^\p{L}\p{N}])""",
    RegexOption.IGNORE_CASE
)

internal data class BoundedHttpResponse(
    val code: Int,
    val finalUrl: String,
    val text: String?
)

internal suspend fun executeBoundedHttp(
    http: Requests,
    url: String,
    headers: Map<String, String> = emptyMap(),
    method: String = "GET",
    requestBody: RequestBody? = null,
    maxBytes: Int = 2 * 1024 * 1024,
    connectTimeoutMs: Long = 3_000L,
    readTimeoutMs: Long = 4_000L,
    callTimeoutMs: Long = 5_000L,
    readBodyOnError: Boolean = false
): BoundedHttpResponse = withContext(Dispatchers.IO) {
    val client = http.baseClient.newBuilder()
        .connectTimeout(connectTimeoutMs, TimeUnit.MILLISECONDS)
        .readTimeout(readTimeoutMs, TimeUnit.MILLISECONDS)
        .callTimeout(callTimeoutMs, TimeUnit.MILLISECONDS)
        .build()
    val reqBuilder = Request.Builder().url(url)
    for ((k, v) in headers) {
        if (v.isNotEmpty() && !k.contains('\r') && !k.contains('\n') && !v.contains('\r') && !v.contains('\n')) {
            reqBuilder.header(k, v)
        }
    }
    if (method.equals("POST", ignoreCase = true) && requestBody != null) {
        reqBuilder.post(requestBody)
    } else if (method.equals("GET", ignoreCase = true)) {
        reqBuilder.get()
    } else {
        reqBuilder.method(method, requestBody)
    }
    val call = client.newCall(reqBuilder.build())
    val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
        if (cause != null) call.cancel()
    }
    try {
        call.execute().use { resp ->
            val finalUrl = resp.request.url.toString()
            val code = resp.code
            val shouldRead = readBodyOnError || code in 200..299
            val body = if (shouldRead) resp.body else null
            val text = if (body == null || body.contentLength() > maxBytes.toLong()) {
                null
            } else {
                val input = body.byteStream()
                val buf = ByteArray(8 * 1024)
                val out = ByteArrayOutputStream()
                var total = 0
                var overflow = false
                while (true) {
                    val n = input.read(buf)
                    if (n < 0) break
                    total += n
                    if (total > maxBytes) {
                        overflow = true
                        break
                    }
                    out.write(buf, 0, n)
                }
                if (overflow) null else out.toString("UTF-8")
            }
            BoundedHttpResponse(code = code, finalUrl = finalUrl, text = text)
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

internal fun <K, V> evictCacheEntries(
    cache: ConcurrentHashMap<K, V>,
    maxSize: Int,
    dropCount: Int,
    timestampOf: (V) -> Long,
    isExpired: (Long, V) -> Boolean
) {
    if (cache.size < maxSize) return
    val now = System.currentTimeMillis()
    for ((k, v) in cache.entries.toList()) {
        if (isExpired(now, v)) cache.remove(k, v)
    }
    if (cache.size >= maxSize) {
        cache.entries
            .sortedBy { timestampOf(it.value) }
            .take(dropCount)
            .forEach { cache.remove(it.key, it.value) }
    }
}

internal class KeyedMutex<K : Any> {
    private class Entry {
        val mutex = Mutex()
        var waiters = 0
    }

    private val lock = Any()
    private val entries = HashMap<K, Entry>()

    suspend fun <T> withLock(key: K, block: suspend () -> T): T {
        val entry = synchronized(lock) {
            entries.getOrPut(key) { Entry() }.also { it.waiters++ }
        }
        return try {
            entry.mutex.withLock {
                block()
            }
        } finally {
            synchronized(lock) {
                entry.waiters--
                if (entry.waiters <= 0 && entries[key] === entry) {
                    entries.remove(key)
                }
            }
        }
    }
}

private fun urlPathSegmentsForHint(url: String?): List<String> {
    if (url.isNullOrBlank()) return emptyList()
    val noQuery = url.trim().substringBefore('?').substringBefore('#')
    val path = urlStripHostQueryRegex.replace(noQuery, "")
    // Bỏ qua các token dài giống base64/hash để tránh khớp nhầm `_4k_` hoặc `-sd-` ngẫu nhiên
    return path.split('/').filter { seg ->
        seg.isNotEmpty() && !base64TokenSegmentRegex.matches(seg.substringBefore('.'))
    }
}

private fun matchResolutionText(text: String, allowBareSd: Boolean): Int {
    if (text.isBlank()) return 0
    return when {
        resolution8kRegex.containsMatchIn(text) -> 4320
        resolution4kRegex.containsMatchIn(text) -> 2160
        resolution2kRegex.containsMatchIn(text) -> 1440
        resolution1080Regex.containsMatchIn(text) -> 1080
        resolution720Regex.containsMatchIn(text) -> 720
        resolution480Regex.containsMatchIn(text) -> 480
        allowBareSd && resolutionSdLabelRegex.containsMatchIn(text) -> 480
        resolution360Regex.containsMatchIn(text) -> 360
        else -> 0
    }
}

/** Nhận diện nguồn 4K/2160p/UHD/8K theo biên từ (tránh khớp host/query/hash ngẫu nhiên). */
fun is4kHint(label: String?, url: String? = null): Boolean =
    resolutionFromHint(label, url) >= 2160

/** Suy đoán độ phân giải (4320/2160/1440/1080/720/480/360 hoặc 0 nếu chưa rõ); ưu tiên label trước path URL. */
fun resolutionFromHint(label: String?, url: String? = null): Int {
    val cleanLabel = episodeNumberHintRegex.replace(label.orEmpty(), " ")
    val fromLabel = matchResolutionText(cleanLabel, allowBareSd = true)
    if (fromLabel > 0) return fromLabel
    val segments = urlPathSegmentsForHint(url)
    // Quét từ phải sang trái để tên file/thư mục gần nhất ưu tiên hơn thư mục cha (vd: /4k/hls/1080p/index.m3u8 -> 1080)
    for (i in segments.lastIndex downTo 0) {
        val cleanSeg = episodeNumberHintRegex.replace(segments[i], " ")
        val fromSeg = matchResolutionText(cleanSeg, allowBareSd = false)
        if (fromSeg > 0) return fromSeg
    }
    return 0
}

/** Đọc chuỗi JSON an toàn, lọc bỏ rỗng, `"null"` và object/array lồng nhau khi API đổi schema. */
fun JSONObject.str(key: String): String? {
    if (isNull(key)) return null
    val raw = opt(key) ?: return null
    if (raw === JSONObject.NULL || raw is JSONObject || raw is JSONArray) return null
    val v = raw.toString().trim()
    return v.takeIf { it.isNotEmpty() && !it.equals("null", ignoreCase = true) }
}

private fun normalizeOrigin(url: String?): String? {
    if (url.isNullOrBlank()) return null
    val trimmed = url.trim()
    val normalized = if (trimmed.startsWith("//")) "https:$trimmed" else trimmed
    val parsed = normalized.toHttpUrlOrNull() ?: return null
    val scheme = parsed.scheme.lowercase(Locale.ROOT)
    if (scheme != "http" && scheme != "https") return null
    val host = parsed.host.lowercase(Locale.ROOT)
    if (host.isEmpty()) return null
    val formattedHost = if (host.contains(':') && !host.startsWith("[")) "[$host]" else host
    val defaultPort = if (scheme == "https") 443 else 80
    val portSuffix = if (parsed.port != defaultPort) ":${parsed.port}" else ""
    return "$scheme://$formattedHost$portSuffix"
}

/** Tự động cập nhật domain mới nhất từ `bit.ly` (nếu có) hoặc `domains.json` với khóa 60 giây. */
class DomainUpdater(
    private val configKey: String,
    private val shortLinkUrl: String? = null
) {
    private val domainConfigUrl =
        "https://raw.githubusercontent.com/alexwilon337-del/KhoPhimCS31/master/domains.json"
    private val successCooldownMs = 60 * 1000L
    private val failureCooldownMs = 10 * 1000L
    private val shortenerHosts = listOf("bit.ly", "bitly.com", "j.mp", "tinyurl.com", "t.co", "cutt.ly")
    private val updateMutex = Mutex()

    @Volatile
    private var lastCheck = 0L

    @Volatile
    private var lastCooldownMs = successCooldownMs

    @Volatile
    private var lastResolvedOrigin: String? = null

    private fun extractOrigin(url: String?): String? = normalizeOrigin(url)

    private fun isValidResolvedOrigin(origin: String?): Boolean {
        val parsed = origin?.toHttpUrlOrNull() ?: return false
        val scheme = parsed.scheme.lowercase(Locale.ROOT)
        if (scheme != "http" && scheme != "https") return false
        val host = parsed.host.lowercase(Locale.ROOT)
        if (host.isEmpty() || !host.contains('.')) return false
        if (host == "0.0.0.0" || host.startsWith("127.")) return false
        return shortenerHosts.none { host == it || host.endsWith(".$it") }
    }

    suspend fun ensure(
        http: Requests,
        force: Boolean = false,
        noRedirectClient: OkHttpClient? = null,
        onResolved: (String) -> Unit
    ) {
        if (!force) return
        val resolved = updateMutex.withLock {
            val now = System.currentTimeMillis()
            if (lastCheck > 0L && now >= lastCheck && now - lastCheck < lastCooldownMs) {
                return@withLock if (lastCooldownMs == successCooldownMs) lastResolvedOrigin else null
            }

            var candidate: String? = null
            if (!shortLinkUrl.isNullOrBlank() && noRedirectClient != null) {
                val fromShortLink = withContext(Dispatchers.IO) {
                    try {
                        val safeClient = if (
                            noRedirectClient.followRedirects ||
                            noRedirectClient.followSslRedirects ||
                            noRedirectClient.callTimeoutMillis == 0 ||
                            noRedirectClient.callTimeoutMillis > 3_000 ||
                            noRedirectClient.connectTimeoutMillis > 2_000 ||
                            noRedirectClient.readTimeoutMillis > 2_000
                        ) {
                            val connectMs = noRedirectClient.connectTimeoutMillis.takeIf { it > 0 }?.coerceAtMost(2_000) ?: 2_000
                            val readMs = noRedirectClient.readTimeoutMillis.takeIf { it > 0 }?.coerceAtMost(2_000) ?: 2_000
                            val callMs = noRedirectClient.callTimeoutMillis.takeIf { it > 0 }?.coerceAtMost(3_000) ?: 3_000
                            noRedirectClient.newBuilder()
                                .followRedirects(false)
                                .followSslRedirects(false)
                                .connectTimeout(connectMs.toLong(), TimeUnit.MILLISECONDS)
                                .readTimeout(readMs.toLong(), TimeUnit.MILLISECONDS)
                                .callTimeout(callMs.toLong(), TimeUnit.MILLISECONDS)
                                .build()
                        } else {
                            noRedirectClient
                        }
                        val req = Request.Builder()
                            .url(shortLinkUrl)
                            .header("User-Agent", CHROME_UA)
                            .build()
                        val call = safeClient.newCall(req)
                        val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
                            if (cause != null) call.cancel()
                        }
                        try {
                            call.execute().use { resp ->
                                if (resp.code in 300..399) {
                                    val loc = resp.header("Location")?.trim()
                                    val resolvedLoc = if (!loc.isNullOrEmpty()) {
                                        resp.request.url.resolve(loc)?.toString() ?: loc
                                    } else {
                                        null
                                    }
                                    extractOrigin(resolvedLoc)
                                } else if (resp.isSuccessful) {
                                    extractOrigin(resp.request.url.toString())
                                } else {
                                    null
                                }
                            }
                        } finally {
                            cancelHandle?.dispose()
                        }
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Exception) {
                        coroutineContext.ensureActive()
                        null
                    }
                }
                if (isValidResolvedOrigin(fromShortLink)) {
                    candidate = fromShortLink
                }
            }

            if (candidate == null) {
                candidate = try {
                    val resp = executeBoundedHttp(
                        http = http,
                        url = "$domainConfigUrl?t=$now",
                        headers = mapOf("Accept" to "application/json"),
                        maxBytes = 256 * 1024,
                        connectTimeoutMs = 2_000L,
                        readTimeoutMs = 3_000L,
                        callTimeoutMs = 3_000L
                    )
                    if (resp.code in 200..299) {
                        val text = resp.text
                            ?.removePrefix("\uFEFF")
                            ?.trimStart()
                            .orEmpty()
                        if (text.startsWith("{")) {
                            extractOrigin(JSONObject(text).str(configKey))
                        } else {
                            null
                        }
                    } else {
                        null
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    null
                }
            }

            val finishedAt = System.currentTimeMillis()
            lastCheck = finishedAt
            if (isValidResolvedOrigin(candidate)) {
                lastCooldownMs = successCooldownMs
                lastResolvedOrigin = candidate
                candidate
            } else {
                lastCooldownMs = failureCooldownMs
                null
            }
        }
        if (!resolved.isNullOrBlank()) {
            onResolved(resolved)
        }
    }
}

/** Giải mã playlist AES-256-GCM của host `streamc`, kèm cache 45 phút và fallback WebView. */
object StreamcDecryptor {
    private const val CACHE_TTL_MS = 45 * 60 * 1000L
    private const val PREFETCHED_PLAYLIST_TTL_MS = 15 * 60 * 1000L
    private const val TOKEN_EXP_SAFETY_MARGIN_MS = 60 * 1000L
    private const val MAX_SANE_TOKEN_AHEAD_MS = 24 * 60 * 60 * 1000L
    private const val NEGATIVE_CACHE_TTL_MS = 20 * 1000L
    private const val NATIVE_UNSUPPORTED_TTL_MS = 15 * 60 * 1000L
    private const val WEBVIEW_FAIL_COOLDOWN_MS = 12 * 1000L
    private const val MAX_CACHE = 120
    private const val MAX_NEGATIVE_CACHE = 64
    private const val MAX_HOST_CACHE = 64
    private const val WEBVIEW_COLD_TIMEOUT_MS = 9_000L
    private const val WEBVIEW_WARM_TIMEOUT_MS = 6_000L
    private const val WEBVIEW_CLEANUP_HEADROOM_MS = 2_000L
    private const val WEBVIEW_S02D_CACHE_TTL_MS = 120 * 1000L

    data class ResolvedPlaylist(
        val url: String,
        val playlistText: String? = null,
        val headers: Map<String, String> = emptyMap()
    )

    private data class ResolveInternal(
        val resolved: ResolvedPlaylist,
        val metaTtlMs: Long? = null,
        val metaComputedAtMs: Long = 0L
    )

    private val streamDeriveMacKey =
        SecretKeySpec("stream-derive-v1".toByteArray(Charsets.UTF_8), "HmacSHA256")

    private data class CacheEntry(
        val timestamp: Long,
        val url: String,
        val ttlMs: Long,
        val playlistText: String? = null,
        val headers: Map<String, String> = emptyMap()
    )

    private val encIvRegex = Regex("""^#ENC-AESGCM(?:;[^;\s]*)*;iv=([a-fA-F0-9]{24})(?:;.*)?$""", RegexOption.IGNORE_CASE)
    private val masterResRegex = Regex("""RESOLUTION=(\d+)x(\d+)""", RegexOption.IGNORE_CASE)
    private val masterBwRegex = Regex("""(?:^|[,:\s])BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)

    private val neverMatchRegex = Regex(".^")
    private val webViewInterceptRegex =
        Regex("""(?i:^https?://)[^#]*(?:(?i:\.m3u8(?:$|[?&#/]|%(?:3f|26)))|/eyJ[A-Za-z0-9._-]{10,})""")
    private val m3u8PathRegex = Regex("""\.m3u8(?:$|/)""", RegexOption.IGNORE_CASE)
    private val m3u8AnyBoundaryRegex = Regex("""\.m3u8(?:$|[?&#/]|%(?:3f|26))""", RegexOption.IGNORE_CASE)
    private val jwtPathRegex = Regex("""/eyJ[A-Za-z0-9._-]{10,}""")
    private val streamQueryParamRegex = Regex(
        """(?:^|[?&])(?:url|src|file|playlist|stream|link)=([^&#]+)""",
        RegexOption.IGNORE_CASE
    )
    private val staticAssetExtRegex = Regex(
        """\.(?:m?js|css|png|jpe?g|webp|gif|svg|ico|woff2?|ttf|eot)$""",
        RegexOption.IGNORE_CASE
    )
    private val nonMediaPathExtRegex = Regex(
        """\.(?:m?js|css|html?|php|json|xml|txt|vtt|srt|ass|wasm|key|bin|map|ts|m4s|mp3|aac|png|jpe?g|webp|gif|svg|ico|woff2?|ttf|eot)$""",
        RegexOption.IGNORE_CASE
    )
    private val wrapperPageExtRegex = Regex(
        """\.(?:html?|json|xml|txt)$""",
        RegexOption.IGNORE_CASE
    )
    private val jwtSegmentRegex = Regex("""(?:^|/)(eyJ[A-Za-z0-9._-]+)""")
    private val chunkedTokenPathRegex = Regex("""/(eyJ[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)+)""")
    private val queryJwtRegex = Regex("""[?&][^=&#]+=(eyJ[A-Za-z0-9._-]+)""")
    private val queryExpRegex = Regex("""[?&](?:exp|expires)=(\d{10,13})(?=$|&)""", RegexOption.IGNORE_CASE)
    private val embedCache = ConcurrentHashMap<String, CacheEntry>()
    private val negativeCache = ConcurrentHashMap<String, Long>()
    private val nativeUnsupportedHosts = ConcurrentHashMap<String, Long>()
    private val webViewTimeoutHosts = ConcurrentHashMap<String, Long>()
    private val inFlightKeys = KeyedMutex<String>()
    private val webViewMutex = Mutex()

    private fun resolveStreamUrl(raw: String, baseUrl: String, originHost: String): String {
        val trimmed = raw.trim()
        val scheme = if (originHost.startsWith("http://", ignoreCase = true)) "http" else "https"
        return when {
            trimmed.startsWith("http://", ignoreCase = true) ||
                trimmed.startsWith("https://", ignoreCase = true) -> trimmed
            trimmed.startsWith("//") -> "$scheme:$trimmed"
            trimmed.startsWith("/") -> "$originHost$trimmed"
            else -> baseUrl.toHttpUrlOrNull()?.resolve(trimmed)?.toString() ?: "$originHost/$trimmed"
        }
    }

    private fun isMatchedStreamUrl(rawUrl: String, cleanEmbed: String): Boolean {
        if (!rawUrl.startsWith("http://", ignoreCase = true) &&
            !rawUrl.startsWith("https://", ignoreCase = true)
        ) return false
        if (rawUrl.equals(cleanEmbed, ignoreCase = true)) return false
        val withoutFrag = rawUrl.substringBefore('#')
        val path = withoutFrag.substringBefore('?')
        if (staticAssetExtRegex.containsMatchIn(path)) return false
        if (m3u8PathRegex.containsMatchIn(path)) return true
        if (jwtPathRegex.containsMatchIn(path) && !nonMediaPathExtRegex.containsMatchIn(path)) return true
        val lowerPath = path.lowercase(Locale.ROOT)
        if (wrapperPageExtRegex.containsMatchIn(lowerPath) ||
            lowerPath.endsWith("/embed.php") ||
            lowerPath.endsWith("/embed") ||
            lowerPath.endsWith("/player.php") ||
            lowerPath.endsWith("/player")
        ) return false
        val qIdx = withoutFrag.indexOf('?')
        if (qIdx in 0 until withoutFrag.lastIndex) {
            val query = withoutFrag.substring(qIdx)
            for (m in streamQueryParamRegex.findAll(query)) {
                if (m3u8AnyBoundaryRegex.containsMatchIn(m.groupValues[1])) return true
            }
        }
        return false
    }

    private fun decodeBase64Pure(input: String): ByteArray {
        val len = input.length
        if (len == 0) return ByteArray(0)
        val out = ByteArray((len * 3) / 4 + 1)
        var outLen = 0
        var acc = 0
        var bits = 0
        var sawPadding = false
        for (i in 0 until len) {
            val c = input[i]
            if (c.isWhitespace()) continue
            if (c == '=') {
                sawPadding = true
                continue
            }
            if (sawPadding) {
                throw IllegalArgumentException("Invalid base64 padding")
            }
            val v = when (c) {
                in 'A'..'Z' -> c - 'A'
                in 'a'..'z' -> c - 'a' + 26
                in '0'..'9' -> c - '0' + 52
                '+', '-' -> 62
                '/', '_' -> 63
                else -> throw IllegalArgumentException("Invalid base64 char")
            }
            acc = (acc shl 6) or v
            bits += 6
            if (bits >= 8) {
                bits -= 8
                out[outLen++] = ((acc shr bits) and 0xFF).toByte()
            }
        }
        if (bits == 6) {
            throw IllegalArgumentException("Invalid base64 length")
        }
        return if (outLen == out.size) out else out.copyOf(outLen)
    }

    fun decodeBase64Bytes(b64: String): ByteArray {
        val clean = b64.trim()
        val preferUrlSafe = clean.contains('-') || clean.contains('_')
        return if (preferUrlSafe) {
            try {
                Base64.decode(clean.filterNot { it.isWhitespace() }, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
            } catch (_: Throwable) {
                try {
                    Base64.decode(clean, Base64.DEFAULT)
                } catch (_: Throwable) {
                    decodeBase64Pure(clean)
                }
            }
        } else {
            try {
                Base64.decode(clean, Base64.DEFAULT)
            } catch (_: Throwable) {
                try {
                    Base64.decode(clean.filterNot { it.isWhitespace() }, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
                } catch (_: Throwable) {
                    decodeBase64Pure(clean)
                }
            }
        }
    }

    fun isCached(embedUrl: String): Boolean {
        val key = embedUrl.trim()
        val entry = embedCache[key] ?: return false
        val now = System.currentTimeMillis()
        if (now >= entry.timestamp && now - entry.timestamp < entry.ttlMs) return true
        embedCache.remove(key, entry)
        return false
    }

    fun invalidate(embedUrl: String) {
        val key = embedUrl.trim()
        embedCache.remove(key)
        negativeCache.remove(key)
        normalizeOrigin(key)?.let { webViewTimeoutHosts.remove(it) }
    }

    private fun isHostFlagged(
        map: ConcurrentHashMap<String, Long>,
        host: String,
        now: Long,
        maxTtlMs: Long
    ): Boolean {
        val exp = map[host] ?: return false
        if (exp <= now || exp - now > maxTtlMs) {
            map.remove(host, exp)
            return false
        }
        return true
    }

    private fun markHostFlag(map: ConcurrentHashMap<String, Long>, host: String, now: Long, ttlMs: Long) {
        evictCacheEntries(
            cache = map,
            maxSize = MAX_HOST_CACHE,
            dropCount = 16,
            timestampOf = { it },
            isExpired = { cur, exp -> exp <= cur || exp - cur > ttlMs }
        )
        map[host] = now + ttlMs
    }

    private fun isNegativeCached(cleanEmbed: String, now: Long): Boolean =
        isHostFlagged(negativeCache, cleanEmbed, now, NEGATIVE_CACHE_TTL_MS)

    private fun putNegativeCache(cleanEmbed: String, now: Long) {
        evictCacheEntries(
            cache = negativeCache,
            maxSize = MAX_NEGATIVE_CACHE,
            dropCount = 16,
            timestampOf = { it },
            isExpired = { cur, exp -> exp <= cur || exp - cur > NEGATIVE_CACHE_TTL_MS }
        )
        negativeCache[cleanEmbed] = now + NEGATIVE_CACHE_TTL_MS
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

    private fun normalizeEpochMs(raw: Long): Long = when {
        raw in 1_000_000_000L..9_999_999_999L -> raw * 1000L
        raw >= 1_000_000_000_000L -> raw
        else -> 0L
    }

    private fun parseTokenJson(payloadPart: String): JSONObject? = runCatching {
        val decoded = String(decodeBase64Bytes(payloadPart), Charsets.UTF_8).trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (decoded.startsWith("{")) JSONObject(decoded) else null
    }.getOrNull()

    private fun parseFlexibleEpochMs(raw: Any?): Long {
        if (raw == null || raw === JSONObject.NULL) return 0L
        if (raw is Number) return normalizeEpochMs(raw.toLong())
        val text = raw.toString().trim()
        if (text.isEmpty() || text.equals("null", ignoreCase = true)) return 0L
        text.toLongOrNull()?.let { return normalizeEpochMs(it) }
        text.toDoubleOrNull()?.let { d ->
            if (!d.isNaN() && !d.isInfinite() && d > 0.0) return normalizeEpochMs(d.toLong())
        }
        return runCatching {
            val normalized = text.substringBefore('.').removeSuffix("Z").removeSuffix("z")
            val fmt = java.text.SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss", Locale.US).apply {
                timeZone = java.util.TimeZone.getTimeZone("GMT")
            }
            if (text.endsWith("Z", ignoreCase = true) || text.length == 19) {
                fmt.parse(normalized)?.time ?: 0L
            } else {
                0L
            }
        }.getOrDefault(0L)
    }

    private fun computeExpiryTtlMs(expMs: Long, iatMs: Long, issuedAtMs: Long): Long? {
        if (expMs <= 0L) return null
        val tokenLife = if (iatMs > 0L && expMs > iatMs && expMs - iatMs < MAX_SANE_TOKEN_AHEAD_MS) {
            expMs - iatMs
        } else {
            0L
        }
        val clockSkewed = iatMs > 0L && abs(issuedAtMs - iatMs) >= MAX_SANE_TOKEN_AHEAD_MS
        val rawRemaining = when {
            expMs > issuedAtMs && expMs - issuedAtMs < MAX_SANE_TOKEN_AHEAD_MS ->
                if (tokenLife > 0L) minOf(expMs - issuedAtMs, tokenLife) else expMs - issuedAtMs
            clockSkewed && tokenLife > 0L -> tokenLife
            expMs <= issuedAtMs && issuedAtMs - expMs < MAX_SANE_TOKEN_AHEAD_MS -> return 0L
            else -> return null
        }
        val margin = minOf(TOKEN_EXP_SAFETY_MARGIN_MS, maxOf(10_000L, rawRemaining / 3L))
        return maxOf(0L, rawRemaining - margin)
    }

    private fun extractSingleJwtTtlMs(token: String, issuedAtMs: Long, depth: Int = 0): Long? {
        if (depth > 2) return null
        val clean = token.trim()
        if (clean.isEmpty()) return null
        val json: JSONObject = if (clean.contains('.')) {
            val parts = clean.split('.')
            val candidateParts = when {
                parts.size >= 3 -> listOf(parts[1], parts[0])
                parts.size == 2 -> listOf(parts[1], parts[0]) // StreamC inner tokens are 2-part payload.sig
                else -> emptyList()
            }
            var parsed: JSONObject? = null
            for (part in candidateParts) {
                val obj = parseTokenJson(part) ?: continue
                if (obj.has("exp") || obj.has("expires_at") || obj.has("expires") || obj.has("t")) {
                    parsed = obj
                    break
                }
                if (parsed == null) parsed = obj
            }
            parsed ?: return null
        } else {
            parseTokenJson(clean) ?: return null
        }
        val expMs = normalizeEpochMs(
            json.optLong("exp", 0L).takeIf { it > 0L }
                ?: json.optLong("expires_at", 0L).takeIf { it > 0L }
                ?: json.optLong("expires", 0L)
        )
        val iatMs = normalizeEpochMs(json.optLong("iat", 0L))
        val directTtl = computeExpiryTtlMs(expMs, iatMs, issuedAtMs)
        val nestedToken = json.str("t")
        val nestedTtl = if (!nestedToken.isNullOrBlank()) {
            extractSingleJwtTtlMs(nestedToken, issuedAtMs, depth + 1)
        } else {
            null
        }
        return when {
            directTtl != null && nestedTtl != null -> minOf(directTtl, nestedTtl)
            directTtl != null -> directTtl
            else -> nestedTtl
        }
    }

    private fun computeMetaTtlMs(preissued: JSONObject?, s02d: JSONObject?, nowMs: Long): Long? {
        var best: Long? = null
        if (preissued != null) {
            val expMs = parseFlexibleEpochMs(
                preissued.opt("expiresAt")
                    ?.takeUnless { it === JSONObject.NULL }
                    ?: preissued.opt("expires_at")
                        ?.takeUnless { it === JSONObject.NULL }
                    ?: preissued.opt("expires")
            )
            val iatMs = parseFlexibleEpochMs(
                preissued.opt("issuedAt")
                    ?.takeUnless { it === JSONObject.NULL }
                    ?: preissued.opt("issued_at")
            )
            val preTtl = computeExpiryTtlMs(expMs, iatMs, nowMs)
            if (preTtl != null) {
                val prev = best
                best = if (prev == null) preTtl else minOf(prev, preTtl)
            }
        }
        if (s02d != null) {
            val sec = s02d.optLong("seconds", 0L).takeIf { it > 0L }
                ?: s02d.str("seconds")?.toLongOrNull()?.takeIf { it > 0L }
                ?: 0L
            val s02dTtl = if (sec > 0L && sec < MAX_SANE_TOKEN_AHEAD_MS / 1000L) {
                val lifeMs = sec * 1000L
                val margin = minOf(TOKEN_EXP_SAFETY_MARGIN_MS, maxOf(10_000L, lifeMs / 3L))
                maxOf(0L, lifeMs - margin)
            } else {
                val s02dExpMs = parseFlexibleEpochMs(
                    s02d.opt("expiresAt")
                        ?.takeUnless { it === JSONObject.NULL }
                        ?: s02d.opt("expires_at")
                            ?.takeUnless { it === JSONObject.NULL }
                        ?: s02d.opt("exp")
                            ?.takeUnless { it === JSONObject.NULL }
                        ?: s02d.opt("expires")
                )
                computeExpiryTtlMs(s02dExpMs, 0L, nowMs)
            }
            if (s02dTtl != null) {
                val prev = best
                best = if (prev == null) s02dTtl else minOf(prev, s02dTtl)
            }
        }
        return best
    }

    private fun computeTokenTtlMs(url: String, issuedAtMs: Long): Long {
        var bestTtl = CACHE_TTL_MS
        val pathPart = url.substringBefore('?').substringBefore('#')
        for (m in chunkedTokenPathRegex.findAll(pathPart)) {
            val joined = m.groupValues[1].replace("/", "")
            val ttl = extractSingleJwtTtlMs(joined, issuedAtMs) ?: continue
            bestTtl = minOf(bestTtl, ttl)
        }
        for (m in jwtSegmentRegex.findAll(pathPart)) {
            val ttl = extractSingleJwtTtlMs(m.groupValues[1], issuedAtMs) ?: continue
            bestTtl = minOf(bestTtl, ttl)
        }
        for (m in queryJwtRegex.findAll(url.substringBefore('#'))) {
            val ttl = extractSingleJwtTtlMs(m.groupValues[1], issuedAtMs) ?: continue
            bestTtl = minOf(bestTtl, ttl)
        }
        for (m in queryExpRegex.findAll(url.substringBefore('#'))) {
            val expMs = normalizeEpochMs(m.groupValues[1].toLongOrNull() ?: continue)
            val candidateTtl = computeExpiryTtlMs(expMs, 0L, issuedAtMs) ?: continue
            bestTtl = minOf(bestTtl, candidateTtl)
        }
        return bestTtl
    }

    private fun isUsableHlsText(text: String?): Boolean {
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

    private fun extractRankedVariantUrls(masterText: String, baseUrlStr: String, limit: Int): List<String> {
        if (!masterText.contains("#EXT-X-STREAM-INF", ignoreCase = true) || limit <= 0) return emptyList()
        val baseUrl = baseUrlStr.toHttpUrlOrNull() ?: return emptyList()
        val ranked = ArrayList<Triple<Long, Long, String>>()
        var expectVariant = false
        var pendingArea = -1L
        var pendingBw = -1L
        for (rawLine in masterText.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-STREAM-INF", ignoreCase = true)) {
                    val resMatch = masterResRegex.find(line)
                    val w = resMatch?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                    val h = resMatch?.groupValues?.getOrNull(2)?.toLongOrNull() ?: 0L
                    pendingArea = w * h
                    pendingBw = masterBwRegex.find(line)?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
                    expectVariant = true
                }
                continue
            }
            if (expectVariant) {
                expectVariant = false
                val resolved = baseUrl.resolve(line)?.toString() ?: continue
                if (!resolved.equals(baseUrlStr, ignoreCase = true)) {
                    ranked.add(Triple(pendingArea, pendingBw, resolved))
                }
            }
        }
        return ranked.sortedWith(
            compareByDescending<Triple<Long, Long, String>> { it.first }
                .thenByDescending { it.second }
        ).map { it.third }.distinct().take(limit)
    }

    /** Giải mã playlist dạng `#ENC-AESGCM;iv=...` + `#EXT-X-B65:...` (streamc aesgcm-v2). */
    fun decryptEncAesGcmPlaylist(raw: String, videoHash: String): String? {
        return try {
            val cleaned = raw.trimStart { it.isWhitespace() || it == '\uFEFF' }.trimEnd()
            val nonBlankLines = cleaned.lineSequence().map { it.trim() }.filter { it.isNotEmpty() }.toList()
            if (nonBlankLines.size < 2 || !nonBlankLines[0].equals("#EXTM3U", ignoreCase = true)) return null
            var ivHex: String? = null
            var encIdx = -1
            var inlineB65: String? = null
            for (i in 1 until nonBlankLines.size) {
                val line = nonBlankLines[i]
                if (encIdx < 0) {
                    val m = encIvRegex.find(line)
                    if (m != null) {
                        ivHex = m.groupValues[1]
                        encIdx = i
                        continue
                    }
                } else if (line.startsWith("#EXT-X-B65:", ignoreCase = true)) {
                    val inlineVal = line.substringAfter(':', "").trim()
                    if (inlineVal.isNotEmpty()) inlineB65 = inlineVal
                }
            }
            if (encIdx < 0 || ivHex.isNullOrBlank()) return null
            val payloadCandidates = ArrayList<String>(2)
            val dataLines = StringBuilder()
            var collecting = false
            for (i in encIdx + 1 until nonBlankLines.size) {
                val line = nonBlankLines[i]
                if (line.startsWith("#")) {
                    if (collecting) break
                    continue
                }
                collecting = true
                dataLines.append(line)
            }
            if (dataLines.isNotEmpty()) payloadCandidates.add(dataLines.toString())
            if (!inlineB65.isNullOrBlank()) payloadCandidates.add(inlineB65)
            if (payloadCandidates.isEmpty()) return null

            val trimmedHash = videoHash.trim()
            if (trimmedHash.isEmpty()) return null
            val lowerHash = trimmedHash.lowercase(Locale.ROOT)
            val hashCandidates = if (lowerHash != trimmedHash) listOf(trimmedHash, lowerHash) else listOf(trimmedHash)
            val ivBytes = hexToBytes(ivHex)
            for (candB64 in payloadCandidates) {
                val cipherBytes = runCatching { decodeBase64Bytes(candB64) }.getOrNull() ?: continue
                if (cipherBytes.size <= 16) continue
                for (hash in hashCandidates) {
                    val plain = runCatching {
                        val mac = Mac.getInstance("HmacSHA256")
                        mac.init(streamDeriveMacKey)
                        val derivedKey = mac.doFinal(hash.toByteArray(Charsets.UTF_8))
                        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
                        cipher.init(
                            Cipher.DECRYPT_MODE,
                            SecretKeySpec(derivedKey, "AES"),
                            GCMParameterSpec(128, ivBytes)
                        )
                        String(cipher.doFinal(cipherBytes), Charsets.UTF_8).trimStart { it.isWhitespace() || it == '\uFEFF' }
                    }.getOrNull() ?: continue
                    if (isUsableHlsText(plain)) return plain
                }
            }
            null
        } catch (_: Exception) {
            null
        }
    }

    private suspend fun tryUnwrapEncryptedMaster(
        http: Requests,
        masterUrl: String,
        masterText: String,
        hdrs: Map<String, String>,
        videoHash: String
    ): ResolvedPlaylist {
        val fallback = ResolvedPlaylist(masterUrl, masterText, hdrs)
        if (videoHash.isBlank() || !masterText.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
            return fallback
        }
        val candidates = extractRankedVariantUrls(masterText, masterUrl, limit = 2)
        for (variantUrl in candidates) {
            val varResp = try {
                executeBoundedHttp(
                    http = http,
                    url = variantUrl,
                    headers = hdrs,
                    maxBytes = 2 * 1024 * 1024,
                    connectTimeoutMs = 2_500L,
                    readTimeoutMs = 3_500L,
                    callTimeoutMs = 3_500L
                )
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                continue
            }
            if (varResp.code !in 200..299) continue
            val varBody = varResp.text?.trimStart { it.isWhitespace() || it == '\uFEFF' } ?: continue
            if (varBody.contains("#ENC-AESGCM", ignoreCase = true)) {
                val decryptedVar = decryptEncAesGcmPlaylist(varBody, videoHash)
                if (decryptedVar != null) {
                    val finalVarUrl = varResp.finalUrl.trim().takeIf {
                        it.startsWith("http://", ignoreCase = true) || it.startsWith("https://", ignoreCase = true)
                    } ?: variantUrl
                    return ResolvedPlaylist(finalVarUrl, decryptedVar, hdrs)
                }
                continue
            }
            // Variant is already plaintext HLS — keep master playlist so HlsStreamProxy retains multi-variant fallback
            return fallback
        }
        return fallback
    }

    private fun extractWebViewHeaders(
        matchedReq: Request?,
        cleanEmbed: String,
        originHost: String
    ): Map<String, String> {
        val out = LinkedHashMap<String, String>(6)
        out["User-Agent"] = matchedReq?.header("User-Agent")?.trim()?.takeIf { it.isNotEmpty() } ?: CHROME_UA
        out["Referer"] = matchedReq?.header("Referer")?.trim()?.takeIf { it.isNotEmpty() } ?: cleanEmbed
        out["Origin"] = matchedReq?.header("Origin")?.trim()?.takeIf { it.isNotEmpty() } ?: originHost
        if (matchedReq != null) {
            for (headerName in listOf("X-Stream-Proof", "X-Stream-Ticket", "Authorization")) {
                val value = matchedReq.header(headerName)?.trim()
                if (!value.isNullOrEmpty()) {
                    out[headerName] = value
                }
            }
        }
        return out
    }

    private fun buildStreamcHeaders(
        finalBaseUrl: String,
        finalOrigin: String,
        s02d: JSONObject?
    ): LinkedHashMap<String, String> {
        val hdrs = LinkedHashMap<String, String>(5)
        hdrs["User-Agent"] = CHROME_UA
        hdrs["Referer"] = finalBaseUrl
        hdrs["Origin"] = finalOrigin
        val proof = s02d?.str("proof")
        val ticket = s02d?.str("ticket")
        if (!proof.isNullOrBlank() && !ticket.isNullOrBlank()) {
            hdrs["X-Stream-Proof"] = proof
            hdrs["X-Stream-Ticket"] = ticket
        }
        return hdrs
    }

    suspend fun resolve(http: Requests, embedUrl: String, mainUrl: String): String? =
        resolvePlaylist(http, embedUrl, mainUrl)?.url

    suspend fun resolvePlaylist(http: Requests, embedUrl: String, mainUrl: String): ResolvedPlaylist? {
        val cleanEmbed = embedUrl.trim()
        val parsedEmbed = cleanEmbed.toHttpUrlOrNull() ?: return null
        val embedScheme = parsedEmbed.scheme.lowercase(Locale.ROOT)
        if (embedScheme != "http" && embedScheme != "https") return null
        val cleanMain = mainUrl.trim().trimEnd('/')
        val now = System.currentTimeMillis()
        embedCache[cleanEmbed]?.let { entry ->
            if (now >= entry.timestamp && now - entry.timestamp < entry.ttlMs) {
                return ResolvedPlaylist(entry.url, entry.playlistText, entry.headers)
            }
            embedCache.remove(cleanEmbed, entry)
        }
        if (isNegativeCached(cleanEmbed, now)) return null

        // Gộp các coroutine cùng giải mã 1 embed URL để không lặp POST hoặc mở nhiều WebView cùng lúc
        return inFlightKeys.withLock(cleanEmbed) {
            val checkNow = System.currentTimeMillis()
            embedCache[cleanEmbed]?.let { entry ->
                if (checkNow >= entry.timestamp && checkNow - entry.timestamp < entry.ttlMs) {
                    return@withLock ResolvedPlaylist(entry.url, entry.playlistText, entry.headers)
                }
                embedCache.remove(cleanEmbed, entry)
            }
            if (isNegativeCached(cleanEmbed, checkNow)) return@withLock null

            val originHost = normalizeOrigin(parsedEmbed.toString()) ?: return@withLock null
            val originKey = originHost.lowercase(Locale.ROOT)
            val hasValidMain = cleanMain.startsWith("http://", ignoreCase = true) ||
                cleanMain.startsWith("https://", ignoreCase = true)
            val mainOrigin = if (hasValidMain) normalizeOrigin(cleanMain) else null
            val safeReferer = when {
                mainOrigin == null -> cleanEmbed
                cleanMain.equals(mainOrigin, ignoreCase = true) ||
                    cleanMain.endsWith("/api", ignoreCase = true) -> "$mainOrigin/"
                else -> cleanMain
            }
            val safeFrameOrigin = mainOrigin ?: originHost

            var definitiveFailure = false
            val skipPost = isHostFlagged(nativeUnsupportedHosts, originKey, System.currentTimeMillis(), NATIVE_UNSUPPORTED_TTL_MS)
            val decrypted: ResolveInternal? = if (skipPost) {
                null
            } else try {
                val postBody = JSONObject().apply {
                    put("action", "bootstrap")
                    put("referrer", safeReferer)
                    put("frame_origins", JSONArray().put(safeFrameOrigin))
                    put("request_grant", true)
                    put("playlist_format", "aesgcm-v2")
                    put("pretty_url", true)
                    put("path_chunks", true)
                    put("bootstrap_format", "aesgcm-v1")
                }.toString().toRequestBody("application/json".toMediaTypeOrNull())

                var res = ""
                var lastCode = 0
                var finalPostUrl = cleanEmbed
                for (attempt in 0 until 2) {
                    val attemptStartNs = System.nanoTime()
                    try {
                        val resp = executeBoundedHttp(
                            http = http,
                            url = cleanEmbed,
                            headers = mapOf(
                                "Accept" to "application/json, */*",
                                "Origin" to originHost,
                                "Referer" to cleanEmbed,
                                "User-Agent" to CHROME_UA
                            ),
                            method = "POST",
                            requestBody = postBody,
                            maxBytes = 256 * 1024,
                            connectTimeoutMs = 3_000L,
                            readTimeoutMs = 4_000L,
                            callTimeoutMs = 4_000L,
                            readBodyOnError = true
                        )
                        lastCode = resp.code
                        if (resp.finalUrl.isNotBlank()) finalPostUrl = resp.finalUrl.trim()
                        res = resp.text?.removePrefix("\uFEFF").orEmpty()
                        if (resp.code in 200..299 && res.isNotBlank()) break
                        if (resp.code in 400..499 && resp.code != 408 && resp.code != 429) {
                            if (resp.code == 403 && res.contains("native_unsupported", ignoreCase = true)) {
                                markHostFlag(nativeUnsupportedHosts, originKey, System.currentTimeMillis(), NATIVE_UNSUPPORTED_TTL_MS)
                            } else if (resp.code == 404 || resp.code == 410) {
                                definitiveFailure = true
                            }
                            break
                        }
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        val elapsedMs = (System.nanoTime() - attemptStartNs) / 1_000_000L
                        if (attempt == 1 || e is ConnectException || elapsedMs >= 2_800L) break
                    }
                    if (attempt == 0) {
                        delay(if (lastCode == 429) 400L else 150L)
                    }
                }

                val trimmedRes = res.trimStart()
                val finalOrigin = normalizeOrigin(finalPostUrl) ?: originHost
                val finalBaseUrl = if (finalPostUrl.toHttpUrlOrNull() != null) finalPostUrl else cleanEmbed
                if (lastCode !in 200..299 || !trimmedRes.startsWith("{")) {
                    null
                } else {
                    val envelope = JSONObject(trimmedRes)
                    if (envelope.str("format") == "aesgcm-v1") {
                        val ivHex = envelope.str("iv").orEmpty()
                        val dataB64 = envelope.str("data").orEmpty()
                        if (ivHex.isNotEmpty() && ivHex.length % 2 == 0 && dataB64.isNotEmpty()) {
                            val ivBytes = hexToBytes(ivHex)
                            val cipherBytes = decodeBase64Bytes(dataB64)
                            if (ivBytes.isEmpty() || cipherBytes.isEmpty()) {
                                definitiveFailure = true
                                null
                            } else {
                                val decryptedText = try {
                                    val aad = "stream-bootstrap-v1\n$cleanEmbed".toByteArray(Charsets.UTF_8)
                                    val key = MessageDigest.getInstance("SHA-256").digest(aad)
                                    val cipher = Cipher.getInstance("AES/GCM/NoPadding")
                                    cipher.init(
                                        Cipher.DECRYPT_MODE,
                                        SecretKeySpec(key, "AES"),
                                        GCMParameterSpec(128, ivBytes)
                                    )
                                    cipher.updateAAD(aad)
                                    String(cipher.doFinal(cipherBytes), Charsets.UTF_8)
                                } catch (e: Exception) {
                                    if (finalBaseUrl != cleanEmbed) {
                                        val aad2 = "stream-bootstrap-v1\n$finalBaseUrl".toByteArray(Charsets.UTF_8)
                                        val key2 = MessageDigest.getInstance("SHA-256").digest(aad2)
                                        val cipher2 = Cipher.getInstance("AES/GCM/NoPadding")
                                        cipher2.init(
                                            Cipher.DECRYPT_MODE,
                                            SecretKeySpec(key2, "AES"),
                                            GCMParameterSpec(128, ivBytes)
                                        )
                                        cipher2.updateAAD(aad2)
                                        String(cipher2.doFinal(cipherBytes), Charsets.UTF_8)
                                    } else {
                                        throw e
                                    }
                                }
                                val decryptedJson = JSONObject(decryptedText)
                                val preissued = decryptedJson.optJSONObject("preissued")
                                val rawPlaylist = preissued?.let {
                                    it.str("playlist") ?: it.str("url") ?: it.str("hls")
                                } ?: decryptedJson.str("playlist")
                                val playlist = rawPlaylist
                                    ?.let { resolveStreamUrl(it, finalBaseUrl, finalOrigin) }
                                    ?.takeIf {
                                        (it.startsWith("http://", ignoreCase = true) ||
                                            it.startsWith("https://", ignoreCase = true)) &&
                                            !it.equals(cleanEmbed, ignoreCase = true) &&
                                            !it.equals(finalBaseUrl, ignoreCase = true)
                                    }
                                if (playlist == null) {
                                    val hasBootstrapTokens = decryptedJson.has("bootstrap") ||
                                        decryptedJson.has("bootstrapRefresh") ||
                                        decryptedJson.has("bootstrap_refresh")
                                    if (!hasBootstrapTokens) {
                                        definitiveFailure = true
                                    }
                                    null
                                } else {
                                    val videoHash = decryptedJson.str("video").orEmpty()
                                    val s02d = preissued?.optJSONObject("s02d")
                                    val hdrs = buildStreamcHeaders(finalBaseUrl, finalOrigin, s02d)
                                    val metaComputedAt = System.currentTimeMillis()
                                    val metaTtl = computeMetaTtlMs(preissued, s02d, metaComputedAt)
                                    val resp = try {
                                        executeBoundedHttp(
                                            http = http,
                                            url = playlist,
                                            headers = hdrs,
                                            maxBytes = 2 * 1024 * 1024,
                                            connectTimeoutMs = 3_000L,
                                            readTimeoutMs = 5_000L,
                                            callTimeoutMs = 6_000L
                                        )
                                    } catch (e: CancellationException) {
                                        throw e
                                    } catch (_: Exception) {
                                        null
                                    }
                                    val rawBody = if (resp != null && resp.code in 200..299) resp.text else null
                                    val trimmedBody = rawBody?.trimStart { it.isWhitespace() || it == '\uFEFF' }
                                    val plainPlaylist = when {
                                        trimmedBody.isNullOrBlank() -> null
                                        trimmedBody.contains("#ENC-AESGCM", ignoreCase = true) ->
                                            if (videoHash.isNotBlank()) decryptEncAesGcmPlaylist(trimmedBody, videoHash) else null
                                        isUsableHlsText(trimmedBody) -> trimmedBody
                                        else -> null
                                    }
                                    if (plainPlaylist != null) {
                                        val finalPlaylistUrl = resp?.finalUrl?.trim()?.takeIf {
                                            it.startsWith("http://", ignoreCase = true) || it.startsWith("https://", ignoreCase = true)
                                        } ?: playlist
                                        val resolvedFinal = if (plainPlaylist.contains("#EXT-X-STREAM-INF", ignoreCase = true) && videoHash.isNotBlank()) {
                                            tryUnwrapEncryptedMaster(http, finalPlaylistUrl, plainPlaylist, hdrs, videoHash)
                                        } else {
                                            ResolvedPlaylist(finalPlaylistUrl, plainPlaylist, hdrs)
                                        }
                                        ResolveInternal(resolvedFinal, metaTtl, metaComputedAt)
                                    } else {
                                        null
                                    }
                                }
                            }
                        } else {
                            definitiveFailure = true
                            null
                        }
                    } else {
                        val preissued = envelope.optJSONObject("preissued")
                        val s02d = preissued?.optJSONObject("s02d")
                        val directPlaylist = (preissued?.let {
                            it.str("playlist") ?: it.str("url") ?: it.str("hls")
                        } ?: envelope.str("playlist"))
                            ?.let { resolveStreamUrl(it, finalBaseUrl, finalOrigin) }
                            ?.takeIf { isMatchedStreamUrl(it, cleanEmbed) && !it.equals(finalBaseUrl, ignoreCase = true) }
                        if (directPlaylist == null) {
                            definitiveFailure = true
                            null
                        } else {
                            val hdrs = buildStreamcHeaders(finalBaseUrl, finalOrigin, s02d)
                            val metaComputedAt = System.currentTimeMillis()
                            val metaTtl = computeMetaTtlMs(preissued, s02d, metaComputedAt)
                            ResolveInternal(ResolvedPlaylist(directPlaylist, null, hdrs), metaTtl, metaComputedAt)
                        }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                null
            }

            var webViewCompletedCleanly = false
            var webViewTimedOut = false
            var wasColdStart = false
            // Tuần tự hóa fallback WebView (tối đa 1 instance), gọi resolveUsingWebView trực tiếp (tránh chain.proceed dư)
            // và giữ timeout rộng hơn cho lần khởi tạo lạnh trên Android TV
            val resolvedEntry: ResolveInternal? = decrypted ?: webViewMutex.withLock {
                if (isHostFlagged(webViewTimeoutHosts, originKey, System.currentTimeMillis(), WEBVIEW_FAIL_COOLDOWN_MS)) {
                    return@withLock null
                }
                wasColdStart = WebViewResolver.webViewUserAgent == null
                val webViewTimeoutMs = if (wasColdStart) WEBVIEW_COLD_TIMEOUT_MS else WEBVIEW_WARM_TIMEOUT_MS
                val hardTimeoutMs = webViewTimeoutMs + WEBVIEW_CLEANUP_HEADROOM_MS
                val startedNs = System.nanoTime()
                try {
                    val capturedReq = AtomicReference<Request?>(null)
                    val outReq = withTimeoutOrNull(hardTimeoutMs) {
                        val resolver = WebViewResolver(
                            interceptUrl = neverMatchRegex,
                            additionalUrls = listOf(webViewInterceptRegex),
                            userAgent = null,
                            useOkhttp = false,
                            timeout = webViewTimeoutMs
                        )
                        val (_, extraReqs) = resolver.resolveUsingWebView(
                            url = cleanEmbed,
                            referer = safeReferer,
                            headers = emptyMap(),
                            method = "GET",
                            requestCallBack = { req ->
                                val candidate = req.url.toString()
                                if (isMatchedStreamUrl(candidate, cleanEmbed)) {
                                    capturedReq.compareAndSet(null, req)
                                    true
                                } else {
                                    false
                                }
                            }
                        )
                        capturedReq.get() ?: extraReqs.firstOrNull { req ->
                            isMatchedStreamUrl(req.url.toString(), cleanEmbed)
                        }
                    } ?: capturedReq.get()
                    if (outReq != null) {
                        webViewCompletedCleanly = true
                    } else {
                        val elapsedMs = (System.nanoTime() - startedNs) / 1_000_000L
                        if (elapsedMs >= webViewTimeoutMs - 300L) {
                            webViewTimedOut = true
                        } else {
                            webViewCompletedCleanly = true
                        }
                    }
                    outReq?.let { req ->
                        val resolvedUrl = resolveStreamUrl(req.url.toString(), cleanEmbed, originHost)
                            .takeIf { isMatchedStreamUrl(it, cleanEmbed) }
                            ?: return@let null
                        val hdrs = extractWebViewHeaders(req, cleanEmbed, originHost)
                        ResolveInternal(ResolvedPlaylist(resolvedUrl, null, hdrs), metaTtlMs = null)
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    null
                }
            }

            val resolved = resolvedEntry?.resolved
            val storeNow = System.currentTimeMillis()
            if (resolved != null) {
                negativeCache.remove(cleanEmbed)
                webViewTimeoutHosts.remove(originKey)
                var ttlMs = computeTokenTtlMs(resolved.url, storeNow)
                resolvedEntry.metaTtlMs?.let { rawMetaTtl ->
                    val elapsed = if (resolvedEntry.metaComputedAtMs > 0L && storeNow >= resolvedEntry.metaComputedAtMs) {
                        storeNow - resolvedEntry.metaComputedAtMs
                    } else {
                        0L
                    }
                    ttlMs = minOf(ttlMs, maxOf(0L, rawMetaTtl - elapsed))
                }
                val hasS02dHeaders = resolved.headers.keys.any {
                    it.equals("X-Stream-Proof", ignoreCase = true) || it.equals("X-Stream-Ticket", ignoreCase = true)
                }
                if (resolvedEntry.metaTtlMs == null && hasS02dHeaders) {
                    ttlMs = minOf(ttlMs, WEBVIEW_S02D_CACHE_TTL_MS)
                }
                if (resolved.playlistText != null) {
                    ttlMs = minOf(ttlMs, PREFETCHED_PLAYLIST_TTL_MS)
                }
                if (ttlMs > 0L) {
                    evictCacheEntries(
                        cache = embedCache,
                        maxSize = MAX_CACHE,
                        dropCount = 30,
                        timestampOf = { it.timestamp },
                        isExpired = { cur, entry -> cur < entry.timestamp || cur - entry.timestamp >= entry.ttlMs }
                    )
                    embedCache[cleanEmbed] = CacheEntry(storeNow, resolved.url, ttlMs, resolved.playlistText, resolved.headers)
                }
            } else {
                if (webViewTimedOut && !wasColdStart) {
                    markHostFlag(webViewTimeoutHosts, originKey, storeNow, WEBVIEW_FAIL_COOLDOWN_MS)
                }
                if (definitiveFailure && webViewCompletedCleanly) {
                    // Chỉ negative-cache khi lỗi vĩnh viễn và WebView hoàn tất sạch (không timeout)
                    putNegativeCache(cleanEmbed, storeNow)
                }
            }
            resolved
        }
    }
}

/** Ánh xạ nhanh TMDB ID -> MAL/AniList/IMDb ID để kích hoạt Cloudstream AniSkip / TheIntroDB cho Anime. */
object AnimeMappingHelper {
    private const val CACHE_TTL_MS = 60 * 60 * 1000L
    private const val EMPTY_CACHE_TTL_MS = 5 * 60 * 1000L
    private const val MAX_CACHE = 200

    data class ExternalIds(
        val malId: Int? = null,
        val aniListId: Int? = null,
        val imdbId: String? = null
    )

    private data class CacheEntry(
        val timestamp: Long,
        val ids: ExternalIds,
        val isEmpty: Boolean
    )

    private val cache = ConcurrentHashMap<Int, CacheEntry>()
    private val inFlightKeys = KeyedMutex<Int>()

    private fun hasAnyId(ids: ExternalIds): Boolean =
        ids.malId != null || ids.aniListId != null || ids.imdbId != null

    /** Trích riêng object `"mappings":{...}` (vài trăm byte cuối) thay vì parse toàn bộ JSON ~624KB của ani.zip. */
    private fun extractMappingsObject(text: String): JSONObject? {
        val clean = text.removePrefix("\uFEFF").trimStart()
        if (!clean.startsWith("{")) return null
        var searchFrom = clean.length
        while (searchFrom > 0) {
            val keyIdx = clean.lastIndexOf("\"mappings\"", searchFrom)
            if (keyIdx == -1) break
            var pos = keyIdx + "\"mappings\"".length
            while (pos < clean.length && clean[pos].isWhitespace()) pos++
            if (pos < clean.length && clean[pos] == ':') {
                pos++
                while (pos < clean.length && clean[pos].isWhitespace()) pos++
                if (pos < clean.length && clean[pos] == '{') {
                    val start = pos
                    var depth = 0
                    var inStr = false
                    var esc = false
                    for (i in start until clean.length) {
                        val c = clean[i]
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
                                    val candidate = runCatching {
                                        JSONObject(clean.substring(start, i + 1))
                                    }.getOrNull()
                                    if (candidate != null && (
                                            candidate.has("mal_id") ||
                                                candidate.has("anilist_id") ||
                                                candidate.has("imdb_id") ||
                                                candidate.has("themoviedb_id") ||
                                                candidate.has("thetvdb_id")
                                            )
                                    ) {
                                        return candidate
                                    }
                                    break
                                }
                            }
                        }
                    }
                }
            }
            searchFrom = keyIdx - 1
        }
        val root = runCatching { JSONObject(clean) }.getOrNull() ?: return null
        return root.optJSONObject("mappings") ?: root
    }

    suspend fun fetchByTmdb(http: Requests, tmdbId: Int): ExternalIds {
        if (tmdbId <= 0) return ExternalIds()
        val now = System.currentTimeMillis()
        cache[tmdbId]?.let { entry ->
            val ttl = if (entry.isEmpty) EMPTY_CACHE_TTL_MS else CACHE_TTL_MS
            if (now >= entry.timestamp && now - entry.timestamp < ttl) return entry.ids
            cache.remove(tmdbId, entry)
        }

        return inFlightKeys.withLock(tmdbId) {
            val checkNow = System.currentTimeMillis()
            cache[tmdbId]?.let { entry ->
                val ttl = if (entry.isEmpty) EMPTY_CACHE_TTL_MS else CACHE_TTL_MS
                if (checkNow >= entry.timestamp && checkNow - entry.timestamp < ttl) return@withLock entry.ids
                cache.remove(tmdbId, entry)
            }

            var cacheableEmpty = false
            val resolved = try {
                val resp = executeBoundedHttp(
                    http = http,
                    url = "https://api.ani.zip/mappings?themoviedb_id=$tmdbId",
                    headers = mapOf("Accept" to "application/json"),
                    maxBytes = 2 * 1024 * 1024,
                    connectTimeoutMs = 2_000L,
                    readTimeoutMs = 2_500L,
                    callTimeoutMs = 3_000L
                )
                if (resp.code == 404) {
                    cacheableEmpty = true
                    ExternalIds()
                } else if (resp.code !in 200..299) {
                    ExternalIds()
                } else {
                    val mappings = resp.text?.let { extractMappingsObject(it) }
                    val parsed = ExternalIds(
                        malId = mappings?.str("mal_id")?.toIntOrNull()?.takeIf { it > 0 },
                        aniListId = mappings?.str("anilist_id")?.toIntOrNull()?.takeIf { it > 0 },
                        imdbId = mappings?.str("imdb_id")?.takeIf { it.startsWith("tt") }
                    )
                    if (!hasAnyId(parsed) && mappings != null) {
                        cacheableEmpty = true
                    }
                    parsed
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                ExternalIds()
            }

            val found = hasAnyId(resolved)
            if (found || cacheableEmpty) {
                evictCacheEntries(
                    cache = cache,
                    maxSize = MAX_CACHE,
                    dropCount = 50,
                    timestampOf = { it.timestamp },
                    isExpired = { cur, entry ->
                        val ttl = if (entry.isEmpty) EMPTY_CACHE_TTL_MS else CACHE_TTL_MS
                        cur < entry.timestamp || cur - entry.timestamp >= ttl
                    }
                )
                cache[tmdbId] = CacheEntry(System.currentTimeMillis(), resolved, isEmpty = !found)
            }
            resolved
        }
    }
}

fun LoadResponse.applySkipSyncIds(
    tmdbId: Int = 0,
    imdbId: String? = null,
    animeIds: AnimeMappingHelper.ExternalIds? = null
) {
    val effectiveImdb = imdbId?.trim()?.takeIf { it.startsWith("tt") }
        ?: animeIds?.imdbId?.trim()?.takeIf { it.startsWith("tt") }
    if (!effectiveImdb.isNullOrBlank()) addImdbId(effectiveImdb)
    if (tmdbId > 0) addTMDbId(tmdbId.toString())
    animeIds?.malId?.takeIf { it > 0 }?.let { addMalId(it) }
    animeIds?.aniListId?.takeIf { it > 0 }?.let { addAniListId(it) }
}

/**
 * Khử trùng lặp danh sách phim cùng trang và qua nhiều trang phân trang trên từng hàng trang chủ
 * (chống trùng do API dịch trang, trùng URL ngay trên web gốc, trùng tên khác slug, và race khi nạp trang song song).
 */
object PageDeduplicator {
    private const val MAX_TRACKED_ROWS = 64
    private const val CONCURRENT_PAGE1_WINDOW_MS = 2_500L
    private val originRegex = Regex("""^(?:https?:)?//[^/]+""", RegexOption.IGNORE_CASE)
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
            runCatching { java.net.URLDecoder.decode(raw.replace("+", "%2B"), "UTF-8") }.getOrDefault(raw)
        } else {
            raw
        }
        val path = decoded.replace(originRegex, "")
        return "u:" + path.ifEmpty { decoded }.lowercase(Locale.ROOT)
    }

    private fun canonicalTitleKey(item: SearchResponse): String? {
        val stripped = tagBracketRegex.replace(item.name.trim()) { m ->
            if (noiseTagRegex.matches(m.groupValues[1].trim())) " " else " ${m.groupValues[1]} "
        }
        val norm = nonWordRegex.replace(stripped.lowercase(Locale.ROOT), " ").trim()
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
        // Precompute URL/title keys outside the per-row lock to reduce contention across concurrent pages
        val precomputedKeys = ArrayList<Pair<String, String?>>(items.size)
        for (item in items) {
            precomputedKeys.add(keysOf(item))
        }
        if (rowBuckets.size >= MAX_TRACKED_ROWS && !rowBuckets.containsKey(rowKey)) {
            rowBuckets.entries.minByOrNull { it.value.lastAccessAt }?.key?.let { rowBuckets.remove(it) }
        }
        val state = rowBuckets[rowKey] ?: run {
            val fresh = RowState()
            rowBuckets.putIfAbsent(rowKey, fresh) ?: fresh
        }
        state.lastAccessAt = now

        synchronized(state) {
            val concurrentPage1 = page <= 1 &&
                now >= state.lastHighPageAt &&
                (now - state.lastHighPageAt) < CONCURRENT_PAGE1_WINDOW_MS
            if (page <= 1 && !concurrentPage1) {
                state.pageMap.clear()
            } else if (page > 1) {
                state.lastHighPageAt = now
                if (state.pageMap.size > 40) {
                    val oldest = state.pageMap.keys.sorted().take(state.pageMap.size - 30)
                    for (k in oldest) state.pageMap.remove(k)
                }
            }

            var estimatedBefore = 0
            for ((storedPage, keys) in state.pageMap) {
                if (storedPage < page || (concurrentPage1 && storedPage != page)) {
                    estimatedBefore += keys.size
                }
            }
            val seenBefore = HashSet<String>(maxOf(16, estimatedBefore * 2))
            for ((storedPage, keys) in state.pageMap) {
                if (storedPage < page || (concurrentPage1 && storedPage != page)) {
                    seenBefore.addAll(keys)
                }
            }

            val seenThisPage = HashSet<String>(items.size * 2)
            val allKeysThisPage = HashSet<String>(items.size * 2)
            val out = ArrayList<SearchResponse>(items.size)
            for (idx in items.indices) {
                val (uKey, tKey) = precomputedKeys[idx]
                val dupBefore = seenBefore.contains(uKey) || (tKey != null && seenBefore.contains(tKey))
                val dupHere = seenThisPage.contains(uKey) || (tKey != null && seenThisPage.contains(tKey))
                allKeysThisPage.add(uKey)
                if (tKey != null) allKeysThisPage.add(tKey)
                if (!dupBefore && !dupHere) {
                    seenThisPage.add(uKey)
                    if (tKey != null) seenThisPage.add(tKey)
                    out.add(items[idx])
                }
            }
            state.pageMap[page] = allKeysThisPage
            return out
        }
    }
}
