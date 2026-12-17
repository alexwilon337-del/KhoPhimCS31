package com.yanhh3d

import android.util.Base64
import com.khophim.common.DohDns
import com.khophim.common.EpisodeProgressHelper
import com.khophim.common.HlsStreamProxy
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.network.WebViewResolver
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import org.jsoup.nodes.Document
import org.jsoup.nodes.Element
import java.net.URLEncoder
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

class YanHH3DProvider : MainAPI() {

    companion object {
        private const val CHROME_UA =
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    }

    override var mainUrl = "https://yanhh3d.you"
    override var name = "YanHH3D"
    override var lang = "vi"
    override val hasMainPage = true
    override val supportedTypes = setOf(TvType.Anime, TvType.Movie, TvType.TvSeries)

    private val shortLinkUrl = "https://bit.ly/yanhh3d"
    private val domainConfigUrl =
        "https://raw.githubusercontent.com/alexwilon337-del/KhoPhimCS31/master/domains.json"
    private val domainConfigKey = "yanhh3d"
    @Volatile
    private var lastDomainCheck = 0L

    private val domainCheckLock = Any()

    private val dohClient: OkHttpClient by lazy {
        DohDns.buildOptimizedClient(app.baseClient)
    }

    private val noRedirectClient: OkHttpClient by lazy {
        dohClient.newBuilder()
            .followRedirects(false)
            .followSslRedirects(false)
            .connectTimeout(3, TimeUnit.SECONDS)
            .readTimeout(3, TimeUnit.SECONDS)
            .build()
    }

    private val probeClient: OkHttpClient by lazy {
        dohClient.newBuilder()
            .connectTimeout(3, TimeUnit.SECONDS)
            .readTimeout(4, TimeUnit.SECONDS)
            .callTimeout(5, TimeUnit.SECONDS)
            .build()
    }

    private val http: Requests by lazy {
        Requests(dohClient)
    }

    private fun extractOrigin(url: String?): String? {
        if (url.isNullOrBlank()) return null
        val m = Regex("""^(https?://[^/?#]+)""", RegexOption.IGNORE_CASE).find(url.trim())
        return m?.groupValues?.getOrNull(1)?.trimEnd('/')
    }

    private fun normalizeDomainUrl(url: String): String {
        return url.replace(
            Regex("""^https?://(?:www\.)?yanhh[^/]*\.[^/]+""", RegexOption.IGNORE_CASE),
            mainUrl
        )
    }

    private suspend fun ensureDomain(force: Boolean = false) {
        val now = System.currentTimeMillis()
        // Chỉ chặn kiểm tra tên miền khi buộc (lúc request lỗi), tránh làm chậm lần mở đầu tiên
        synchronized(domainCheckLock) {
            if (!force) {
                if (lastDomainCheck == 0L) lastDomainCheck = now
                return
            }
            if (now - lastDomainCheck < 60 * 1000L) return
            lastDomainCheck = now
        }

        // 1. Ưu tiên lấy tên miền mới nhất từ link rút gọn chính thức bit.ly/yanhh3d
        val fromShortLink = try {
            withContext(Dispatchers.IO) {
                val req = Request.Builder()
                    .url(shortLinkUrl)
                    .header("User-Agent", CHROME_UA)
                    .build()
                noRedirectClient.newCall(req).execute().use { resp ->
                    val loc = resp.header("Location")
                    extractOrigin(loc)
                }
            }
        } catch (_: Exception) {
            null
        }
        if (!fromShortLink.isNullOrBlank() && !fromShortLink.contains("bit.ly", ignoreCase = true)) {
            mainUrl = fromShortLink
            return
        }

        // 2. Fallback sang domains.json trên GitHub
        try {
            val cfg = http.get("$domainConfigUrl?t=$now", timeout = 4L)
                .parsedSafe<Map<String, String>>()
            val d = extractOrigin(cfg?.get(domainConfigKey))
            if (!d.isNullOrBlank()) {
                mainUrl = d
            }
        } catch (_: Exception) {
        }
    }

    private val headers get() = mapOf(
        "User-Agent" to CHROME_UA,
        "Referer" to "$mainUrl/"
    )

    override val mainPage = mainPageOf(
        "/moi-cap-nhat" to "Mới cập nhật",
        "/hoan-thanh" to "Hoàn thành",
        "/phim-le" to "Phim lẻ",
        "/the-loai/tien-hiep" to "Tiên Hiệp",
        "/the-loai/huyen-huyen" to "Huyền Huyễn",
        "/the-loai/trung-sinh" to "Trùng Sinh",
        "/the-loai/xuyen-khong" to "Xuyên Không",
        "/the-loai/kiem-hiep" to "Kiếm Hiệp",
        "/the-loai/co-trang" to "Cổ Trang",
        "/the-loai/hai-huoc" to "Hài Hước",
        "/the-loai/hien-dai" to "Hiện Đại"
    )

    private fun toSearchResponse(el: Element): SearchResponse? {
        val link = el.selectFirst("a.film-poster-ahref") ?: el.selectFirst("h3.film-name a")
        val href = fixUrlNull(link?.attr("href")) ?: return null
        val title = link?.attr("title")?.trim()?.ifBlank { null }
            ?: el.selectFirst(".tick.ltr h4, .film-name")?.text()?.trim()?.ifBlank { null }
            ?: return null

        val img = el.selectFirst("img.film-poster-img")
        val poster = fixUrlNull(
            img?.attr("data-src")?.ifBlank { null } ?: img?.attr("src")
        )

        val rate = el.selectFirst(".tick-rate")?.text()?.trim() ?: ""
        val epCount = EpisodeProgressHelper.parseEpCountFromBadge(rate)
        val tickText = el.select(".tick").text().lowercase()

        val hasBoth = tickText.contains("tm-vs") || tickText.contains("tm - vs")
        val hasSub = hasBoth || href.contains("vietsub", true) || title.contains("vietsub", true) || tickText.contains("vs")
        val hasDub = hasBoth || !hasSub || title.contains("thuyết minh", true) || href.contains("thuyet-minh", true) || tickText.contains("tm")

        return newAnimeSearchResponse(title, href, TvType.Anime) {
            this.posterUrl = poster
            addDubStatus(
                hasDub,
                hasSub,
                if (hasDub) epCount else null,
                if (hasSub) epCount else null
            )
        }
    }

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        val doc = try {
            http.get("$mainUrl${request.data}?page=$page", headers = headers, timeout = 8L).document
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get("$mainUrl${request.data}?page=$page", headers = headers, timeout = 8L).document
        }
        val items = doc.select(".flw-item").mapNotNull { toSearchResponse(it) }
        val hasNext = doc.selectFirst("ul.pagination a[rel=next], .pagination .page-item.active + .page-item a") != null ||
            items.size >= 20
        return newHomePageResponse(request.name, items, hasNext)
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val encoded = URLEncoder.encode(query, "UTF-8")
        val doc = try {
            http.get("$mainUrl/search?keysearch=$encoded", headers = headers, timeout = 8L).document
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get("$mainUrl/search?keysearch=$encoded", headers = headers, timeout = 8L).document
        }
        return doc.select(".flw-item").mapNotNull { toSearchResponse(it) }
    }

    override suspend fun load(url: String): LoadResponse? {
        var targetUrl = normalizeDomainUrl(url)
        val doc = try {
            http.get(targetUrl, headers = headers, timeout = 8L).document
        } catch (e: Exception) {
            ensureDomain(force = true)
            targetUrl = normalizeDomainUrl(url)
            http.get(targetUrl, headers = headers, timeout = 8L).document
        }
        val title = doc.selectFirst("h1.film-name, .film-name")?.text()?.trim() ?: return null
        val img = doc.selectFirst(".anisc-poster img.film-poster-img")
        val poster = fixUrlNull(img?.attr("data-src")?.ifBlank { null } ?: img?.attr("src"))
        val bgStyle = doc.selectFirst(".anis-cover")?.attr("style") ?: ""
        val background = Regex("""url\(['"]?(.*?)['"]?\)""").find(bgStyle)?.groupValues?.getOrNull(1)
            ?.let { fixUrlNull(it) } ?: poster
        val plot = doc.selectFirst(".film-description .text")?.text()?.trim()

        val tags = doc.select(".anisc-info .item-list a, .anisc-info .item a")
            .mapNotNull { it.text().trim().takeIf { t -> t.isNotEmpty() } }
            .distinct()
            .toMutableList()

        var infoDuration: String? = null
        var infoStatus: String? = null
        for (item in doc.select(".anisc-info .item")) {
            val head = item.selectFirst(".item-head")?.text()?.trim()?.lowercase() ?: continue
            val value = item.selectFirst(".name")?.text()?.trim()?.takeIf { it.isNotEmpty() } ?: continue
            when {
                head.contains("thời lượng") -> infoDuration = value
                head.contains("trạng thái") -> infoStatus = value
            }
        }

        val playBtns = doc.select("a.btn-play")
        val watchUrls = playBtns.mapNotNull { fixUrlNull(it.attr("href")) }.distinct()
            .ifEmpty { listOf(targetUrl) }

        val dubMap = LinkedHashMap<Int, Episode>()
        val subMap = LinkedHashMap<Int, Episode>()

        val watchDocs = watchUrls.amap { watchUrl ->
            try {
                if (watchUrl == targetUrl) doc else http.get(watchUrl, headers = headers, timeout = 12L).document
            } catch (_: Exception) {
                null
            }
        }

        for ((idx, watchDoc) in watchDocs.withIndex()) {
            if (watchDoc == null) continue
            val watchUrl = watchUrls[idx]
            cacheWatchDocServers(watchUrl, watchDoc)
            try {
                val isWatchUrlSub = watchUrl.contains("/sever2/", ignoreCase = true) ||
                    watchDoc.select("a.btn-play.active, .btn-play").any { it.text().contains("vietsub", ignoreCase = true) }

                for (epEl in watchDoc.select("#episodes-content a.ep-item")) {
                    val epUrl = fixUrlNull(epEl.attr("href")) ?: continue
                    val epOrderText = epEl.selectFirst(".ssli-order")?.text()?.trim()
                        ?: epEl.attr("title").trim()
                    if (epOrderText.contains("trailer", true) || epUrl.contains("trailer", true)) continue
                    val isSub = epUrl.contains("/sever2/", ignoreCase = true) || isWatchUrlSub
                    val target = if (isSub) subMap else dubMap
                    val epNum = Regex("""\b(\d+)\b""").find(epOrderText)?.groupValues?.getOrNull(1)?.toIntOrNull()
                        ?: (target.size + 1)
                    val epLabel = if (epOrderText.isNotEmpty() && epOrderText.all { it.isDigit() }) {
                        "Tập $epOrderText"
                    } else {
                        epOrderText.ifEmpty { "Tập $epNum" }
                    }

                    if (!target.containsKey(epNum)) {
                        target[epNum] = newEpisode(epUrl) {
                            this.name = epLabel
                            this.episode = epNum
                            this.season = 1
                        }
                    }
                }
            } catch (_: Exception) {
            }
        }

        // Cross-fill missing episodes between Sub and Dub
        // Giúp các phim dài tập có đủ tập 1..N dù người dùng chọn tab Dubbed hay Subbed
        for ((num, ep) in subMap) {
            if (!dubMap.containsKey(num)) {
                dubMap[num] = newEpisode(ep.data) {
                    this.name = "${ep.name} [Vietsub]"
                    this.episode = num
                    this.season = 1
                }
            }
        }
        for ((num, ep) in dubMap) {
            if (!subMap.containsKey(num)) {
                subMap[num] = newEpisode(ep.data) {
                    this.name = "${ep.name} [Thuyết Minh]"
                    this.episode = num
                    this.season = 1
                }
            }
        }

        val dubEpisodes = dubMap.values.sortedBy { it.episode ?: Int.MAX_VALUE }
        val subEpisodes = subMap.values.sortedBy { it.episode ?: Int.MAX_VALUE }
        val actualMaxEp = maxOf(
            dubEpisodes.maxOfOrNull { it.episode ?: 0 } ?: 0,
            subEpisodes.maxOfOrNull { it.episode ?: 0 } ?: 0
        )
        val progress = EpisodeProgressHelper.resolve(
            rawStatus = infoStatus,
            rawCurrentText = infoDuration,
            rawTotal = null,
            actualMaxEp = actualMaxEp,
            isSingleMovie = (dubEpisodes.isEmpty() && subEpisodes.isEmpty())
        )
        progress.shortTag?.let { if (!tags.contains(it)) tags.add(0, it) }

        return newAnimeLoadResponse(title, targetUrl, TvType.Anime) {
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = EpisodeProgressHelper.prependProgressToPlot(plot, progress.progressText)
            this.tags = tags
            this.showStatus = progress.showStatus
            if (dubEpisodes.isNotEmpty()) addEpisodes(DubStatus.Dubbed, dubEpisodes)
            if (subEpisodes.isNotEmpty()) addEpisodes(DubStatus.Subbed, subEpisodes)
            if (dubEpisodes.isEmpty() && subEpisodes.isEmpty()) {
                val fallbackUrl = watchUrls.firstOrNull() ?: targetUrl
                addEpisodes(
                    DubStatus.Subbed,
                    listOf(
                        newEpisode(fallbackUrl) {
                            this.name = "Full"
                            this.episode = 1
                            this.season = 1
                        }
                    )
                )
            }
        }
    }

    private fun decodeBase64Bytes(b64: String): ByteArray {
        return try {
            Base64.decode(b64, Base64.DEFAULT)
        } catch (_: Throwable) {
            java.util.Base64.getDecoder().decode(b64)
        }
    }

    private fun decodeBase64(b64: String): String =
        String(decodeBase64Bytes(b64), Charsets.UTF_8)

    private fun hexToBytes(hex: String): ByteArray {
        val len = hex.length
        val data = ByteArray(len / 2)
        for (i in 0 until len step 2) {
            data[i / 2] =
                ((Character.digit(hex[i], 16) shl 4) + Character.digit(hex[i + 1], 16)).toByte()
        }
        return data
    }

    private fun cleanStreamUrl(raw: String): String {
        return raw.trim()
            .replace("\\/", "/")
            .replace("\\u0026", "&")
            .replace("&amp;", "&")
    }

    private fun qualityFromLabel(label: String): Int {
        return when {
            label.contains("4k", true) || label.contains("2160") -> Qualities.P2160.value
            label.contains("1080") -> Qualities.P1080.value
            label.contains("720") -> Qualities.P720.value
            label.contains("480") -> Qualities.P480.value
            label.contains("360") -> Qualities.P360.value
            label.contains("hd", true) -> Qualities.P720.value
            else -> Qualities.Unknown.value
        }
    }

    private fun getServerPriority(label: String, srcUrl: String): Int {
        val lower = label.lowercase()
        val is4k = lower.contains("4k") || lower.contains("2160")
        val is1080 = lower.contains("1080")
        val isFb = srcUrl.contains("play-fb", true) || srcUrl.contains("fbcdn", true)
        val isTikTok = label.endsWith("-") || srcUrl.contains("tiktok", true)
        val isDrive = label.endsWith("+") || srcUrl.contains("/embed/", true)
        val isStreamc = srcUrl.contains("streamc", true)
        return when {
            is4k && isTikTok -> 100 // 4K TikTok CDN lên đầu
            isFb -> 95               // FB CDN siêu mượt
            is1080 && isTikTok -> 90 // 1080 TikTok CDN
            isDrive -> 85            // Google Drive CDN (+ /embed/)
            isTikTok -> 80
            isStreamc -> 60
            else -> 10               // Defifa / proxy chậm xuống cuối
        }
    }

    private fun classifyServer(
        rawLabel: String,
        srcUrl: String,
        streamUrl: String
    ): Pair<String, Int> {
        val cleanName = rawLabel.removeSuffix("-").trim()
        val isFb = streamUrl.contains("fbcdn.net", ignoreCase = true) ||
            srcUrl.contains("play-fb", ignoreCase = true)
        val isTikTok = rawLabel.endsWith("-") ||
            streamUrl.contains("tiktokcdn.com", ignoreCase = true)
        val isDrive = !isFb && !isTikTok && (
            rawLabel.endsWith("+") ||
                srcUrl.contains("/embed/", ignoreCase = true) ||
                streamUrl.contains("storage=drive", ignoreCase = true)
            )
        val isStreamc = srcUrl.contains("streamc", ignoreCase = true)
        val isDefifa = !isFb && !isTikTok && !isDrive && !isStreamc &&
            srcUrl.contains("streamrpt", ignoreCase = true)

        val serverLabel = when {
            isFb -> {
                val tag = if (cleanName.isNotBlank()) cleanName else "HD"
                "$tag [FB CDN - Siêu Mượt]"
            }
            isTikTok -> "$cleanName [TikTok CDN - Nhanh]"
            isDrive -> "$cleanName [Google Drive - Nhanh]"
            isStreamc -> "$cleanName [StreamC]"
            isDefifa -> "$cleanName [Defifa - Dự phòng]"
            else -> cleanName.ifBlank { "Server" }
        }

        val baseQuality = qualityFromLabel(cleanName)
        val rawQuality = if (baseQuality != Qualities.Unknown.value) {
            baseQuality
        } else {
            when {
                rawLabel.contains("4k", true) || streamUrl.contains("4k", true) -> Qualities.P2160.value
                rawLabel.contains("1080", true) || streamUrl.contains("1080", true) -> Qualities.P1080.value
                rawLabel.contains("720", true) || streamUrl.contains("720", true) -> Qualities.P720.value
                isFb || isTikTok -> Qualities.P1080.value
                else -> Qualities.P720.value
            }
        }
        // Hạ chất lượng định danh của server Defifa chậm để Cloudstream ưu tiên chọn TikTok CDN / FB CDN trước
        val finalQuality = if (isDefifa) minOf(rawQuality, Qualities.P480.value) else rawQuality

        return Pair(serverLabel, finalQuality)
    }

    private suspend fun resolveStreamcEmbed(embedUrl: String): String? {
        val decrypted = try {
            val host = if (embedUrl.contains("/embed.php")) {
                embedUrl.substringBefore("/embed.php")
            } else {
                Regex("""^(https?://[^/]+)""").find(embedUrl)?.groupValues?.getOrNull(1) ?: embedUrl
            }
            val postBody = JSONObject().apply {
                put("action", "bootstrap")
                put("referrer", "$mainUrl/")
                put("frame_origins", JSONArray().put(mainUrl))
                put("request_grant", true)
                put("playlist_format", "hls")
                put("pretty_url", true)
                put("path_chunks", true)
                put("bootstrap_format", "aesgcm-v1")
            }.toString().toRequestBody("application/json".toMediaTypeOrNull())

            val res = http.post(
                embedUrl,
                headers = mapOf(
                    "Accept" to "application/json, */*",
                    "Origin" to host,
                    "User-Agent" to CHROME_UA
                ),
                referer = embedUrl,
                requestBody = postBody,
                timeout = 4L
            ).text

            val envelope = JSONObject(res)
            if (envelope.optString("format") == "aesgcm-v1") {
                val ivHex = envelope.optString("iv")
                val dataB64 = envelope.optString("data")
                if (ivHex.isNotEmpty() && dataB64.isNotEmpty()) {
                    val aad = "stream-bootstrap-v1\n$embedUrl".toByteArray(Charsets.UTF_8)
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
                        ?.optString("playlist")
                        ?.takeIf { it.isNotBlank() }
                } else null
            } else null
        } catch (_: Exception) {
            null
        }
        if (decrypted != null) return decrypted

        return try {
            val resolver = WebViewResolver(
                interceptUrl = Regex("""(?:streamc|m3u8|/eyJ)"""),
                useOkhttp = false,
                timeout = 4_000L
            )
            val intercepted = http.get(embedUrl, referer = "$mainUrl/", interceptor = resolver).url
            intercepted.takeIf { it != embedUrl && (it.contains("/eyJ") || it.contains(".m3u8")) }
        } catch (_: Exception) {
            null
        }
    }

    private fun extractStreamUrlFromHtml(srcUrl: String, html: String): String? {
        Regex("""data-(?:stream-url|stream|url)=["']([^"']+)["']""").find(html)?.groupValues?.getOrNull(1)
            ?.let { raw ->
                val url = cleanStreamUrl(raw)
                if (url.startsWith("http")) return url
            }

        Regex("""data-obf=["']([^"']+)["']""").find(html)?.groupValues?.getOrNull(1)
            ?.let { b64 ->
                try {
                    val json = JSONObject(decodeBase64(b64))
                    val raw = json.optString("pU").ifBlank { json.optString("sU") }
                    val url = cleanStreamUrl(raw)
                    if (url.startsWith("http")) return url
                } catch (_: Exception) {
                }
            }

        Regex("""\b(?:var|let|const)?\s*cccc\s*=\s*["']([^"']+)["']""").find(html)?.groupValues?.getOrNull(1)
            ?.let { raw ->
                val url = cleanStreamUrl(raw)
                if (url.startsWith("http")) return url
            }

        Regex("""\bm3u8Url\s*=\s*[`"']([^`"']+)[`"']""").find(html)?.groupValues?.getOrNull(1)
            ?.let { template ->
                val storage = Regex("""[?&]storage=([^&]+)""").find(srcUrl)?.groupValues?.getOrNull(1)
                    ?: Regex("""urlParams\.get\(['"]storage['"]\)\s*\|\|\s*['"]([^'"]+)['"]""")
                        .find(html)?.groupValues?.getOrNull(1)
                    ?: "drive"
                val url = cleanStreamUrl(template.replace("\$" + "{storage}", storage))
                if (url.startsWith("http")) return url
            }

        Regex("""\b(?:window\.)?streamURL\s*=\s*["']([^"']+)["']""").find(html)?.groupValues?.getOrNull(1)
            ?.let { raw ->
                val url = cleanStreamUrl(raw)
                if (url.startsWith("http")) return url
            }

        Regex("""sources\s*:\s*\[\s*\{\s*["']?file["']?\s*:\s*["'](https?://[^"']+)["']""")
            .find(html)?.groupValues?.getOrNull(1)?.let { raw ->
                return cleanStreamUrl(raw)
            }

        Regex("""["']?(?:file|src|url)["']?\s*:\s*["'](https?://[^"']+\.(?:m3u8|mp4)[^"']*)["']""")
            .find(html)?.groupValues?.getOrNull(1)?.let { raw ->
                return cleanStreamUrl(raw)
            }

        Regex("""["'](https?://[^"'\s]+\.(?:m3u8|mp4)(?:\?[^"'\s]*)?)["']""")
            .find(html)?.groupValues?.getOrNull(1)?.let { raw ->
                return cleanStreamUrl(raw)
            }

        return null
    }

    private suspend fun emitStreamLink(
        callback: (ExtractorLink) -> Unit,
        label: String,
        streamUrl: String,
        referer: String,
        quality: Int,
        isCasting: Boolean,
        prewarm: Boolean = false
    ) {
        val isMp4 = streamUrl.contains(".mp4", ignoreCase = true) &&
            !streamUrl.contains(".m3u8", ignoreCase = true)
        val type = if (isMp4) ExtractorLinkType.VIDEO else ExtractorLinkType.M3U8
        val isFb = streamUrl.contains("fbcdn.net", ignoreCase = true)
        val effectiveReferer = if (isFb) "" else referer
        val reqHeaders = mutableMapOf("User-Agent" to CHROME_UA)
        if (effectiveReferer.isNotBlank()) {
            reqHeaders["Referer"] = effectiveReferer
        }
        val playUrl = if (!isMp4 && !isCasting) {
            HlsStreamProxy.wrapM3u8(streamUrl, reqHeaders, dohClient, prewarm = prewarm)
        } else {
            streamUrl
        }
        val link = newExtractorLink(name, "$name • $label", playUrl, type) {
            this.referer = if (playUrl == streamUrl) effectiveReferer else ""
            this.quality = quality
            this.headers = if (playUrl == streamUrl) reqHeaders else emptyMap()
        }
        synchronized(emitLock) {
            callback(link)
        }
    }

    private data class ResolvedLink(
        val priority: Int,
        val label: String,
        val streamUrl: String,
        val referer: String,
        val quality: Int
    )

    private val emitLock = Any()
    private val linkCache = ConcurrentHashMap<String, Pair<Long, List<ResolvedLink>>>()
    private val watchServersCache = ConcurrentHashMap<String, Pair<Long, List<Pair<String, String>>>>()

    /** Trích xuất danh sách (tên server, srcUrl) đã sắp xếp theo độ ưu tiên từ HTML trang xem phim. */
    private fun parseServerPairs(doc: Document): List<Pair<String, String>> {
        val primaryElements = doc.select(
            "#list_sv a[data-src], #list_sv button[data-src], " +
            ".list-severs a[data-src], a.btn3dsv[data-src]"
        )
        val serverElements = if (primaryElements.isNotEmpty()) {
            primaryElements
        } else {
            doc.select("a[data-src], button[data-src]")
        }
        val imageUrlRegex = Regex("""\.(?:jpe?g|png|webp|gif|svg)(?:\?.*)?$""", RegexOption.IGNORE_CASE)
        return serverElements.mapNotNull { el ->
            val src = fixUrlNull(
                el.attr("data-src").ifBlank { el.attr("data-url") }.ifBlank { el.attr("data-href") }
            )
            if (src.isNullOrBlank() || src == "#" || src.startsWith("javascript:") ||
                src.contains("/storage/", ignoreCase = true) ||
                imageUrlRegex.containsMatchIn(src)
            ) {
                null
            } else {
                Pair(el.text().trim().ifBlank { "Server" }, src)
            }
        }.distinctBy { it.second }
            .sortedByDescending { (rawLabel, srcUrl) -> getServerPriority(rawLabel, srcUrl) }
    }

    private fun cacheWatchDocServers(watchUrl: String, doc: Document) {
        val parsed = parseServerPairs(doc)
        if (parsed.isEmpty()) return
        if (watchServersCache.size >= 60) watchServersCache.clear()
        val entry = System.currentTimeMillis() to parsed
        watchServersCache[watchUrl.trimEnd('/')] = entry
        doc.selectFirst("#episodes-content a.ep-item.active")?.attr("href")
            ?.let { fixUrlNull(it)?.trimEnd('/') }
            ?.takeIf { it.isNotBlank() }
            ?.let { watchServersCache[it] = entry }
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val targetData = normalizeDomainUrl(data)
        val now = System.currentTimeMillis()
        linkCache[targetData]?.let { (ts, cached) ->
            if (now - ts < 15 * 60 * 1000L && cached.isNotEmpty()) {
                for ((idx, link) in cached.withIndex()) {
                    emitStreamLink(callback, link.label, link.streamUrl, link.referer, link.quality, isCasting, prewarm = (idx == 0))
                }
                return true
            }
        }
        var resolvedDataUrl = targetData
        val cachedServers = watchServersCache[targetData.trimEnd('/')]?.let { (ts, list) ->
            if (now - ts < 15 * 60 * 1000L && list.isNotEmpty()) list else null
        }
        val allServers = cachedServers ?: run {
            val doc = try {
                http.get(targetData, headers = headers, timeout = 15L).document
            } catch (e: Exception) {
                ensureDomain(force = true)
                resolvedDataUrl = normalizeDomainUrl(data)
                http.get(resolvedDataUrl, headers = headers, timeout = 15L).document
            }
            parseServerPairs(doc).also { parsed ->
                if (parsed.isNotEmpty()) {
                    if (watchServersCache.size >= 60) watchServersCache.clear()
                    watchServersCache[resolvedDataUrl.trimEnd('/')] = System.currentTimeMillis() to parsed
                }
            }
        }

        // Nếu đã có các server CDN nhanh (TikTok `-`, Google Drive `+`, FB CDN `play-fb`), bỏ qua Defifa chậm
        val fastServers = allServers.filter { (rawLabel, srcUrl) ->
            rawLabel.endsWith("-") ||
                rawLabel.endsWith("+") ||
                srcUrl.contains("/embed/", true) ||
                srcUrl.contains("play-fb", true) ||
                srcUrl.contains("fbcdn", true) ||
                srcUrl.contains("tiktok", true)
        }
        val initialServers = if (fastServers.isNotEmpty()) fastServers else allServers
        val prewarmed = AtomicBoolean(false)
        var (resolvedLinks, anyExternal) = resolveServerBatch(
            initialServers, targetData, isCasting, prewarmed, subtitleCallback, callback
        )
        if ((resolvedLinks.none { it.quality >= Qualities.P1080.value } && !anyExternal && fastServers.isNotEmpty())) {
            val fallbackServers = allServers.filterNot { it in fastServers }
            if (fallbackServers.isNotEmpty()) {
                val fallbackResult = resolveServerBatch(
                    fallbackServers, targetData, isCasting, prewarmed, subtitleCallback, callback
                )
                resolvedLinks = (resolvedLinks + fallbackResult.first).sortedByDescending { it.priority }
                anyExternal = anyExternal || fallbackResult.second
            }
        }

        if (resolvedLinks.isNotEmpty()) {
            if (linkCache.size >= 120) linkCache.clear()
            linkCache[resolvedDataUrl] = now to resolvedLinks
        }
        return resolvedLinks.isNotEmpty() || anyExternal
    }

    private suspend fun resolveServerBatch(
        servers: List<Pair<String, String>>,
        targetData: String,
        isCasting: Boolean,
        prewarmed: AtomicBoolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Pair<List<ResolvedLink>, Boolean> {
        val anyExternal = AtomicBoolean(false)
        val resolvedLinks = servers.amap { (rawLabel, srcUrl) ->
            val prio = getServerPriority(rawLabel, srcUrl)
            try {
                // 1. Kiểm tra các dịch vụ embed phổ biến mà CloudStream có extractor sẵn
                if (srcUrl.contains("dailymotion.com", ignoreCase = true) ||
                    srcUrl.contains("dai.ly", ignoreCase = true) ||
                    srcUrl.contains("youtube.com", ignoreCase = true) ||
                    srcUrl.contains("youtu.be", ignoreCase = true) ||
                    srcUrl.contains("ok.ru", ignoreCase = true) ||
                    srcUrl.contains("vk.com", ignoreCase = true)
                ) {
                    if (loadExtractor(srcUrl, "$mainUrl/", subtitleCallback, callback)) {
                        anyExternal.set(true)
                    }
                    return@amap null
                }

                // 2. StreamC host (AES-GCM hoặc WebView intercept)
                val resolved: ResolvedLink? = when {
                    srcUrl.contains("streamc", ignoreCase = true) -> {
                        resolveStreamcEmbed(srcUrl)?.let { streamUrl ->
                            val (label, quality) = classifyServer(rawLabel, srcUrl, streamUrl)
                            ResolvedLink(prio, label, streamUrl, srcUrl, quality)
                        }
                    }
                    // 3. Nếu là file mp4 trực tiếp (không shortcut .m3u8 vì một số embed như streamrpt1 dùng đuôi .m3u8 nhưng trả HTML)
                    srcUrl.contains(".mp4", ignoreCase = true) && !srcUrl.contains("streamrpt", ignoreCase = true) -> {
                        val (label, quality) = classifyServer(rawLabel, srcUrl, srcUrl)
                        ResolvedLink(prio, label, srcUrl, "$mainUrl/", quality)
                    }
                    else -> {
                        // 4. Fetch trang embed / server để giải mã link
                        val resText = http.get(srcUrl, referer = "$mainUrl/", headers = headers, timeout = 6L).text
                        if (resText.trimStart().startsWith("#EXTM3U")) {
                            val (label, quality) = classifyServer(rawLabel, srcUrl, srcUrl)
                            ResolvedLink(prio, label, srcUrl, "$mainUrl/", quality)
                        } else {
                            extractStreamUrlFromHtml(srcUrl, resText)?.let { extracted ->
                                val (label, quality) = classifyServer(rawLabel, srcUrl, extracted)
                                ResolvedLink(prio, label, extracted, srcUrl, quality)
                            }
                        }
                    }
                }

                if (resolved != null) {
                    val isTikTok = rawLabel.endsWith("-") ||
                        resolved.streamUrl.contains("tiktok", ignoreCase = true) ||
                        resolved.label.contains("TikTok CDN", ignoreCase = true)
                    if (isTikTok && !resolved.streamUrl.contains(".mp4", ignoreCase = true) &&
                        !isTikTokStreamHealthy(resolved.streamUrl, resolved.referer)
                    ) {
                        return@amap null
                    }
                    emitStreamLink(
                        callback,
                        resolved.label,
                        resolved.streamUrl,
                        resolved.referer,
                        resolved.quality,
                        isCasting,
                        prewarm = prewarmed.compareAndSet(false, true)
                    )
                    return@amap resolved
                }

                if (loadExtractor(srcUrl, targetData, subtitleCallback, callback)) {
                    anyExternal.set(true)
                }
                null
            } catch (_: Exception) {
                null
            }
        }.filterNotNull().sortedByDescending { it.priority }
        return resolvedLinks to anyExternal.get()
    }

    /** Kiểm tra nhanh phân đoạn đầu của playlist TikTok CDN để loại link bị 404 hoặc ảnh giả 120B. */
    private suspend fun isTikTokStreamHealthy(streamUrl: String, referer: String): Boolean {
        val plText = try {
            http.get(streamUrl, referer = referer, headers = headers, timeout = 4L).text
        } catch (_: Exception) {
            return true
        }
        if (!plText.contains("#EXTM3U")) return false
        if (plText.contains("#EXT-X-STREAM-INF")) return true

        val base = streamUrl.toHttpUrlOrNull()
        val segs = plText.lineSequence()
            .map { it.trim() }
            .filter { it.isNotEmpty() && !it.startsWith("#") }
            .map { raw ->
                if (raw.startsWith("http", ignoreCase = true)) raw else (base?.resolve(raw)?.toString() ?: raw)
            }
            .toList()
        if (segs.isEmpty()) return false

        val checkIndices = if (segs.size > 2) listOf(0, 2) else listOf(0)
        return withContext(Dispatchers.IO) {
            for (idx in checkIndices) {
                try {
                    val req = Request.Builder()
                        .url(segs[idx])
                        .header("User-Agent", CHROME_UA)
                        .header("Range", "bytes=0-15")
                        .build()
                    probeClient.newCall(req).execute().use { resp ->
                        if (!resp.isSuccessful) return@withContext false
                        val totalLen = resp.header("Content-Range")
                            ?.substringAfter('/')
                            ?.trim()
                            ?.toLongOrNull()
                            ?: resp.header("Content-Length")?.trim()?.toLongOrNull()
                            ?: -1L
                        if (totalLen in 0..1024L) return@withContext false
                    }
                } catch (_: Exception) {
                }
            }
            true
        }
    }
}
