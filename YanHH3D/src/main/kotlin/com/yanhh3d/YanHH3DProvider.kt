package com.yanhh3d

import android.util.Base64
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.network.WebViewResolver
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import okhttp3.Dns
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import org.jsoup.nodes.Element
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

    private val noRedirectClient: OkHttpClient by lazy {
        dohClient.newBuilder()
            .followRedirects(false)
            .followSslRedirects(false)
            .connectTimeout(3, TimeUnit.SECONDS)
            .readTimeout(3, TimeUnit.SECONDS)
            .build()
    }

    private val dohClient: OkHttpClient by lazy {
        app.baseClient.newBuilder()
            .dns(dohDns)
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
        if (!force) {
            if (lastDomainCheck == 0L) lastDomainCheck = now
            return
        }
        if (now - lastDomainCheck < 60 * 1000L) return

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
            lastDomainCheck = now
            return
        }

        // 2. Fallback sang domains.json trên GitHub
        try {
            val cfg = http.get("$domainConfigUrl?t=$now", timeout = 10L)
                .parsedSafe<Map<String, String>>()
            val d = extractOrigin(cfg?.get(domainConfigKey))
            if (!d.isNullOrBlank()) {
                mainUrl = d
                lastDomainCheck = now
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
        val epCount = Regex("\\d+").find(rate)?.value?.toIntOrNull()

        val hasSub = href.contains("vietsub", true) || title.contains("vietsub", true)
        val hasDub = !hasSub || title.contains("thuyết minh", true) || href.contains("thuyet-minh", true)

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

        val playBtns = doc.select("a.btn-play")
        val watchUrls = playBtns.mapNotNull { fixUrlNull(it.attr("href")) }.distinct()
            .ifEmpty { listOf(targetUrl) }

        val dubMap = LinkedHashMap<Int, Episode>()
        val subMap = LinkedHashMap<Int, Episode>()

        for (watchUrl in watchUrls) {
            try {
                val watchDoc = if (watchUrl == targetUrl) doc else http.get(watchUrl, headers = headers, timeout = 5L).document
                val isWatchUrlSub = watchUrl.contains("/sever2/", ignoreCase = true) ||
                    watchDoc.select("a.btn-play.active, .btn-play").any { it.text().contains("vietsub", ignoreCase = true) }

                for (epEl in watchDoc.select("#episodes-content a.ep-item")) {
                    val epUrl = fixUrlNull(epEl.attr("href")) ?: continue
                    val epOrderText = epEl.selectFirst(".ssli-order")?.text()?.trim()
                        ?: epEl.attr("title").trim()
                    val isSub = epUrl.contains("/sever2/", ignoreCase = true) || isWatchUrlSub
                    val target = if (isSub) subMap else dubMap
                    val epNum = Regex("\\d+").find(epOrderText)?.value?.toIntOrNull()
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
                }
            }
        }
        for ((num, ep) in dubMap) {
            if (!subMap.containsKey(num)) {
                subMap[num] = newEpisode(ep.data) {
                    this.name = "${ep.name} [Thuyết Minh]"
                    this.episode = num
                }
            }
        }

        val dubEpisodes = dubMap.values.sortedBy { it.episode ?: Int.MAX_VALUE }
        val subEpisodes = subMap.values.sortedBy { it.episode ?: Int.MAX_VALUE }

        return newAnimeLoadResponse(title, targetUrl, TvType.Anime) {
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = plot
            this.tags = tags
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
        val isStreamc = srcUrl.contains("streamc", true)
        return when {
            is4k && isTikTok -> 100 // 4K TikTok CDN lên đầu
            isFb -> 95               // FB CDN siêu mượt
            is1080 && isTikTok -> 90 // 1080 TikTok CDN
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
        val isStreamc = srcUrl.contains("streamc", ignoreCase = true)
        val isDefifa = !isFb && !isTikTok && !isStreamc && srcUrl.contains("streamrpt", ignoreCase = true)

        val serverLabel = when {
            isFb -> {
                val tag = if (cleanName.isNotBlank()) cleanName else "HD"
                "$tag [FB CDN - Siêu Mượt]"
            }
            isTikTok -> "$cleanName [TikTok CDN - Nhanh]"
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
        quality: Int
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
        callback(
            newExtractorLink(name, "$name • $label", streamUrl, type) {
                this.referer = effectiveReferer
                this.quality = quality
                this.headers = reqHeaders
            }
        )
    }

    private data class ResolvedLink(
        val priority: Int,
        val label: String,
        val streamUrl: String,
        val referer: String,
        val quality: Int
    )

    private val linkCache = ConcurrentHashMap<String, Pair<Long, List<ResolvedLink>>>()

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
                for (link in cached) {
                    emitStreamLink(callback, link.label, link.streamUrl, link.referer, link.quality)
                }
                return true
            }
        }
        val doc = try {
            http.get(targetData, headers = headers, timeout = 8L).document
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get(normalizeDomainUrl(data), headers = headers, timeout = 8L).document
        }
        val serverElements = doc.select(
            "#list_sv a[data-src], #list_sv button[data-src], " +
            ".list-severs a[data-src], a.btn3dsv[data-src], " +
            "a[data-src], button[data-src]"
        )
        val allServers = serverElements.mapNotNull { el ->
            val src = fixUrlNull(
                el.attr("data-src").ifBlank { el.attr("data-url") }.ifBlank { el.attr("data-href") }
            )
            if (src.isNullOrBlank() || src == "#" || src.startsWith("javascript:")) null
            else Pair(el.text().trim().ifBlank { "Server" }, src)
        }.distinctBy { it.second }
        .sortedByDescending { (rawLabel, srcUrl) -> getServerPriority(rawLabel, srcUrl) }

        // Nếu đã có các server CDN nhanh (TikTok CDN `-` hoặc FB CDN `play-fb`), bỏ qua server chậm để mở phim tức thì
        val fastServers = allServers.filter { (rawLabel, srcUrl) ->
            rawLabel.endsWith("-") ||
                srcUrl.contains("play-fb", true) ||
                srcUrl.contains("fbcdn", true) ||
                srcUrl.contains("tiktok", true)
        }
        val initialServers = if (fastServers.isNotEmpty()) fastServers else allServers
        var (resolvedLinks, anyExternal) = resolveServerBatch(
            initialServers, targetData, subtitleCallback, callback
        )
        if (resolvedLinks.isEmpty() && !anyExternal && fastServers.isNotEmpty()) {
            val fallbackServers = allServers.filterNot { it in fastServers }
            if (fallbackServers.isNotEmpty()) {
                val fallbackResult = resolveServerBatch(
                    fallbackServers, targetData, subtitleCallback, callback
                )
                resolvedLinks = fallbackResult.first
                anyExternal = fallbackResult.second
            }
        }

        if (resolvedLinks.isNotEmpty()) {
            linkCache[targetData] = now to resolvedLinks
        }
        for (link in resolvedLinks) {
            emitStreamLink(callback, link.label, link.streamUrl, link.referer, link.quality)
        }
        return resolvedLinks.isNotEmpty() || anyExternal
    }

    private suspend fun resolveServerBatch(
        servers: List<Pair<String, String>>,
        targetData: String,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Pair<List<ResolvedLink>, Boolean> {
        val anyExternal = java.util.concurrent.atomic.AtomicBoolean(false)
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
                if (srcUrl.contains("streamc", ignoreCase = true)) {
                    val streamUrl = resolveStreamcEmbed(srcUrl)
                    if (streamUrl != null) {
                        val (label, quality) = classifyServer(rawLabel, srcUrl, streamUrl)
                        return@amap ResolvedLink(prio, label, streamUrl, srcUrl, quality)
                    }
                }

                // 3. Nếu là file mp4 trực tiếp (không shortcut .m3u8 vì một số embed như streamrpt1 dùng đuôi .m3u8 nhưng trả HTML)
                if (srcUrl.contains(".mp4", ignoreCase = true) && !srcUrl.contains("streamrpt", ignoreCase = true)) {
                    val (label, quality) = classifyServer(rawLabel, srcUrl, srcUrl)
                    return@amap ResolvedLink(prio, label, srcUrl, "$mainUrl/", quality)
                }

                // 4. Fetch trang embed / server để giải mã link (timeout 4s để tổng thời gian mở phim ~3-4s)
                val resText = http.get(srcUrl, referer = "$mainUrl/", headers = headers, timeout = 4L).text
                if (resText.trimStart().startsWith("#EXTM3U")) {
                    val (label, quality) = classifyServer(rawLabel, srcUrl, srcUrl)
                    return@amap ResolvedLink(prio, label, srcUrl, "$mainUrl/", quality)
                }

                val extracted = extractStreamUrlFromHtml(srcUrl, resText)
                if (extracted != null) {
                    val (label, quality) = classifyServer(rawLabel, srcUrl, extracted)
                    return@amap ResolvedLink(prio, label, extracted, srcUrl, quality)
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
}
