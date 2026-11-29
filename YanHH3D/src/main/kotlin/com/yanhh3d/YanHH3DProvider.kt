package com.yanhh3d

import android.util.Base64
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.network.WebViewResolver
import com.lagradost.cloudstream3.utils.*
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONArray
import org.json.JSONObject
import org.jsoup.nodes.Element
import java.net.URLEncoder
import java.security.MessageDigest
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

class YanHH3DProvider : MainAPI() {

    companion object {
        private const val CHROME_UA =
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    }

    override var mainUrl = "https://yanhh3d.now"
    override var name = "YanHH3D"
    override var lang = "vi"
    override val hasMainPage = true
    override val supportedTypes = setOf(TvType.Anime, TvType.Movie, TvType.TvSeries)

    private val domainConfigUrl =
        "https://raw.githubusercontent.com/alexwilon337-del/KhoPhimCS31/master/domains.json"
    private val domainConfigKey = "yanhh3d"
    private var lastDomainCheck = 0L

    private suspend fun ensureDomain() {
        val now = System.currentTimeMillis()
        if (lastDomainCheck != 0L && now - lastDomainCheck < 10 * 60 * 1000L) return
        try {
            val cfg = app.get("$domainConfigUrl?t=$now", timeout = 10L)
                .parsedSafe<Map<String, String>>()
            val d = cfg?.get(domainConfigKey)?.trim()?.trimEnd('/')
            if (!d.isNullOrBlank() && d.startsWith("http")) {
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
        ensureDomain()
        val doc = app.get("$mainUrl${request.data}?page=$page", headers = headers).document
        val items = doc.select(".flw-item").mapNotNull { toSearchResponse(it) }
        val hasNext = doc.selectFirst("ul.pagination a[rel=next], .pagination .page-item.active + .page-item a") != null ||
            items.size >= 20
        return newHomePageResponse(request.name, items, hasNext)
    }

    override suspend fun search(query: String): List<SearchResponse> {
        ensureDomain()
        val encoded = URLEncoder.encode(query, "UTF-8")
        val doc = app.get("$mainUrl/search?keysearch=$encoded", headers = headers).document
        return doc.select(".flw-item").mapNotNull { toSearchResponse(it) }
    }

    override suspend fun load(url: String): LoadResponse? {
        ensureDomain()
        val doc = app.get(url, headers = headers).document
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
        val firstWatchUrl = fixUrlNull(playBtns.firstOrNull()?.attr("href"))

        val dubMap = LinkedHashMap<Int, Episode>()
        val subMap = LinkedHashMap<Int, Episode>()

        if (firstWatchUrl != null) {
            val watchDoc = app.get(firstWatchUrl, headers = headers).document
            val singleSubOnly = playBtns.size == 1 &&
                playBtns.first()?.text()?.contains("vietsub", ignoreCase = true) == true

            for (epEl in watchDoc.select("#episodes-content a.ep-item")) {
                val epUrl = fixUrlNull(epEl.attr("href")) ?: continue
                val epOrderText = epEl.selectFirst(".ssli-order")?.text()?.trim()
                    ?: epEl.attr("title").trim()
                val isSub = epUrl.contains("/sever2/", ignoreCase = true) || singleSubOnly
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
        }

        val dubEpisodes = dubMap.values.sortedBy { it.episode ?: Int.MAX_VALUE }
        val subEpisodes = subMap.values.sortedBy { it.episode ?: Int.MAX_VALUE }

        return newAnimeLoadResponse(title, url, TvType.Anime) {
            this.posterUrl = poster
            this.backgroundPosterUrl = background
            this.plot = plot
            this.tags = tags
            if (dubEpisodes.isNotEmpty()) addEpisodes(DubStatus.Dubbed, dubEpisodes)
            if (subEpisodes.isNotEmpty()) addEpisodes(DubStatus.Subbed, subEpisodes)
            if (dubEpisodes.isEmpty() && subEpisodes.isEmpty() && firstWatchUrl != null) {
                addEpisodes(
                    DubStatus.Subbed,
                    listOf(
                        newEpisode(firstWatchUrl) {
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
            label.contains("hd", true) -> Qualities.P720.value
            else -> Qualities.Unknown.value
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
        val isStreamc = srcUrl.contains("streamc.xyz", ignoreCase = true)

        return when {
            isFb -> {
                val tag = if (cleanName.isNotBlank()) cleanName else "HD"
                Pair("$tag [FB CDN - Siêu Mượt]", Qualities.P1080.value)
            }
            isTikTok -> {
                val baseQuality = qualityFromLabel(cleanName)
                Pair("$cleanName [TikTok CDN - Nhanh]", baseQuality)
            }
            isStreamc -> {
                val baseQuality = qualityFromLabel(cleanName)
                Pair("$cleanName [StreamC]", baseQuality)
            }
            else -> {
                val downgradedQuality = when {
                    cleanName.contains("4k", true) || cleanName.contains("2160") -> Qualities.P480.value
                    cleanName.contains("1080") -> Qualities.P360.value
                    else -> Qualities.Unknown.value
                }
                Pair("$cleanName [Dự Phòng - Chậm/Lag]", downgradedQuality)
            }
        }
    }

    private suspend fun resolveStreamcEmbed(embedUrl: String): String? {
        val decrypted = try {
            val host = embedUrl.substringBefore("/embed.php")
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

            val res = app.post(
                embedUrl,
                headers = mapOf(
                    "Accept" to "application/json, */*",
                    "Origin" to host,
                    "User-Agent" to CHROME_UA
                ),
                referer = embedUrl,
                requestBody = postBody,
                timeout = 10L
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
                interceptUrl = Regex("""streamc\.xyz/eyJ|\.m3u8"""),
                useOkhttp = false,
                timeout = 15_000L
            )
            val intercepted = app.get(embedUrl, referer = "$mainUrl/", interceptor = resolver).url
            intercepted.takeIf { it != embedUrl && (it.contains("/eyJ") || it.contains(".m3u8")) }
        } catch (_: Exception) {
            null
        }
    }

    private fun extractStreamUrlFromHtml(srcUrl: String, html: String): String? {
        Regex("""data-stream-url=["']([^"']+)["']""").find(html)?.groupValues?.getOrNull(1)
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

        Regex("""\bvar\s+cccc\s*=\s*["']([^"']+)["']""").find(html)?.groupValues?.getOrNull(1)
            ?.let { raw ->
                val url = cleanStreamUrl(raw)
                if (url.startsWith("http")) return url
            }

        Regex("""\bm3u8Url\s*=\s*`([^`]+)`""").find(html)?.groupValues?.getOrNull(1)
            ?.let { template ->
                val storage = Regex("""[?&]storage=([^&]+)""").find(srcUrl)?.groupValues?.getOrNull(1)
                    ?: Regex("""urlParams\.get\(['"]storage['"]\)\s*\|\|\s*['"]([^'"]+)['"]""")
                        .find(html)?.groupValues?.getOrNull(1)
                    ?: "drive"
                val url = cleanStreamUrl(template.replace("\$" + "{storage}", storage))
                if (url.startsWith("http")) return url
            }

        Regex("""sources\s*:\s*\[\s*\{\s*["']?file["']?\s*:\s*["'](https?://[^"']+)["']""")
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

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        ensureDomain()
        val doc = app.get(data, headers = headers).document
        val servers = doc.select("#list_sv a[data-src]")
        val results = servers.amap { sv ->
            val rawLabel = sv.text().trim().ifBlank { "Server" }
            val srcUrl = fixUrlNull(sv.attr("data-src")) ?: return@amap false

            try {
                if (srcUrl.contains("streamc.xyz", ignoreCase = true)) {
                    val streamUrl = resolveStreamcEmbed(srcUrl) ?: return@amap false
                    val (label, quality) = classifyServer(rawLabel, srcUrl, streamUrl)
                    emitStreamLink(callback, label, streamUrl, srcUrl, quality)
                    return@amap true
                }

                val resText = app.get(srcUrl, referer = "$mainUrl/", headers = headers, timeout = 10L).text
                if (resText.trimStart().startsWith("#EXTM3U")) {
                    val (label, quality) = classifyServer(rawLabel, srcUrl, srcUrl)
                    emitStreamLink(callback, label, srcUrl, "$mainUrl/", quality)
                    return@amap true
                }

                val extracted = extractStreamUrlFromHtml(srcUrl, resText)
                if (extracted != null) {
                    val (label, quality) = classifyServer(rawLabel, srcUrl, extracted)
                    emitStreamLink(callback, label, extracted, srcUrl, quality)
                    return@amap true
                }

                loadExtractor(srcUrl, data, subtitleCallback, callback)
            } catch (_: Exception) {
                false
            }
        }
        return results.any { it }
    }
}
