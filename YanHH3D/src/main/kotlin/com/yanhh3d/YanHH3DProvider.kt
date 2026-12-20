package com.yanhh3d

import com.khophim.common.CHROME_UA
import com.khophim.common.DohDns
import com.khophim.common.DomainUpdater
import com.khophim.common.EpisodeProgressHelper
import com.khophim.common.HlsStreamProxy
import com.khophim.common.PageDeduplicator
import com.khophim.common.StreamcDecryptor
import com.khophim.common.is4kHint
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withContext
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONObject
import org.jsoup.nodes.Document
import org.jsoup.nodes.Element
import java.net.URLEncoder
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class YanHH3DProvider : MainAPI() {

    override var mainUrl = "https://yanhh3d.you"
    override var name = "YanHH3D"
    override var lang = "vi"
    override val hasMainPage = true
    override val supportedTypes = setOf(TvType.Anime, TvType.Movie, TvType.TvSeries)

    private val domainUpdater = DomainUpdater("yanhh3d", shortLinkUrl = "https://bit.ly/yanhh3d")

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
            .connectTimeout(2, TimeUnit.SECONDS)
            .readTimeout(2, TimeUnit.SECONDS)
            .callTimeout(3, TimeUnit.SECONDS)
            .build()
    }

    private val http: Requests by lazy {
        Requests(dohClient)
    }

    private fun normalizeDomainUrl(url: String): String {
        return url.replace(
            Regex("""^https?://(?:www\.)?yanhh[^/]*\.[^/]+""", RegexOption.IGNORE_CASE),
            mainUrl
        )
    }

    private suspend fun ensureDomain(force: Boolean = false) =
        domainUpdater.ensure(http, force, noRedirectClient) { mainUrl = it }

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
        val rawItems = doc.select(".flw-item").mapNotNull { toSearchResponse(it) }
        val hasMore = doc.selectFirst("ul.pagination a[rel=next], .pagination .page-item.active + .page-item a") != null ||
            rawItems.size >= 20
        val items = PageDeduplicator.dedupePage("yanhh3d|${request.data}", page, rawItems)
        return newHomePageResponse(request.name, items, hasMore && items.isNotEmpty())
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val encoded = URLEncoder.encode(query, "UTF-8")
        val doc = try {
            http.get("$mainUrl/search?keysearch=$encoded", headers = headers, timeout = 8L).document
        } catch (e: Exception) {
            ensureDomain(force = true)
            http.get("$mainUrl/search?keysearch=$encoded", headers = headers, timeout = 8L).document
        }
        return PageDeduplicator.dedupeList(doc.select(".flw-item").mapNotNull { toSearchResponse(it) })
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
                if (watchUrl == targetUrl) doc else http.get(watchUrl, headers = headers, timeout = 15L).document
            } catch (_: Exception) {
                null
            }
        }

        val trailerOnlyUrls = HashSet<String>()
        for ((idx, watchDoc) in watchDocs.withIndex()) {
            if (watchDoc == null) continue
            val watchUrl = watchUrls[idx]
            val parsedServers = cacheWatchDocServers(watchUrl, watchDoc)
            if (hasOnlyTrailerServers(parsedServers)) {
                trailerOnlyUrls.add(watchUrl.trimEnd('/'))
                watchDoc.selectFirst("#episodes-content a.ep-item.active")?.attr("href")
                    ?.let { fixUrlNull(it)?.trimEnd('/') }
                    ?.takeIf { it.isNotBlank() }
                    ?.let { trailerOnlyUrls.add(it) }
            }
        }

        for ((idx, watchDoc) in watchDocs.withIndex()) {
            if (watchDoc == null) continue
            val watchUrl = watchUrls[idx]
            try {
                val isWatchUrlSub = watchUrl.contains("/sever2/", ignoreCase = true) ||
                    watchDoc.select("a.btn-play.active").any { it.text().contains("vietsub", ignoreCase = true) }

                for (epEl in watchDoc.select("#episodes-content a.ep-item")) {
                    val epUrl = fixUrlNull(epEl.attr("href")) ?: continue
                    if (trailerOnlyUrls.contains(epUrl.trimEnd('/'))) continue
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

    private fun decodeBase64(b64: String): String =
        String(StreamcDecryptor.decodeBase64Bytes(b64), Charsets.UTF_8)

    private fun cleanStreamUrl(raw: String): String {
        return raw.trim()
            .replace("\\/", "/")
            .replace("\\u0026", "&")
            .replace("&amp;", "&")
    }

    private fun qualityFromLabel(label: String): Int {
        return when {
            is4kHint(label) -> Qualities.P2160.value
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
        val is4k = is4kHint(label)
        val is1080 = lower.contains("1080")
        val is720 = lower.contains("720")
        val qualBonus = when {
            is4k -> 3
            is1080 -> 2
            is720 -> 1
            else -> 0
        }
        val isFb = srcUrl.contains("play-fb", true) || srcUrl.contains("fbcdn", true)
        val isTikTok = label.endsWith("-") || srcUrl.contains("tiktok", true)
        val isDrive = label.endsWith("+") || srcUrl.contains("/embed/", true)
        val isStreamc = srcUrl.contains("streamc", true)
        val cdnScore = when {
            isFb -> 50
            isTikTok -> 45
            isDrive -> 40
            isStreamc -> 25
            else -> 10 // Defifa / mirror dự phòng
        }
        // Luôn xếp toàn bộ server 4K lên trên 1080p/HD/720p, trong cùng độ phân giải ưu tiên CDN nhanh hơn
        return (if (is4k) 100 else 0) + cdnScore + qualBonus
    }

    private fun isTrailerServer(rawLabel: String, srcUrl: String): Boolean {
        return rawLabel.contains("trailer", ignoreCase = true) ||
            srcUrl.contains("facebook.com/plugins/video.php", ignoreCase = true) ||
            srcUrl.contains("facebook.com/reel", ignoreCase = true)
    }

    private fun hasOnlyTrailerServers(servers: List<Pair<String, String>>): Boolean {
        return servers.isNotEmpty() && servers.all { (label, src) -> isTrailerServer(label, src) }
    }

    private fun baseTierKey(rawLabel: String): String {
        return rawLabel.removeSuffix("-").removeSuffix("+").trim().lowercase()
    }

    private fun classifyServer(
        rawLabel: String,
        srcUrl: String,
        streamUrl: String,
        hasFastAlternative: Boolean = true,
        hasHybridMirror: Boolean = false
    ): Pair<String, Int> {
        val cleanName = rawLabel.removeSuffix("-").removeSuffix("+").trim()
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
            isTikTok -> if (hasHybridMirror) "$cleanName [TikTok + Dự phòng]" else "$cleanName [TikTok CDN - Nhanh]"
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
                is4kHint(rawLabel, streamUrl) -> Qualities.P2160.value
                rawLabel.contains("1080", true) || streamUrl.contains("1080", true) -> Qualities.P1080.value
                rawLabel.contains("720", true) || streamUrl.contains("720", true) -> Qualities.P720.value
                isFb || isTikTok -> Qualities.P1080.value
                else -> Qualities.P720.value
            }
        }
        // Giữ nguyên P2160 cho 4K để player luôn ưu tiên 4K; chỉ hạ cấp Defifa thường khi đã có CDN nhanh hơn
        val is4kQuality = rawQuality >= Qualities.P2160.value
        val finalQuality = if (isDefifa && hasFastAlternative && !is4kQuality) minOf(rawQuality, Qualities.P480.value) else rawQuality

        return Pair(serverLabel, finalQuality)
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
        prewarm: Boolean = false,
        prefetchedPlaylist: String? = null,
        fallbackUrl: String? = null,
        fallbackReferer: String = "",
        prefetchedFallbackPlaylist: String? = null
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
        val fbHeaders = if (!fallbackUrl.isNullOrBlank()) {
            mutableMapOf("User-Agent" to CHROME_UA).apply {
                if (fallbackReferer.isNotBlank()) put("Referer", fallbackReferer)
            }
        } else null

        val playUrl = if (!isMp4 && !isCasting) {
            HlsStreamProxy.wrapM3u8(
                upstreamUrl = streamUrl,
                headers = reqHeaders,
                baseClient = dohClient,
                prewarm = prewarm,
                prefetchedPlaylist = prefetchedPlaylist,
                fallbackUrl = fallbackUrl,
                fallbackHeaders = fbHeaders,
                prefetchedFallbackPlaylist = prefetchedFallbackPlaylist
            )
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
        val rawLabel: String,
        val srcUrl: String,
        val label: String,
        val streamUrl: String,
        val referer: String,
        val quality: Int,
        val prefetchedPlaylist: String? = null,
        val fallbackUrl: String? = null,
        val fallbackReferer: String = "",
        val prefetchedFallbackPlaylist: String? = null,
        val isDefifa: Boolean = false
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
        val parsed = serverElements.mapNotNull { el ->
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
        }.sortedByDescending { (rawLabel, srcUrl) -> getServerPriority(rawLabel, srcUrl) }
            .distinctBy { it.second }
        val nonTrailer = parsed.filterNot { (label, src) -> isTrailerServer(label, src) }
        return nonTrailer.ifEmpty { parsed }
    }

    private fun cacheWatchDocServers(watchUrl: String, doc: Document): List<Pair<String, String>> {
        val parsed = parseServerPairs(doc)
        if (parsed.isEmpty()) return parsed
        if (watchServersCache.size >= 60) watchServersCache.clear()
        val entry = System.currentTimeMillis() to parsed
        watchServersCache[watchUrl.trimEnd('/')] = entry
        doc.selectFirst("#episodes-content a.ep-item.active")?.attr("href")
            ?.let { fixUrlNull(it)?.trimEnd('/') }
            ?.takeIf { it.isNotBlank() }
            ?.let { watchServersCache[it] = entry }
        return parsed
    }

    private fun isFastServerPair(rawLabel: String, srcUrl: String): Boolean {
        return rawLabel.endsWith("-") ||
            rawLabel.endsWith("+") ||
            srcUrl.contains("/embed/", true) ||
            srcUrl.contains("play-fb", true) ||
            srcUrl.contains("fbcdn", true) ||
            srcUrl.contains("tiktok", true) ||
            srcUrl.contains("streamc", true)
    }

    private fun isExternalExtractorUrl(srcUrl: String): Boolean {
        return srcUrl.contains("dailymotion.com", ignoreCase = true) ||
            srcUrl.contains("dai.ly", ignoreCase = true) ||
            srcUrl.contains("youtube.com", ignoreCase = true) ||
            srcUrl.contains("youtu.be", ignoreCase = true) ||
            srcUrl.contains("ok.ru", ignoreCase = true) ||
            srcUrl.contains("vk.com", ignoreCase = true)
    }

    private suspend fun resolveSingleServerUrl(
        rawLabel: String,
        srcUrl: String
    ): Pair<String, String>? {
        return when {
            srcUrl.contains("streamc", ignoreCase = true) -> {
                StreamcDecryptor.resolve(http, srcUrl, mainUrl)?.let { it to srcUrl }
            }
            srcUrl.contains(".mp4", ignoreCase = true) && !srcUrl.contains("streamrpt", ignoreCase = true) -> {
                srcUrl to "$mainUrl/"
            }
            else -> {
                var resText = ""
                for (attempt in 0 until 2) {
                    try {
                        resText = http.get(srcUrl, referer = "$mainUrl/", headers = headers, timeout = 7L).text
                        if (resText.isNotBlank()) break
                    } catch (e: Exception) {
                        if (attempt == 1) throw e
                    }
                    kotlinx.coroutines.delay(200L)
                }
                if (resText.trimStart().startsWith("#EXTM3U")) {
                    srcUrl to "$mainUrl/"
                } else {
                    extractStreamUrlFromHtml(srcUrl, resText)?.let { it to srcUrl }
                }
            }
        }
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
                var prewarmedM3u8 = false
                for (link in cached) {
                    val isM3u8 = !link.streamUrl.contains(".mp4", ignoreCase = true) ||
                        link.streamUrl.contains(".m3u8", ignoreCase = true)
                    val prewarm = isM3u8 && !prewarmedM3u8
                    if (prewarm) prewarmedM3u8 = true
                    emitStreamLink(
                        callback = callback,
                        label = link.label,
                        streamUrl = link.streamUrl,
                        referer = link.referer,
                        quality = link.quality,
                        isCasting = isCasting,
                        prewarm = prewarm,
                        fallbackUrl = link.fallbackUrl,
                        fallbackReferer = link.fallbackReferer,
                        prefetchedFallbackPlaylist = link.prefetchedFallbackPlaylist
                    )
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

        if (allServers.isEmpty()) return false
        val workingServers = allServers.filterNot { isTrailerServer(it.first, it.second) }
            .ifEmpty { allServers }

        // Tập hợp các nhãn TikTok CDN (đuôi `-`) để ghép đôi mirror Defifa cùng độ phân giải (ví dụ `4K-` + `4K`)
        val tikTokTiers = workingServers.mapNotNull { (rawLabel, srcUrl) ->
            if (rawLabel.endsWith("-") || srcUrl.contains("tiktok", ignoreCase = true)) {
                baseTierKey(rawLabel)
            } else {
                null
            }
        }.toHashSet()

        val fastAndPairedServers = workingServers.filter { (rawLabel, srcUrl) ->
            isFastServerPair(rawLabel, srcUrl) ||
                baseTierKey(rawLabel) in tikTokTiers ||
                is4kHint(rawLabel)
        }.ifEmpty { workingServers }

        val anyExternal = AtomicBoolean(false)
        data class RawResolved(
            val rawLabel: String,
            val srcUrl: String,
            val streamUrl: String,
            val referer: String,
            val isTikTok: Boolean,
            val isDefifa: Boolean,
            val tierKey: String,
            val prio: Int
        )

        val resolvedRaw = fastAndPairedServers.amap { (rawLabel, srcUrl) ->
            val prio = getServerPriority(rawLabel, srcUrl)
            try {
                if (isExternalExtractorUrl(srcUrl)) {
                    if (loadExtractor(srcUrl, "$mainUrl/", subtitleCallback, callback)) {
                        anyExternal.set(true)
                    }
                    return@amap null
                }
                val pair = resolveSingleServerUrl(rawLabel, srcUrl)
                if (pair != null) {
                    val (streamUrl, ref) = pair
                    val isFb = streamUrl.contains("fbcdn.net", ignoreCase = true) ||
                        srcUrl.contains("play-fb", ignoreCase = true)
                    val isTikTok = !isFb && (rawLabel.endsWith("-") ||
                        streamUrl.contains("tiktokcdn.com", ignoreCase = true) ||
                        srcUrl.contains("tiktok", ignoreCase = true))
                    val isDrive = !isFb && !isTikTok && (
                        rawLabel.endsWith("+") ||
                            srcUrl.contains("/embed/", ignoreCase = true) ||
                            streamUrl.contains("storage=drive", ignoreCase = true)
                        )
                    val isStreamc = srcUrl.contains("streamc", ignoreCase = true)
                    val isDefifa = !isFb && !isTikTok && !isDrive && !isStreamc &&
                        srcUrl.contains("streamrpt", ignoreCase = true)
                    RawResolved(rawLabel, srcUrl, streamUrl, ref, isTikTok, isDefifa, baseTierKey(rawLabel), prio)
                } else {
                    if (loadExtractor(srcUrl, targetData, subtitleCallback, callback)) {
                        anyExternal.set(true)
                    }
                    null
                }
            } catch (_: Exception) {
                null
            }
        }.filterNotNull()

        // Nếu nhóm chính chưa lấy được link nào và còn các server dự phòng chưa thử, thử nốt
        val allRaw = if (resolvedRaw.none { !it.isDefifa } && !anyExternal.get() &&
            fastAndPairedServers.size < workingServers.size
        ) {
            val remaining = workingServers.filterNot { it in fastAndPairedServers }
            val extraRaw = remaining.amap { (rawLabel, srcUrl) ->
                val prio = getServerPriority(rawLabel, srcUrl)
                try {
                    if (isExternalExtractorUrl(srcUrl)) {
                        if (loadExtractor(srcUrl, "$mainUrl/", subtitleCallback, callback)) {
                            anyExternal.set(true)
                        }
                        return@amap null
                    }
                    val pair = resolveSingleServerUrl(rawLabel, srcUrl) ?: return@amap null
                    val (streamUrl, ref) = pair
                    val isDefifa = srcUrl.contains("streamrpt", ignoreCase = true)
                    RawResolved(rawLabel, srcUrl, streamUrl, ref, false, isDefifa, baseTierKey(rawLabel), prio)
                } catch (_: Exception) {
                    null
                }
            }.filterNotNull()
            resolvedRaw + extraRaw
        } else {
            resolvedRaw
        }

        val defifaByTier = allRaw.filter { it.isDefifa }.associateBy { it.tierKey }
        val tikTokProbeMap = allRaw.filter { it.isTikTok }.amap { item ->
            val hasMirror = defifaByTier.containsKey(item.tierKey)
            val probe = if (!item.streamUrl.contains(".mp4", ignoreCase = true)) {
                probeTikTokStream(item.streamUrl, item.referer)
            } else {
                TikTokProbeResult(healthy = true, playlistText = null, workingSegments = 1)
            }
            Triple(item, hasMirror, probe)
        }

        val finalLinks = ArrayList<ResolvedLink>()
        val usedDefifaAsMirrorTiers = HashSet<String>()

        // Đánh giá xem có server CDN nhanh nào thực sự khả dụng không (FB, Drive, StreamC, hoặc TikTok khỏe)
        var hasWorkingFast = allRaw.any { !it.isTikTok && !it.isDefifa }
        for ((item, hasMirror, probe) in tikTokProbeMap) {
            val usableWithMirror = hasMirror && (probe.healthy || probe.timedOut || (probe.playlistText != null && probe.workingSegments > 0))
            val usableStandalone = !hasMirror && (probe.healthy || probe.timedOut)
            if (usableWithMirror || usableStandalone) {
                hasWorkingFast = true
                if (hasMirror) usedDefifaAsMirrorTiers.add(item.tierKey)
                val mirror = if (hasMirror) defifaByTier[item.tierKey] else null
                // Nếu TikTok timeout hoặc hỏng seg[0] / 1 phần segment bị 120B/72B/404, đảo Defifa lên chính để bắt đầu xem 4K ngay
                val preferMirrorPrimary = mirror != null && (probe.timedOut || !probe.healthy || !probe.firstSegOk)
                val (label, quality) = classifyServer(
                    item.rawLabel,
                    item.srcUrl,
                    item.streamUrl,
                    hasFastAlternative = true,
                    hasHybridMirror = (mirror != null)
                )
                if (preferMirrorPrimary && mirror != null) {
                    val cleanTier = item.rawLabel.removeSuffix("-").removeSuffix("+").trim()
                    finalLinks.add(
                        ResolvedLink(
                            priority = item.prio,
                            rawLabel = mirror.rawLabel,
                            srcUrl = mirror.srcUrl,
                            label = "$cleanTier [Defifa + Dự phòng]",
                            streamUrl = mirror.streamUrl,
                            referer = mirror.referer,
                            quality = quality,
                            prefetchedPlaylist = null,
                            fallbackUrl = item.streamUrl,
                            fallbackReferer = item.referer,
                            prefetchedFallbackPlaylist = probe.playlistText,
                            isDefifa = false
                        )
                    )
                } else {
                    finalLinks.add(
                        ResolvedLink(
                            priority = item.prio,
                            rawLabel = item.rawLabel,
                            srcUrl = item.srcUrl,
                            label = label,
                            streamUrl = item.streamUrl,
                            referer = item.referer,
                            quality = quality,
                            prefetchedPlaylist = probe.playlistText,
                            fallbackUrl = mirror?.streamUrl,
                            fallbackReferer = mirror?.referer.orEmpty(),
                            isDefifa = false
                        )
                    )
                }
            }
        }

        for (item in allRaw) {
            if (item.isTikTok) continue
            // Defifa đã gắn làm mirror ẩn cho TikTok khỏe thì không cần hiện lặp lại, trừ khi TikTok đó chết hẳn
            if (item.isDefifa && usedDefifaAsMirrorTiers.contains(item.tierKey)) continue
            val (label, quality) = classifyServer(
                item.rawLabel,
                item.srcUrl,
                item.streamUrl,
                hasFastAlternative = hasWorkingFast,
                hasHybridMirror = false
            )
            finalLinks.add(
                ResolvedLink(
                    priority = item.prio,
                    rawLabel = item.rawLabel,
                    srcUrl = item.srcUrl,
                    label = label,
                    streamUrl = item.streamUrl,
                    referer = item.referer,
                    quality = quality,
                    isDefifa = item.isDefifa
                )
            )
        }

        val sortedLinks = finalLinks.sortedByDescending { it.priority }
        var prewarmedM3u8 = false
        for (link in sortedLinks) {
            val isM3u8 = !link.streamUrl.contains(".mp4", ignoreCase = true) ||
                link.streamUrl.contains(".m3u8", ignoreCase = true)
            val prewarm = isM3u8 && !prewarmedM3u8
            if (prewarm) prewarmedM3u8 = true
            emitStreamLink(
                callback = callback,
                label = link.label,
                streamUrl = link.streamUrl,
                referer = link.referer,
                quality = link.quality,
                isCasting = isCasting,
                prewarm = prewarm,
                prefetchedPlaylist = link.prefetchedPlaylist,
                fallbackUrl = link.fallbackUrl,
                fallbackReferer = link.fallbackReferer,
                prefetchedFallbackPlaylist = link.prefetchedFallbackPlaylist
            )
        }

        if (sortedLinks.isNotEmpty()) {
            val toCache = sortedLinks.map { it.copy(prefetchedPlaylist = null, prefetchedFallbackPlaylist = null) }
            if (linkCache.size >= 120) linkCache.clear()
            val entry = now to toCache
            linkCache[targetData] = entry
            linkCache[resolvedDataUrl] = entry
        }
        return sortedLinks.isNotEmpty() || anyExternal.get()
    }

    private data class TikTokProbeResult(
        val healthy: Boolean,
        val playlistText: String?,
        val workingSegments: Int,
        val firstSegOk: Boolean = healthy,
        val timedOut: Boolean = false
    )

    /** Kiểm tra nhanh playlist TikTok CDN trên tối đa 3 phân đoạn phân bố (0, 1, 3) để phát hiện link chết, rỗng hoặc 120B PNG. */
    private suspend fun probeTikTokStream(streamUrl: String, referer: String): TikTokProbeResult {
        val resp = try {
            http.get(streamUrl, referer = referer, headers = headers, timeout = 3L)
        } catch (_: Exception) {
            return TikTokProbeResult(healthy = false, playlistText = null, workingSegments = 0, firstSegOk = false, timedOut = true)
        }
        val plText = resp.text
        if (!plText.contains("#EXTM3U")) {
            return TikTokProbeResult(healthy = false, playlistText = null, workingSegments = 0, firstSegOk = false)
        }
        if (plText.contains("#EXT-X-STREAM-INF")) {
            return TikTokProbeResult(healthy = true, playlistText = plText, workingSegments = 1, firstSegOk = true)
        }

        val base = resp.url.toHttpUrlOrNull() ?: streamUrl.toHttpUrlOrNull()
        val segs = plText.lineSequence()
            .map { it.trim() }
            .filter { it.isNotEmpty() && !it.startsWith("#") }
            .map { raw ->
                if (raw.startsWith("http", ignoreCase = true)) raw else (base?.resolve(raw)?.toString() ?: raw)
            }
            .toList()
        if (segs.isEmpty()) {
            return TikTokProbeResult(healthy = false, playlistText = null, workingSegments = 0, firstSegOk = false)
        }

        val checkIndices = listOf(0, minOf(1, segs.lastIndex), minOf(3, segs.lastIndex)).distinct()
        val results = coroutineScope {
            checkIndices.map { idx ->
                async(Dispatchers.IO) {
                    try {
                        val req = Request.Builder()
                            .url(segs[idx])
                            .header("User-Agent", CHROME_UA)
                            .header("Range", "bytes=0-1023")
                            .build()
                        probeClient.newCall(req).execute().use { resp ->
                            if (!resp.isSuccessful) return@async false
                            val totalLen = resp.header("Content-Range")
                                ?.substringAfter('/')
                                ?.trim()
                                ?.toLongOrNull()
                                ?: resp.header("Content-Length")?.trim()?.toLongOrNull()
                                ?: -1L
                            if (totalLen in 0..1024L) return@async false
                            if (totalLen < 0L) {
                                val buf = ByteArray(4)
                                val read = resp.body?.byteStream()?.read(buf) ?: -1
                                return@async read > 0
                            }
                            true
                        }
                    } catch (_: Exception) {
                        true
                    }
                }
            }.map { it.await() }
        }
        val working = results.count { it }
        return TikTokProbeResult(
            healthy = (working == checkIndices.size),
            playlistText = plText,
            workingSegments = working,
            firstSegOk = results.firstOrNull() == true
        )
    }
}
