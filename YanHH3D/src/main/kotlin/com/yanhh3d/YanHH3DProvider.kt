package com.yanhh3d

import android.util.Base64
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.utils.*
import org.json.JSONObject
import org.jsoup.nodes.Element
import java.net.URLEncoder

class YanHH3DProvider : MainAPI() {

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
        "User-Agent" to "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 " +
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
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

    private fun decodeBase64(b64: String): String {
        val bytes = try {
            Base64.decode(b64, Base64.DEFAULT)
        } catch (_: Throwable) {
            java.util.Base64.getDecoder().decode(b64)
        }
        return String(bytes, Charsets.UTF_8)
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

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        ensureDomain()
        val doc = app.get(data, headers = headers).document
        val servers = doc.select("#list_sv a[data-src]")
        var found = false

        for (sv in servers) {
            val label = sv.text().trim().ifBlank { "Server" }
            val srcUrl = fixUrlNull(sv.attr("data-src")) ?: continue
            val quality = qualityFromLabel(label)

            try {
                val resText = app.get(srcUrl, referer = "$mainUrl/", headers = headers).text
                if (resText.trimStart().startsWith("#EXTM3U")) {
                    callback(
                        newExtractorLink(name, "$name • $label", srcUrl, ExtractorLinkType.M3U8) {
                            this.referer = "$mainUrl/"
                            this.quality = quality
                        }
                    )
                    found = true
                    continue
                }

                val obf = Regex("""data-obf=["']([^"']+)["']""").find(resText)?.groupValues?.getOrNull(1)
                if (obf != null) {
                    val json = JSONObject(decodeBase64(obf))
                    val plainUrl = json.optString("pU").trim()
                    if (plainUrl.isNotEmpty()) {
                        callback(
                            newExtractorLink(name, "$name • $label", plainUrl, ExtractorLinkType.M3U8) {
                                this.referer = srcUrl
                                this.quality = quality
                            }
                        )
                        found = true
                        continue
                    }
                }

                if (loadExtractor(srcUrl, data, subtitleCallback, callback)) {
                    found = true
                }
            } catch (_: Exception) {
            }
        }
        return found
    }
}
