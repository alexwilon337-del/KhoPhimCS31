package com.yanhh3d

import com.khophim.common.CHROME_UA
import com.khophim.common.DohDns
import com.khophim.common.DomainUpdater
import com.khophim.common.EpisodeProgressHelper
import com.khophim.common.HlsStreamProxy
import com.khophim.common.PageDeduplicator
import com.khophim.common.StreamcDecryptor
import com.khophim.common.resolutionFromHint
import com.khophim.common.str
import com.lagradost.cloudstream3.*
import com.lagradost.cloudstream3.utils.*
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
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
            .callTimeout(4, TimeUnit.SECONDS)
            .build()
    }

    private val probeClient: OkHttpClient by lazy {
        dohClient.newBuilder()
            .connectTimeout(2000, TimeUnit.MILLISECONDS)
            .readTimeout(2500, TimeUnit.MILLISECONDS)
            .callTimeout(3500, TimeUnit.MILLISECONDS)
            .build()
    }

    private val resolveClient: OkHttpClient by lazy {
        dohClient.newBuilder()
            .connectTimeout(2500, TimeUnit.MILLISECONDS)
            .readTimeout(3500, TimeUnit.MILLISECONDS)
            .callTimeout(4500, TimeUnit.MILLISECONDS)
            .build()
    }

    private val http: Requests by lazy {
        Requests(dohClient)
    }

    private val yanhhDomainRegex = Regex(
        """^https?://(?:www\.)?yanhh3d[a-z0-9-]*\.[a-z]{2,10}(?=[/?#]|$)""",
        RegexOption.IGNORE_CASE
    )
    private val bgUrlRegex = Regex("""url\(['"]?(.*?)['"]?\)""")
    private val epPrefixNumRegex = Regex(
        """(?:tập|tap|ep(?:isode)?)\s*\.?\s*(\d+(?:\.\d+)?)""",
        RegexOption.IGNORE_CASE
    )
    private val epDecimalNumRegex = Regex("""\b(\d+\.\d+)\b""")
    private val epNumRegex = Regex("""\b(\d+)\b""")
    private val specialLabelRegex = Regex(
        """(?<![\p{L}])(ngoại\s*truyện|ngoai\s*truyen|phim\s*ngắn|phim\s*ngan|special|bonus|extra|recap|movie|ova|ona|oad|sp|pv)(?![\p{L}])""",
        RegexOption.IGNORE_CASE
    )
    private val trailerEpLabelRegex = Regex(
        """(?<![\p{L}])(?:trailer|preview)(?![\p{L}])|^\s*(?:t[ậẬa]p|ep(?:isode)?)?\s*\.?\s*\d+\s*tl\s*$|^\s*tl(?:\s+\d+)?\s*$""",
        RegexOption.IGNORE_CASE
    )
    private val specialLeadPrefixRegex = Regex(
        """^(?:t[ậẬa]p|ep(?:isode)?)\s*\.?\s*""",
        RegexOption.IGNORE_CASE
    )
    private val specialEdgeNumAfterRegex = Regex("""^[\s.:#\-–—/]*(\d+(?:\.\d+)?)(?![\d]|[pPkK](?![\p{L}]))""")
    private val specialEdgeNumBeforeRegex = Regex("""(\d+(?:\.\d+)?)[\s.:#\-–—/]*$""")
    private val specialBracketNoiseRegex = Regex("""[\[(]\s*(?:full|hd|fhd|4k|2k|1080p|720p|480p|360p|vietsub|thuyết\s*minh|thuyet\s*minh|sub|dub|raw|vs|tm|end)\s*[\])]""", RegexOption.IGNORE_CASE)
    private val specialNoiseTokenRegex = Regex(
        """^(?:full|hd|fhd|4k|2k|1080p|720p|480p|360p|vietsub|thuyết\s*minh|thuyet\s*minh|sub|dub|raw|vs|tm|end)$""",
        RegexOption.IGNORE_CASE
    )
    private val specialSeparatorTrimRegex = Regex("""^[\s\-–—:·.,/|]+|[\s\-–—:·.,/|]+$""")
    private val imageUrlRegex = Regex(
        """\.(?:jpe?g|png|webp|gif|svg)(?:[?#].*)?$""",
        RegexOption.IGNORE_CASE
    )

    private fun normalizeDomainUrl(url: String): String {
        val cleanMain = mainUrl.trimEnd('/')
        val trimmed = url.trim().replace(" ", "%20")
        val abs = when {
            trimmed.startsWith("//") -> "https:$trimmed"
            trimmed.startsWith("/") -> "$cleanMain$trimmed"
            else -> trimmed
        }
        return abs.replace(yanhhDomainRegex, cleanMain)
    }

    private fun updateMainUrlFromRedirect(finalUrl: String?) {
        val candidate = finalUrl?.trim().orEmpty()
        if (candidate.isEmpty()) return
        val matched = yanhhDomainRegex.find(candidate)?.value?.trimEnd('/') ?: return
        val current = mainUrl.trimEnd('/')
        if (matched.startsWith("http://", ignoreCase = true) &&
            current.startsWith("https://", ignoreCase = true)
        ) {
            return
        }
        if (matched.isNotEmpty() && !matched.equals(current, ignoreCase = true)) {
            mainUrl = matched
        }
    }

    private suspend fun <T, R> List<T>.mapBounded(
        maxConcurrency: Int,
        transform: suspend (T) -> R
    ): List<R> {
        if (isEmpty()) return emptyList()
        if (size == 1) return listOf(transform(first()))
        val limit = maxConcurrency.coerceAtLeast(1)
        val sem = Semaphore(limit)
        return coroutineScope {
            map { item ->
                async {
                    sem.withPermit { transform(item) }
                }
            }.awaitAll()
        }
    }

    private suspend fun ensureDomain(force: Boolean = false) =
        domainUpdater.ensure(http, force, noRedirectClient) { mainUrl = it.trimEnd('/') }

    private val headers get() = mapOf(
        "User-Agent" to CHROME_UA,
        "Referer" to "${mainUrl.trimEnd('/')}/"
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

    private val tickBothRegex = Regex("""\btm\s*[-/&+]?\s*vs\b""")
    private val tickSubRegex = Regex("""\bvs\b""")
    private val tickDubRegex = Regex("""\btm\b""")

    private fun isValidHref(raw: String?): Boolean {
        val t = raw?.trim().orEmpty()
        return t.isNotEmpty() && t != "#" &&
            !t.startsWith("javascript:", ignoreCase = true) &&
            !t.startsWith("mailto:", ignoreCase = true) &&
            !t.startsWith("tel:", ignoreCase = true)
    }

    private fun fixImageUrl(raw: String?): String? {
        val t = raw?.trim().orEmpty()
        if (t.isEmpty() || t.startsWith("data:", ignoreCase = true)) return null
        return fixUrlNull(t)
    }

    private fun extractPosterUrl(img: Element?): String? {
        if (img == null) return null
        val attrs = arrayOf("data-src", "data-original", "data-lazy-src", "data-lazyload", "data-bg", "src")
        for (attr in attrs) {
            fixImageUrl(img.attr(attr))?.let { return it }
        }
        val srcsetFirst = img.attr("srcset").substringBefore(',').trim().substringBefore(' ')
        return fixImageUrl(srcsetFirst)
    }

    private fun toSearchResponse(el: Element): SearchResponse? {
        val link = el.selectFirst("a.film-poster-ahref")
            ?: el.selectFirst("h3.film-name a")
            ?: el.selectFirst("a[href]")
        val rawHref = link?.attr("href")?.takeIf { isValidHref(it) } ?: return null
        val href = fixUrlNull(normalizeDomainUrl(rawHref)) ?: return null
        val title = link.attr("title").trim().ifBlank { null }
            ?: el.selectFirst(".tick.ltr h4, .film-name")?.text()?.trim()?.ifBlank { null }
            ?: return null

        val img = el.selectFirst("img.film-poster-img") ?: el.selectFirst("img")
        val poster = extractPosterUrl(img)

        val rate = el.selectFirst(".tick-rate")?.text()?.trim() ?: ""
        val epCount = EpisodeProgressHelper.parseEpCountFromBadge(rate)
        val tickText = el.select(".tick").clone().apply { select("h4").remove() }.text().lowercase()

        val hasBoth = tickBothRegex.containsMatchIn(tickText)
        val hasSub = hasBoth || href.contains("vietsub", true) || title.contains("vietsub", true) ||
            tickSubRegex.containsMatchIn(tickText)
        val hasDub = hasBoth || !hasSub || title.contains("thuyết minh", true) || href.contains("thuyet-minh", true) ||
            tickDubRegex.containsMatchIn(tickText)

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

    private suspend fun getDocumentWithDomainRetry(url: String, timeoutSec: Long = 8L): Document {
        val target = normalizeDomainUrl(url)
        val resp = try {
            val first = http.get(target, headers = headers, timeout = timeoutSec)
            if (first.code == 403 || first.code == 404 || first.code == 410 || first.code >= 500) {
                ensureDomain(force = true)
                val refreshed = normalizeDomainUrl(url)
                if (!refreshed.equals(target, ignoreCase = true)) {
                    http.get(refreshed, headers = headers, timeout = timeoutSec)
                } else {
                    first
                }
            } else {
                first
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            ensureDomain(force = true)
            val refreshed = normalizeDomainUrl(url)
            http.get(refreshed, headers = headers, timeout = timeoutSec)
        }
        updateMainUrlFromRedirect(resp.url)
        return resp.document
    }

    private fun selectFilmCards(doc: Document) =
        doc.select(".flw-item").ifEmpty { doc.select(".film_list-wrap .flw-item, .list-film .item") }

    override suspend fun getMainPage(page: Int, request: MainPageRequest): HomePageResponse {
        val cleanMain = mainUrl.trimEnd('/')
        val doc = getDocumentWithDomainRetry("$cleanMain${request.data}?page=$page", timeoutSec = 8L)
        val rawItems = selectFilmCards(doc).mapNotNull { toSearchResponse(it) }
        val hasMore = page < 500 && (
            doc.selectFirst(
                "ul.pagination a[rel=next], .pagination .page-item.active + .page-item a, " +
                    ".pagination a.next, a[aria-label~=next]"
            ) != null || rawItems.size >= 20
            )
        val items = PageDeduplicator.dedupePage("yanhh3d|${request.data}", page, rawItems)
        return newHomePageResponse(request.name, items, hasMore && items.isNotEmpty())
    }

    override suspend fun search(query: String): List<SearchResponse> {
        val trimmedQuery = query.trim()
        if (trimmedQuery.isEmpty()) return emptyList()
        val encoded = URLEncoder.encode(trimmedQuery, "UTF-8")
        val cleanMain = mainUrl.trimEnd('/')
        val doc = getDocumentWithDomainRetry("$cleanMain/search?keysearch=$encoded", timeoutSec = 8L)
        return PageDeduplicator.dedupeList(selectFilmCards(doc).mapNotNull { toSearchResponse(it) })
    }

    private data class ParsedEpEntry(
        val key: String,
        val label: String,
        val url: String,
        val isSpecial: Boolean,
        val specialTypeOrder: Int,
        val baseNum: Int?,
        val subFraction: Int,
        val sourceOrder: Int,
        val specialTypeKey: String = "",
        val hasSubtitle: Boolean = false,
        val numBeforeKeyword: Boolean = false
    )

    private val whitespaceCollapseRegex = Regex("""\s+""")

    private fun specialTypeMeta(matchedLower: String): Triple<String, String, Int> {
        val compact = whitespaceCollapseRegex.replace(matchedLower.trim(), " ")
        return when {
            compact == "ova" -> Triple("ova", "OVA", 1)
            compact == "oad" -> Triple("oad", "OAD", 2)
            compact == "ona" -> Triple("ona", "ONA", 3)
            compact == "sp" -> Triple("sp", "SP", 4)
            compact == "special" -> Triple("sp", "Special", 4)
            compact.startsWith("ngo") -> Triple("ngoai_truyen", "Ngoại truyện", 5)
            compact == "extra" -> Triple("extra", "Extra", 6)
            compact == "bonus" -> Triple("bonus", "Bonus", 7)
            compact == "recap" -> Triple("recap", "Recap", 8)
            compact.startsWith("phim") -> Triple("phim_ngan", "Phim ngắn", 9)
            compact == "pv" -> Triple("pv", "PV", 10)
            compact == "movie" -> Triple("movie", "Movie", 11)
            else -> Triple(compact, compact.replaceFirstChar { it.uppercaseChar() }, 99)
        }
    }

    private fun parseEpisodeEntry(epOrderText: String, epUrl: String, sourceOrder: Int): ParsedEpEntry {
        val rawTrimmed = whitespaceCollapseRegex.replace(epOrderText.trim(), " ")
        val lowerForMatch = rawTrimmed.lowercase(java.util.Locale.ROOT)
        val specialMatch = specialLabelRegex.find(lowerForMatch)
        if (specialMatch != null) {
            val (typeKey, displayPrefix, typeOrder) = specialTypeMeta(specialMatch.value)
            val safeOrig = if (rawTrimmed.length == lowerForMatch.length) rawTrimmed else lowerForMatch
            var before = safeOrig.substring(0, specialMatch.range.first)
            var after = safeOrig.substring(specialMatch.range.last + 1)

            // Strip trailing bracketed format/language noise like (Vietsub) or [Full]
            before = specialBracketNoiseRegex.replace(before, " ")
            after = specialBracketNoiseRegex.replace(after, " ")

            // Strip leading "Tập" / "Ep" prefix before the special label
            val beforeStripped = before.trimStart().replace(specialLeadPrefixRegex, "")

            // Extract number adjacent to the special keyword first (after, then before), then fallback
            var numToken: String? = null
            var numBeforeKeyword = false
            val afterNumMatch = specialEdgeNumAfterRegex.find(after)
            if (afterNumMatch != null) {
                numToken = afterNumMatch.groupValues[1]
                after = after.substring(afterNumMatch.range.last + 1)
                before = beforeStripped
            } else {
                val beforeNumMatch = specialEdgeNumBeforeRegex.find(beforeStripped)
                if (beforeNumMatch != null) {
                    numToken = beforeNumMatch.groupValues[1]
                    numBeforeKeyword = true
                    before = beforeStripped.substring(0, beforeNumMatch.range.first)
                } else {
                    before = beforeStripped
                    val fallbackAfter = epDecimalNumRegex.find(after) ?: epNumRegex.find(after)
                    if (fallbackAfter != null) {
                        numToken = fallbackAfter.groupValues[1]
                        after = after.removeRange(fallbackAfter.range)
                    } else {
                        val fallbackBefore = epDecimalNumRegex.find(before) ?: epNumRegex.find(before)
                        if (fallbackBefore != null) {
                            numToken = fallbackBefore.groupValues[1]
                            numBeforeKeyword = true
                            before = before.removeRange(fallbackBefore.range)
                        }
                    }
                }
            }

            val baseNum = numToken?.substringBefore('.')?.toIntOrNull()
            val subFraction = if (numToken != null && numToken.contains('.')) {
                numToken.substringAfter('.').toIntOrNull() ?: 0
            } else {
                0
            }

            val cleanBefore = before.replace(specialSeparatorTrimRegex, "").trim()
            val cleanAfter = after.replace(specialSeparatorTrimRegex, "").trim()
            val rawSubtitle = whitespaceCollapseRegex.replace(
                listOf(cleanBefore, cleanAfter)
                    .filter { it.isNotEmpty() && !specialNoiseTokenRegex.matches(it) }
                    .joinToString(" "),
                " "
            ).trim()
            val subtitle = if (rawSubtitle.isNotEmpty() && !specialNoiseTokenRegex.matches(rawSubtitle)) {
                rawSubtitle
            } else {
                ""
            }

            val numPart = when {
                baseNum != null && subFraction > 0 -> "$baseNum.$subFraction"
                baseNum != null -> "$baseNum"
                else -> ""
            }
            val label = buildString {
                append(displayPrefix)
                if (numPart.isNotEmpty()) {
                    append(' ')
                    append(numPart)
                }
                if (subtitle.isNotEmpty()) {
                    append(" - ")
                    append(subtitle)
                }
            }.ifBlank { "Special" }

            val normKey = buildString {
                append("sp:")
                append(typeKey)
                if (numPart.isNotEmpty()) {
                    append(':')
                    append(numPart)
                }
                if (subtitle.isNotEmpty()) {
                    append(':')
                    append(subtitle.lowercase(java.util.Locale.ROOT))
                }
            }
            return ParsedEpEntry(
                key = normKey,
                label = label,
                url = epUrl,
                isSpecial = true,
                specialTypeOrder = typeOrder,
                baseNum = baseNum,
                subFraction = subFraction,
                sourceOrder = sourceOrder,
                specialTypeKey = typeKey,
                hasSubtitle = subtitle.isNotEmpty(),
                numBeforeKeyword = numBeforeKeyword
            )
        }
        val numToken = epPrefixNumRegex.find(rawTrimmed)?.groupValues?.getOrNull(1)
            ?: epDecimalNumRegex.find(rawTrimmed)?.groupValues?.getOrNull(1)
            ?: epNumRegex.find(rawTrimmed)?.groupValues?.getOrNull(1)
        val baseNum = numToken?.substringBefore('.')?.toIntOrNull()
        val subFraction = if (numToken != null && numToken.contains('.')) {
            numToken.substringAfter('.').toIntOrNull() ?: 0
        } else {
            0
        }
        val label = when {
            rawTrimmed.isNotEmpty() && rawTrimmed.all { it.isDigit() } -> "Tập $rawTrimmed"
            rawTrimmed.isNotEmpty() -> rawTrimmed
            baseNum != null && subFraction > 0 -> "Tập $baseNum.$subFraction"
            baseNum != null -> "Tập $baseNum"
            else -> "Tập ${sourceOrder + 1}"
        }
        val key = when {
            baseNum != null && subFraction > 0 -> "ep:$baseNum.$subFraction"
            baseNum != null -> "ep:$baseNum"
            else -> "lbl:${label.lowercase(java.util.Locale.ROOT)}"
        }
        return ParsedEpEntry(
            key = key,
            label = label,
            url = epUrl,
            isSpecial = false,
            specialTypeOrder = 0,
            baseNum = baseNum,
            subFraction = subFraction,
            sourceOrder = sourceOrder
        )
    }

    private fun buildSortedEpisodes(entries: LinkedHashMap<String, ParsedEpEntry>): Pair<List<Episode>, Int> {
        if (entries.isEmpty()) return emptyList<Episode>() to 0
        val sorted = entries.values.sortedWith(
            compareBy<ParsedEpEntry>(
                { it.isSpecial },
                { it.specialTypeOrder },
                { it.baseNum ?: Int.MAX_VALUE },
                { it.subFraction },
                { if (it.isSpecial) it.label.lowercase(java.util.Locale.ROOT) else "" },
                { it.sourceOrder }
            )
        )
        val maxRegularEp = sorted.filter { !it.isSpecial && it.baseNum != null }
            .maxOfOrNull { it.baseNum ?: 0 } ?: 0
        var nextSyntheticEp = maxRegularEp + 1
        val episodes = sorted.map { entry ->
            val assignedEp = if (!entry.isSpecial && entry.baseNum != null && entry.subFraction == 0) {
                entry.baseNum
            } else {
                nextSyntheticEp++
            }
            newEpisode(entry.url) {
                this.name = entry.label
                this.episode = assignedEp
                this.season = 1
            }
        }
        return episodes to maxRegularEp
    }

    /**
     * Gộp các tập dạng `<N> OVA` / `<N>OVA` (không có subtitle) vào vị trí tập chính `ep:<N>`
     * khi bản đó thiếu tập thường `<N>` và bản kia có tập `<N>` hoặc số `<N>` nằm trong dải tập chính
     * (vd: Phàm Nhân Tu Tiên bản Thuyết Minh ghi `18 OVA`, `19 OVA`, `20OVA`, `21 OVA` thay cho tập 18..21).
     * Các OVA riêng lẻ (có subtitle, đứng sau dải tập chính dạng `OVA 13`, hoặc trùng số với tập chính đã có) vẫn giữ nguyên.
     */
    private fun foldNumberedOvasIntoRegular(
        target: LinkedHashMap<String, ParsedEpEntry>,
        sibling: Map<String, ParsedEpEntry>
    ) {
        if (target.isEmpty()) return
        val maxRegularEp = target.values
            .filter { !it.isSpecial && it.baseNum != null }
            .maxOfOrNull { it.baseNum ?: 0 } ?: 0
        val toFold = target.values.filter { entry ->
            val num = entry.baseNum
            entry.isSpecial &&
                entry.specialTypeKey == "ova" &&
                num != null &&
                num > 0 &&
                entry.subFraction == 0 &&
                !entry.hasSubtitle &&
                !target.containsKey("ep:$num") &&
                (sibling.containsKey("ep:$num") || (entry.numBeforeKeyword && maxRegularEp > 0 && num < maxRegularEp))
        }
        for (entry in toFold) {
            val num = entry.baseNum ?: continue
            val epKey = "ep:$num"
            if (target.containsKey(epKey)) continue
            target.remove(entry.key)
            target[epKey] = entry.copy(
                key = epKey,
                label = "Tập $num",
                isSpecial = false,
                specialTypeOrder = 0
            )
        }
        val redundant = target.values.filter { entry ->
            val num = entry.baseNum
            entry.isSpecial &&
                entry.specialTypeKey == "ova" &&
                num != null &&
                num > 0 &&
                entry.subFraction == 0 &&
                !entry.hasSubtitle &&
                entry.numBeforeKeyword &&
                maxRegularEp > 0 &&
                num < maxRegularEp &&
                target.containsKey("ep:$num")
        }
        for (entry in redundant) {
            target.remove(entry.key)
        }
    }

    override suspend fun load(url: String): LoadResponse? {
        var targetUrl = normalizeDomainUrl(url)
        val doc = getDocumentWithDomainRetry(targetUrl, timeoutSec = 8L)
        targetUrl = normalizeDomainUrl(url)
        val title = doc.selectFirst("h1.film-name, .film-name")?.text()?.trim()?.ifBlank { null }
            ?: doc.selectFirst("meta[property=og:title]")?.attr("content")?.trim()?.ifBlank { null }
            ?: return null
        val img = doc.selectFirst(".anisc-poster img.film-poster-img")
            ?: doc.selectFirst(".anisc-poster img")
        val poster = extractPosterUrl(img)
            ?: fixImageUrl(doc.selectFirst("meta[property=og:image]")?.attr("content"))
        val coverEl = doc.selectFirst(".anis-cover")
        val bgStyle = coverEl?.attr("style").orEmpty()
        val background = bgUrlRegex.find(bgStyle)?.groupValues?.getOrNull(1)?.let { fixImageUrl(it) }
            ?: fixImageUrl(coverEl?.attr("data-bg"))
            ?: poster
        val plot = doc.selectFirst(".film-description .text, .film-description")?.text()?.trim()?.ifBlank { null }
            ?: doc.selectFirst("meta[name=description]")?.attr("content")?.trim()?.ifBlank { null }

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

        val targetKey = targetUrl.trimEnd('/')
        val playBtns = doc.select("a.btn-play")
        val watchUrls = playBtns.mapNotNull { el ->
            el.attr("href").takeIf { isValidHref(it) }
                ?.let { fixUrlNull(normalizeDomainUrl(it))?.trimEnd('/') }
                ?.takeIf { it.isNotBlank() }
        }.distinct().ifEmpty { listOf(targetKey) }

        val dubMap = LinkedHashMap<String, ParsedEpEntry>()
        val subMap = LinkedHashMap<String, ParsedEpEntry>()

        val watchDocs = watchUrls.mapBounded(4) { watchUrl ->
            try {
                if (watchUrl == targetKey) doc else getDocumentWithDomainRetry(watchUrl, timeoutSec = 8L)
            } catch (e: CancellationException) {
                throw e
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
                    ?.takeIf { isValidHref(it) }
                    ?.let { fixUrlNull(normalizeDomainUrl(it))?.trimEnd('/') }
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

                val epEls = watchDoc.select("#episodes-content a.ep-item")
                var hasSever2Ep = false
                var hasNonSever2Ep = false
                for (el in epEls) {
                    val rawHref = el.attr("href")
                    if (!isValidHref(rawHref)) continue
                    if (rawHref.contains("/sever2/", ignoreCase = true)) {
                        hasSever2Ep = true
                    } else {
                        hasNonSever2Ep = true
                    }
                    if (hasSever2Ep && hasNonSever2Ep) break
                }
                val hasMixedServerLinks = hasSever2Ep && hasNonSever2Ep

                for (epEl in epEls) {
                    val rawEpHref = epEl.attr("href").takeIf { isValidHref(it) } ?: continue
                    val epUrl = fixUrlNull(normalizeDomainUrl(rawEpHref)) ?: continue
                    if (trailerOnlyUrls.contains(epUrl.trimEnd('/'))) continue
                    val epOrderText = epEl.selectFirst(".ssli-order")?.text()?.trim()?.ifBlank { null }
                        ?: epEl.attr("title").trim()
                    if (trailerEpLabelRegex.containsMatchIn(epOrderText) || epUrl.contains("trailer", true)) continue
                    // Trang xem /sever2/ chứa cả 2 danh sách tập Dub & Sub, nên không ép link không có /sever2/ vào subMap
                    val isSub = when {
                        epUrl.contains("/sever2/", ignoreCase = true) -> true
                        hasMixedServerLinks -> false
                        else -> isWatchUrlSub
                    }
                    val target = if (isSub) subMap else dubMap
                    val entry = parseEpisodeEntry(epOrderText, epUrl, target.size)
                    if (!target.containsKey(entry.key)) {
                        target[entry.key] = entry
                    }
                }
            } catch (_: Exception) {
            }
        }

        // Gộp các tập kiểu `18 OVA`..`21 OVA` vào đúng tập 18..21 trước khi bù tập chéo Dub ↔ Sub
        foldNumberedOvasIntoRegular(dubMap, subMap)
        foldNumberedOvasIntoRegular(subMap, dubMap)

        // Cross-fill missing episodes between Sub and Dub
        // Giúp các phim dài tập có đủ tập 1..N dù người dùng chọn tab Dubbed hay Subbed
        for ((key, entry) in subMap) {
            if (!dubMap.containsKey(key)) {
                dubMap[key] = entry.copy(label = "${entry.label} [Vietsub]")
            }
        }
        for ((key, entry) in dubMap) {
            if (!subMap.containsKey(key)) {
                subMap[key] = entry.copy(label = "${entry.label} [Thuyết Minh]")
            }
        }

        val (dubEpisodes, dubMaxEp) = buildSortedEpisodes(dubMap)
        val (subEpisodes, subMaxEp) = buildSortedEpisodes(subMap)
        val actualMaxEp = maxOf(dubMaxEp, subMaxEp)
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

    private val nonStreamExtRegex = Regex(
        """\.(?:jpe?g|png|webp|gif|svg|ico|css|js|woff2?|ttf|eot|json|xml|txt|vtt|srt|ass|ssa|sub|html?)$""",
        RegexOption.IGNORE_CASE
    )
    private val tierNoiseSuffixRegex = Regex(
        """\s*(?:vip|sv\s*\d+|server\s*\d+|backup|dự\s*phòng|du\s*phong)\s*$""",
        RegexOption.IGNORE_CASE
    )
    private val jsUnicodeEscapeRegex = Regex("""(?:\\\\|\\)u([0-9a-fA-F]{4})""")
    private val jsHexEscapeRegex = Regex("""(?:\\\\|\\)x([0-9a-fA-F]{2})""")
    private val htmlAmpEntityRegex = Regex("""&(?:amp|#0*38|#x0*26);""", RegexOption.IGNORE_CASE)
    private val queryMediaExtM3u8Regex = Regex("""[?&][^=]+=[^&#]*\.m3u8(?:[&#]|$)""", RegexOption.IGNORE_CASE)
    private val queryMediaExtMpdRegex = Regex("""[?&][^=]+=[^&#]*\.mpd(?:[&#]|$)""", RegexOption.IGNORE_CASE)

    private fun cleanStreamUrl(raw: String): String {
        val trimmed = raw.trim()
        if (trimmed.indexOf('\\') < 0 && trimmed.indexOf('&') < 0) return trimmed
        var out = trimmed
        if (out.indexOf('\\') >= 0) {
            out = out.replace("\\\\/", "/").replace("\\/", "/")
            if (out.contains("\\u")) {
                out = jsUnicodeEscapeRegex.replace(out) { m ->
                    val code = m.groupValues[1].toInt(16)
                    if (code in 0x20..0x7E) code.toChar().toString() else m.value
                }
            }
            if (out.contains("\\x")) {
                out = jsHexEscapeRegex.replace(out) { m ->
                    val code = m.groupValues[1].toInt(16)
                    if (code in 0x20..0x7E) code.toChar().toString() else m.value
                }
            }
            out = out.trimEnd('\\')
        }
        if (out.indexOf('&') >= 0) {
            out = htmlAmpEntityRegex.replace(out, "&")
        }
        return out
    }

    private fun isTikTokHost(url: String): Boolean {
        if (url.isBlank()) return false
        return url.contains("tiktok", ignoreCase = true) ||
            url.contains("ibytedtos", ignoreCase = true) ||
            url.contains("byteoversea", ignoreCase = true) ||
            url.contains("bytecdn", ignoreCase = true) ||
            url.contains("byteicdn", ignoreCase = true) ||
            url.contains("byteimg", ignoreCase = true) ||
            url.contains("bytedance", ignoreCase = true) ||
            url.contains("ttwstatic", ignoreCase = true) ||
            url.contains("muscdn", ignoreCase = true)
    }

    private fun normalizeExtractedUrl(baseUrl: String, raw: String?): String? {
        if (raw.isNullOrBlank()) return null
        val cleaned = cleanStreamUrl(raw)
        if (cleaned.isBlank() ||
            cleaned == "#" ||
            cleaned.startsWith("javascript:", ignoreCase = true) ||
            cleaned.startsWith("mailto:", ignoreCase = true) ||
            cleaned.startsWith("data:", ignoreCase = true) ||
            cleaned.startsWith("blob:", ignoreCase = true) ||
            cleaned.startsWith("about:", ignoreCase = true)
        ) {
            return null
        }
        val candidate = when {
            cleaned.startsWith("//") -> "https:$cleaned"
            cleaned.startsWith("http://", ignoreCase = true) ||
                cleaned.startsWith("https://", ignoreCase = true) -> cleaned
            else -> baseUrl.toHttpUrlOrNull()?.resolve(cleaned)?.toString() ?: return null
        }
        val parsed = candidate.toHttpUrlOrNull() ?: return null
        if (parsed.scheme != "http" && parsed.scheme != "https") return null
        val candidatePath = candidate.substringBefore('?').substringBefore('#')
        if (nonStreamExtRegex.containsMatchIn(candidatePath)) return null
        return candidate
    }

    private fun originOf(url: String): String? {
        val parsed = url.toHttpUrlOrNull() ?: return null
        val isDefaultPort = (parsed.scheme == "http" && parsed.port == 80) ||
            (parsed.scheme == "https" && parsed.port == 443)
        return if (isDefaultPort) {
            "${parsed.scheme}://${parsed.host}"
        } else {
            "${parsed.scheme}://${parsed.host}:${parsed.port}"
        }
    }

    private fun isDirectVideoContentType(ct: String): Boolean {
        val mime = ct.substringBefore(';').trim().lowercase()
        return mime == "video/mp4" ||
            mime == "video/webm" ||
            mime == "video/x-matroska" ||
            mime == "video/quicktime" ||
            mime == "video/x-flv" ||
            mime == "video/3gpp"
    }

    private fun detectStreamType(url: String): ExtractorLinkType {
        val path = url.substringBefore('?').substringBefore('#').lowercase()
        return when {
            path.endsWith(".m3u8") -> ExtractorLinkType.M3U8
            path.endsWith(".mpd") -> ExtractorLinkType.DASH
            path.endsWith(".mp4") || path.endsWith(".mkv") || path.endsWith(".webm") ||
                path.endsWith(".mov") || path.endsWith(".flv") -> ExtractorLinkType.VIDEO
            queryMediaExtM3u8Regex.containsMatchIn(url) -> ExtractorLinkType.M3U8
            queryMediaExtMpdRegex.containsMatchIn(url) -> ExtractorLinkType.DASH
            else -> ExtractorLinkType.M3U8
        }
    }

    private fun effectiveStreamType(url: String, forceType: ExtractorLinkType?): ExtractorLinkType =
        forceType ?: detectStreamType(url)

    private fun buildStreamHeaders(streamUrl: String, referer: String): Pair<String, Map<String, String>> {
        val isFb = streamUrl.contains("fbcdn.net", ignoreCase = true)
        val isTikTok = isTikTokHost(streamUrl)
        val effectiveReferer = if (isFb) "" else referer.trim()
        val reqHeaders = mutableMapOf("User-Agent" to CHROME_UA)
        if (effectiveReferer.isNotBlank()) {
            reqHeaders["Referer"] = effectiveReferer
            val needsOrigin = !isFb && !isTikTok && (
                effectiveReferer.contains("streamc", ignoreCase = true) ||
                    streamUrl.contains("streamc", ignoreCase = true) ||
                    effectiveReferer.contains("streamrpt", ignoreCase = true) ||
                    streamUrl.contains("streamrpt", ignoreCase = true)
                )
            if (needsOrigin) {
                originOf(effectiveReferer)?.let { reqHeaders["Origin"] = it }
            }
        }
        return effectiveReferer to reqHeaders
    }

    private fun qualityFromLabel(label: String, url: String = ""): Int {
        return when (resolutionFromHint(label, url)) {
            4320, 2160 -> Qualities.P2160.value
            1440 -> 1440
            1080 -> Qualities.P1080.value
            720 -> Qualities.P720.value
            480 -> Qualities.P480.value
            360 -> Qualities.P360.value
            else -> if (label.contains("hd", true)) Qualities.P720.value else Qualities.Unknown.value
        }
    }

    private fun getServerPriority(label: String, srcUrl: String, streamUrl: String = ""): Int {
        val trimmed = label.trim()
        val hintUrl = streamUrl.ifBlank { srcUrl }
        val tierScore = when (resolutionFromHint(trimmed, hintUrl)) {
            4320 -> 650
            2160 -> 600
            1440 -> 500
            1080 -> 400
            720 -> 300
            480 -> 100
            360 -> 0
            else -> if (trimmed.contains("hd", ignoreCase = true)) 240 else 200
        }
        val flags = classifyFlags(label, srcUrl, streamUrl)
        val cdnScore = when {
            flags.isFb -> 50
            flags.isTikTok -> 45
            flags.isDrive -> 40
            flags.isStreamc -> 25
            else -> 10 // Defifa / mirror dự phòng
        }
        // Khoảng cách 100 giữa các mức chất lượng đảm bảo CDN score (10..50) không bao giờ đảo thứ tự 4K > 2K > 1080/FHD > 720 > HD > 480 > 360
        return tierScore + cdnScore
    }

    private fun isTrailerServer(rawLabel: String, srcUrl: String): Boolean {
        return rawLabel.contains("trailer", ignoreCase = true) ||
            srcUrl.contains("facebook.com/plugins/video.php", ignoreCase = true) ||
            srcUrl.contains("facebook.com/reel", ignoreCase = true)
    }

    private fun baseTierKey(rawLabel: String): String {
        return rawLabel.trim().removeSuffix("-").removeSuffix("+").trim().lowercase()
    }

    private fun normalizedTierKey(rawLabel: String, url: String = ""): String {
        val res = resolutionFromHint(rawLabel, url)
        if (res > 0) return "res:$res"
        var key = baseTierKey(rawLabel)
        var prev: String
        do {
            prev = key
            key = key.replace(tierNoiseSuffixRegex, "").trim()
        } while (key != prev && key.isNotEmpty())
        return if (key.isNotBlank()) "lbl:$key" else ""
    }

    private data class ServerFlags(
        val isFb: Boolean,
        val isTikTok: Boolean,
        val isDrive: Boolean,
        val isStreamc: Boolean,
        val isDefifa: Boolean
    )

    private fun classifyFlags(rawLabel: String, srcUrl: String, streamUrl: String): ServerFlags {
        val trimmed = rawLabel.trim()
        val isFb = streamUrl.contains("fbcdn.net", ignoreCase = true) ||
            srcUrl.contains("play-fb", ignoreCase = true) ||
            srcUrl.contains("fbcdn.net", ignoreCase = true)
        val isStreamc = !isFb && srcUrl.contains("streamc", ignoreCase = true)
        val isDriveHint = trimmed.endsWith("+") ||
            srcUrl.contains("/embed/", ignoreCase = true) ||
            streamUrl.contains("storage=drive", ignoreCase = true)
        val isTikTok = !isFb && !isStreamc && (
            isTikTokHost(streamUrl) ||
                isTikTokHost(srcUrl) ||
                (!isDriveHint &&
                    trimmed.endsWith("-") &&
                    !streamUrl.contains("defifa", ignoreCase = true) &&
                    !isExternalExtractorUrl(srcUrl))
            )
        val isDrive = !isFb && !isStreamc && !isTikTok && isDriveHint
        val isDefifa = !isFb && !isStreamc && !isTikTok && !isDrive && (
            srcUrl.contains("streamrpt", ignoreCase = true) ||
                streamUrl.contains("streamrpt", ignoreCase = true)
            )
        return ServerFlags(isFb, isTikTok, isDrive, isStreamc, isDefifa)
    }

    private fun hasOnlyTrailerServers(servers: List<Pair<String, String>>): Boolean {
        return servers.isNotEmpty() && servers.all { (label, src) -> isTrailerServer(label, src) }
    }

    private fun classifyServer(
        rawLabel: String,
        srcUrl: String,
        streamUrl: String,
        hasHybridMirror: Boolean = false
    ): Pair<String, Int> {
        val cleanName = rawLabel.trim().removeSuffix("-").removeSuffix("+").trim()
        val flags = classifyFlags(rawLabel, srcUrl, streamUrl)

        val serverLabel = when {
            flags.isFb -> {
                val tag = if (cleanName.isNotBlank()) cleanName else "HD"
                "$tag [FB CDN - Siêu Mượt]"
            }
            flags.isTikTok -> if (hasHybridMirror) "$cleanName [TikTok + Dự phòng]" else "$cleanName [TikTok CDN - Nhanh]"
            flags.isDrive -> "$cleanName [Google Drive - Nhanh]"
            flags.isStreamc -> "$cleanName [StreamC]"
            flags.isDefifa -> "$cleanName [Defifa - Dự phòng]"
            else -> cleanName.ifBlank { "Server" }
        }

        val resolvedQ = qualityFromLabel(cleanName, streamUrl)
        val rawQuality = if (resolvedQ != Qualities.Unknown.value) {
            resolvedQ
        } else {
            when (resolutionFromHint(rawLabel, streamUrl)) {
                4320, 2160 -> Qualities.P2160.value
                1440 -> 1440
                1080 -> Qualities.P1080.value
                720 -> Qualities.P720.value
                480 -> Qualities.P480.value
                360 -> Qualities.P360.value
                else -> if (flags.isFb || flags.isTikTok) Qualities.P1080.value else Qualities.Unknown.value
            }
        }
        // Giữ nguyên độ phân giải thật (4K=2160, 2K=1440, FHD/1080=1080) để không bị rớt thẳng xuống HD 720p
        return Pair(serverLabel, rawQuality)
    }

    private val htmlDataStreamAttrRegex = Regex("""data-(?:stream-url|stream)=["']([^"']+)["']""", RegexOption.IGNORE_CASE)
    private val htmlDataUrlAttrRegex = Regex("""data-url=["']([^"']+)["']""", RegexOption.IGNORE_CASE)
    private val htmlDataObfRegex = Regex("""data-obf=["']([^"']+)["']""", RegexOption.IGNORE_CASE)
    private val htmlCcccVarRegex = Regex("""\b(?:var|let|const)?\s*cccc\s*=\s*["']([^"']+)["']""", RegexOption.IGNORE_CASE)
    private val htmlM3u8UrlTemplateRegex = Regex("""\bm3u8Url\s*=\s*[`"']([^`"']+)[`"']""", RegexOption.IGNORE_CASE)
    private val htmlStoragePlaceholderRegex = Regex("""\$\{\s*storage\s*\}""", RegexOption.IGNORE_CASE)
    private val urlStorageParamRegex = Regex("""[?&]storage=([^&#]+)""", RegexOption.IGNORE_CASE)
    private val htmlStorageDefaultRegex = Regex("""urlParams\.get\(['"]storage['"]\)\s*\|\|\s*['"]([^'"]+)['"]""")
    private val htmlStreamUrlVarRegex = Regex("""\b(?:window\.)?(?:streamURL|videoUrl|playUrl|hlsUrl)\s*=\s*["']([^"']+)["']""", RegexOption.IGNORE_CASE)
    private val htmlSourceVideoSrcRegex = Regex("""<(?:source|video)[^>]+src=["']([^"']+)["']""", RegexOption.IGNORE_CASE)
    private val htmlSourcesArrayRegex = Regex("""["']?sources["']?\s*:\s*\[([^\]]*)\]""", RegexOption.IGNORE_CASE)
    private val htmlSourceObjRegex = Regex("""\{([^}]*)\}""")
    private val htmlSourceObjUrlRegex = Regex("""["']?(?:file|src|url)["']?\s*:\s*["']([^"']+)["']""", RegexOption.IGNORE_CASE)
    private val htmlSourceObjLabelRegex = Regex(
        """["']?(?:label|quality|res(?:olution)?|name)["']?\s*:\s*(?:["']([^"']+)["']|(\d{3,4}p?))""",
        RegexOption.IGNORE_CASE
    )
    private val htmlJsonMediaUrlRegex = Regex(
        """["']?(?:file|src|url|stream_url|hls|videoUrl|playUrl|link_m3u8|link_embed)["']?\s*:\s*["']([^"']+\.(?:m3u8|mpd|mp4|mkv|webm)[^"']*)["']""",
        RegexOption.IGNORE_CASE
    )
    private val htmlRawMediaUrlRegex = Regex(
        """["']((?:https?:)?\\?/\\?/[a-z0-9.-]+(?::\d+)?\\?/[^"'\s]+\.(?:m3u8|mpd|mp4)(?:\?[^"'\s]*)?)["']""",
        RegexOption.IGNORE_CASE
    )
    private val obfUrlKeys = arrayOf("pU", "sU", "primaryUrl", "secondaryUrl", "m3u8", "stream", "url", "file", "src", "link")

    private fun looksLikeStreamUrl(url: String): Boolean {
        val path = url.substringBefore('?').substringBefore('#').lowercase()
        return path.endsWith(".m3u8") ||
            path.endsWith(".mpd") ||
            path.endsWith(".mp4") ||
            path.endsWith(".mkv") ||
            path.endsWith(".webm") ||
            url.contains(".m3u8", ignoreCase = true) ||
            url.contains("/hls", ignoreCase = true) ||
            url.contains("/playlist", ignoreCase = true) ||
            url.contains("/manifest", ignoreCase = true) ||
            url.contains("/eyJ") ||
            isTikTokHost(url) ||
            url.contains("fbcdn.net", ignoreCase = true)
    }

    private fun pickBestStreamMatch(srcUrl: String, candidates: Sequence<Pair<String?, String>>): String? {
        var bestUrl: String? = null
        var bestScore = Int.MIN_VALUE
        for ((hint, raw) in candidates) {
            val normalized = normalizeExtractedUrl(srcUrl, raw) ?: continue
            val isPreview = hint != null && (
                hint.contains("trailer", ignoreCase = true) ||
                    hint.contains("preview", ignoreCase = true)
                )
            val score = if (isPreview) -100 else resolutionFromHint(hint, normalized)
            if (bestUrl == null || score > bestScore) {
                bestUrl = normalized
                bestScore = score
            }
        }
        return bestUrl
    }

    private fun extractStreamUrlFromHtml(srcUrl: String, html: String): String? {
        if (html.isBlank()) return null

        for (m in htmlDataStreamAttrRegex.findAll(html)) {
            m.groupValues.getOrNull(1)?.let { raw ->
                normalizeExtractedUrl(srcUrl, raw)?.let { return it }
            }
        }

        for (m in htmlDataUrlAttrRegex.findAll(html)) {
            m.groupValues.getOrNull(1)?.let { raw ->
                normalizeExtractedUrl(srcUrl, raw)?.takeIf { looksLikeStreamUrl(it) }?.let { return it }
            }
        }

        for (m in htmlDataObfRegex.findAll(html)) {
            val b64 = m.groupValues.getOrNull(1) ?: continue
            try {
                val json = JSONObject(decodeBase64(b64))
                for (key in obfUrlKeys) {
                    normalizeExtractedUrl(srcUrl, json.str(key))?.let { return it }
                }
            } catch (_: Exception) {
            }
        }

        htmlCcccVarRegex.find(html)?.groupValues?.getOrNull(1)?.let { raw ->
            normalizeExtractedUrl(srcUrl, raw)?.let { return it }
        }

        htmlM3u8UrlTemplateRegex.find(html)?.groupValues?.getOrNull(1)?.let { template ->
            val storage = urlStorageParamRegex.find(srcUrl)?.groupValues?.getOrNull(1)
                ?: htmlStorageDefaultRegex.find(html)?.groupValues?.getOrNull(1)
                ?: "drive"
            val expanded = htmlStoragePlaceholderRegex.replace(template) { storage }
            normalizeExtractedUrl(srcUrl, expanded)?.let { return it }
        }

        htmlStreamUrlVarRegex.find(html)?.groupValues?.getOrNull(1)?.let { raw ->
            normalizeExtractedUrl(srcUrl, raw)?.let { return it }
        }

        pickBestStreamMatch(
            srcUrl,
            htmlSourceVideoSrcRegex.findAll(html).mapNotNull { m ->
                m.groupValues.getOrNull(1)?.let { null to it }
            }
        )?.let { return it }

        val sourcesPairs = htmlSourcesArrayRegex.findAll(html).flatMap { arrMatch ->
            val body = arrMatch.groupValues.getOrNull(1).orEmpty()
            htmlSourceObjRegex.findAll(body).mapNotNull { objMatch ->
                val objText = objMatch.groupValues.getOrNull(1).orEmpty()
                val url = htmlSourceObjUrlRegex.find(objText)?.groupValues?.getOrNull(1) ?: return@mapNotNull null
                val lblMatch = htmlSourceObjLabelRegex.find(objText)
                val lbl = lblMatch?.groupValues?.getOrNull(1)?.ifEmpty { null }
                    ?: lblMatch?.groupValues?.getOrNull(2)?.ifEmpty { null }
                lbl to url
            }
        }
        pickBestStreamMatch(srcUrl, sourcesPairs)?.let { return it }

        pickBestStreamMatch(
            srcUrl,
            htmlJsonMediaUrlRegex.findAll(html).mapNotNull { m ->
                m.groupValues.getOrNull(1)?.let { null to it }
            }
        )?.let { return it }

        pickBestStreamMatch(
            srcUrl,
            htmlRawMediaUrlRegex.findAll(html).mapNotNull { m ->
                m.groupValues.getOrNull(1)?.let { null to it }
            }
        )?.let { return it }

        return null
    }

    private fun extractHeaderIgnoreCase(headers: Map<String, String>, name: String): String? =
        headers.entries.firstOrNull { it.key.equals(name, ignoreCase = true) }
            ?.value?.trim()?.takeIf { it.isNotEmpty() }

    private fun hasStreamProofHeaders(headers: Map<String, String>): Boolean =
        headers.keys.any {
            it.equals("X-Stream-Proof", ignoreCase = true) ||
                it.equals("X-Stream-Ticket", ignoreCase = true)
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
        prefetchedFallbackPlaylist: String? = null,
        forceType: ExtractorLinkType? = null,
        extraHeaders: Map<String, String> = emptyMap()
    ) {
        val type = effectiveStreamType(streamUrl, forceType)
        val isM3u8 = type == ExtractorLinkType.M3U8
        val (effectiveReferer, baseHeaders) = buildStreamHeaders(streamUrl, referer)
        val reqHeaders = if (extraHeaders.isEmpty()) {
            baseHeaders
        } else {
            val merged = LinkedHashMap<String, String>(baseHeaders)
            for ((k, v) in extraHeaders) {
                if (v.isBlank()) continue
                if (k.equals("User-Agent", ignoreCase = true) ||
                    k.equals("Referer", ignoreCase = true) ||
                    k.equals("Origin", ignoreCase = true) ||
                    k.equals("Connection", ignoreCase = true) ||
                    k.equals("Keep-Alive", ignoreCase = true) ||
                    k.equals("Transfer-Encoding", ignoreCase = true)
                ) {
                    continue
                }
                merged[k] = v
            }
            if (!merged.containsKey("Origin") &&
                effectiveReferer.isNotBlank() &&
                hasStreamProofHeaders(extraHeaders)
            ) {
                val originVal = extractHeaderIgnoreCase(extraHeaders, "Origin") ?: originOf(effectiveReferer)
                if (!originVal.isNullOrBlank()) {
                    merged["Origin"] = originVal
                }
            }
            merged
        }

        val validFallbackUrl = fallbackUrl?.takeIf { it.isNotBlank() && it != streamUrl }
        val fbHeaders = if (validFallbackUrl != null) {
            buildStreamHeaders(validFallbackUrl, fallbackReferer).second
        } else null
        val validFallbackPlaylist = if (validFallbackUrl != null) prefetchedFallbackPlaylist else null

        val playUrl = if (isM3u8 && !isCasting) {
            HlsStreamProxy.wrapM3u8(
                upstreamUrl = streamUrl,
                headers = reqHeaders,
                baseClient = dohClient,
                prewarm = prewarm,
                prefetchedPlaylist = prefetchedPlaylist,
                fallbackUrl = validFallbackUrl,
                fallbackHeaders = fbHeaders,
                prefetchedFallbackPlaylist = validFallbackPlaylist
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
        val isDefifa: Boolean = false,
        val isDegraded: Boolean = false,
        val probeFailed: Boolean = false,
        val forceType: ExtractorLinkType? = null,
        val extraHeaders: Map<String, String> = emptyMap()
    )

    private data class SingleResolveResult(
        val streamUrl: String,
        val referer: String,
        val prefetchedPlaylist: String? = null,
        val forceType: ExtractorLinkType? = null,
        val probeFailed: Boolean = false,
        val extraHeaders: Map<String, String> = emptyMap()
    )

    private data class BoundedReadResult(
        val text: String,
        val overflowed: Boolean = false,
        val isM3u8Prefix: Boolean = false
    )

    private val LINK_CACHE_TTL_MS = 2 * 60 * 1000L
    private val LINK_CACHE_S02D_TTL_MS = 60 * 1000L
    private val WATCH_SERVERS_CACHE_TTL_MS = 15 * 60 * 1000L
    private val MAX_LINK_CACHE = 120
    private val MAX_WATCH_SERVERS_CACHE = 60

    private val emitLock = Any()
    private val linkCache = ConcurrentHashMap<String, Pair<Long, List<ResolvedLink>>>()
    private val watchServersCache = ConcurrentHashMap<String, Pair<Long, List<Pair<String, String>>>>()

    private fun <T> pruneCache(
        cache: ConcurrentHashMap<String, Pair<Long, T>>,
        maxSize: Int,
        ttlMs: Long,
        now: Long = System.currentTimeMillis()
    ) {
        if (cache.size < maxSize) return
        for ((k, v) in cache.entries.toList()) {
            if (now < v.first || now - v.first >= ttlMs) cache.remove(k, v)
        }
        if (cache.size >= maxSize) {
            val dropCount = (cache.size - maxSize) + (maxSize / 4).coerceAtLeast(1)
            cache.entries.sortedBy { it.value.first }.take(dropCount).forEach { cache.remove(it.key, it.value) }
        }
    }

    private fun readBodyBoundedResult(resp: okhttp3.Response, maxBytes: Int = 1024 * 1024): BoundedReadResult {
        val body = resp.body ?: return BoundedReadResult("")
        val headerLen = resp.header("Content-Length")?.trim()?.toLongOrNull() ?: -1L
        val bodyLen = body.contentLength()
        val declaredLen = if (headerLen >= 0L) headerLen else bodyLen
        val stream = body.byteStream()
        if (declaredLen > maxBytes.toLong()) {
            val peek = ByteArray(64)
            var peekRead = 0
            while (peekRead < peek.size) {
                val n = stream.read(peek, peekRead, peek.size - peekRead)
                if (n <= 0) break
                peekRead += n
            }
            val head = if (peekRead > 0) String(peek, 0, peekRead, Charsets.UTF_8).removePrefix("\uFEFF").trimStart() else ""
            return BoundedReadResult("", overflowed = true, isM3u8Prefix = head.startsWith("#EXTM3U", ignoreCase = true))
        }
        val initialCap = if (declaredLen in 1L..maxBytes.toLong()) declaredLen.toInt() else minOf(maxBytes, 16 * 1024)
        val out = java.io.ByteArrayOutputStream(initialCap)
        val buf = ByteArray(8192)
        val prefixBuf = ByteArray(64)
        var prefixLen = 0
        var total = 0
        var isM3u8Prefix = false
        var checkedPrefix = false
        while (true) {
            val n = stream.read(buf)
            if (n <= 0) break
            if (!checkedPrefix && prefixLen < prefixBuf.size) {
                val copyLen = minOf(n, prefixBuf.size - prefixLen)
                System.arraycopy(buf, 0, prefixBuf, prefixLen, copyLen)
                prefixLen += copyLen
                if (prefixLen >= 16) {
                    val sample = String(prefixBuf, 0, prefixLen, Charsets.UTF_8)
                    isM3u8Prefix = sample.removePrefix("\uFEFF").trimStart().startsWith("#EXTM3U", ignoreCase = true)
                    checkedPrefix = true
                }
            }
            total += n
            if (total > maxBytes) {
                if (!checkedPrefix && prefixLen > 0) {
                    val sample = String(prefixBuf, 0, prefixLen, Charsets.UTF_8)
                    isM3u8Prefix = sample.removePrefix("\uFEFF").trimStart().startsWith("#EXTM3U", ignoreCase = true)
                }
                return BoundedReadResult("", overflowed = true, isM3u8Prefix = isM3u8Prefix)
            }
            out.write(buf, 0, n)
        }
        return BoundedReadResult(out.toString(Charsets.UTF_8.name()))
    }

    private fun readBodyBounded(resp: okhttp3.Response, maxBytes: Int = 1024 * 1024): String =
        readBodyBoundedResult(resp, maxBytes).text

    private val playlistUriRegex = Regex("URI=\"([^\"]+)\"", RegexOption.IGNORE_CASE)

    private fun playlistHasRelativeUri(plText: String): Boolean {
        for (rawLine in plText.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            if (line.startsWith("#")) {
                if (line.startsWith("#EXT-X-KEY", ignoreCase = true) ||
                    line.startsWith("#EXT-X-MAP", ignoreCase = true) ||
                    line.startsWith("#EXT-X-MEDIA", ignoreCase = true)
                ) {
                    val uri = playlistUriRegex.find(line)?.groupValues?.getOrNull(1)?.trim()
                    if (!uri.isNullOrEmpty() && !uri.startsWith("http://", true) && !uri.startsWith("https://", true)) {
                        return true
                    }
                }
                continue
            }
            if (!line.startsWith("http://", true) && !line.startsWith("https://", true)) {
                return true
            }
        }
        return false
    }

    private fun urlDirBase(url: String): String {
        val noQuery = url.substringBefore('?').substringBefore('#')
        val schemeEnd = noQuery.indexOf("://")
        val pathStart = if (schemeEnd >= 0) noQuery.indexOf('/', schemeEnd + 3) else -1
        return if (pathStart < 0) "$noQuery/" else noQuery.substring(0, noQuery.lastIndexOf('/') + 1)
    }

    private fun isUsableM3u8(plText: String): Boolean {
        val cleaned = plText.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (!cleaned.startsWith("#EXTM3U", ignoreCase = true)) return false
        if (cleaned.contains("#ENC-AESGCM", ignoreCase = true)) return false
        return cleaned.lineSequence().any {
            val t = it.trim()
            t.isNotEmpty() && !t.startsWith("#")
        }
    }

    private fun safePrefetchedPlaylist(requestUrl: String, finalUrl: String, plText: String): String? {
        val cleaned = plText.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (!isUsableM3u8(cleaned)) return null
        if (urlDirBase(requestUrl) != urlDirBase(finalUrl) && playlistHasRelativeUri(cleaned)) {
            return null
        }
        return cleaned
    }

    /** Trích xuất danh sách (tên server, srcUrl) đã sắp xếp theo độ ưu tiên từ HTML trang xem phim. */
    private fun parseServerPairs(doc: Document): List<Pair<String, String>> {
        val primaryElements = doc.select(
            "#list_sv a[data-src], #list_sv button[data-src], " +
            ".list-severs a[data-src], a.btn3dsv[data-src]"
        )
        val serverElements = if (primaryElements.isNotEmpty()) {
            primaryElements
        } else {
            doc.select(
                "a[data-src], button[data-src], " +
                    "#list_sv a[data-url], #list_sv button[data-url], " +
                    ".list-severs a[data-url], .list-severs button[data-url]"
            )
        }
        val parsed = serverElements.mapNotNull { el ->
            val rawSrc = el.attr("data-src").ifBlank { el.attr("data-url") }.ifBlank { el.attr("data-href") }.trim()
            val rawPath = rawSrc.substringBefore('?').substringBefore('#')
            if (!isValidHref(rawSrc) ||
                rawSrc.contains("/storage/", ignoreCase = true) ||
                imageUrlRegex.containsMatchIn(rawPath)
            ) {
                return@mapNotNull null
            }
            val src = fixUrlNull(rawSrc)
            if (src.isNullOrBlank()) {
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
        val now = System.currentTimeMillis()
        pruneCache(watchServersCache, MAX_WATCH_SERVERS_CACHE, WATCH_SERVERS_CACHE_TTL_MS, now)
        val entry = now to parsed
        watchServersCache[watchUrl.trimEnd('/')] = entry
        doc.selectFirst("#episodes-content a.ep-item.active")?.attr("href")
            ?.takeIf { isValidHref(it) }
            ?.let { fixUrlNull(normalizeDomainUrl(it))?.trimEnd('/') }
            ?.takeIf { it.isNotBlank() }
            ?.let { watchServersCache[it] = entry }
        return parsed
    }

    private fun isFastServerPair(rawLabel: String, srcUrl: String): Boolean {
        val trimmed = rawLabel.trim()
        return trimmed.endsWith("-") ||
            trimmed.endsWith("+") ||
            srcUrl.contains("/embed/", true) ||
            srcUrl.contains("play-fb", true) ||
            srcUrl.contains("fbcdn", true) ||
            isTikTokHost(srcUrl) ||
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

    private fun parseRetryAfterMs(headerVal: String?): Long? {
        val raw = headerVal?.trim().orEmpty()
        if (raw.isEmpty()) return null
        raw.toLongOrNull()?.let { secs ->
            if (secs <= 0L) return 0L
            return if (secs > 10_000L) 10_000_000L else secs * 1000L
        }
        val patterns = arrayOf(
            "EEE, dd MMM yyyy HH:mm:ss zzz",
            "EEEE, dd-MMM-yy HH:mm:ss zzz",
            "EEE MMM d HH:mm:ss yyyy"
        )
        for (pattern in patterns) {
            try {
                val fmt = java.text.SimpleDateFormat(pattern, java.util.Locale.US)
                fmt.timeZone = java.util.TimeZone.getTimeZone("GMT")
                val parsed = fmt.parse(raw) ?: continue
                return (parsed.time - System.currentTimeMillis()).coerceAtLeast(0L)
            } catch (_: Exception) {
            }
        }
        return null
    }

    private data class StreamcCheck(
        val ok: Boolean,
        val playlist: String?,
        val finalUrl: String,
        val referer: String,
        val forceType: ExtractorLinkType? = null
    )

    private fun applyStreamHeaders(
        reqBuilder: Request.Builder,
        ref: String,
        extraHeaders: Map<String, String>
    ) {
        val originVal = if (ref.isNotBlank()) {
            reqBuilder.header("Referer", ref)
            extractHeaderIgnoreCase(extraHeaders, "Origin") ?: originOf(ref)
        } else {
            null
        }
        if (!originVal.isNullOrBlank()) {
            reqBuilder.header("Origin", originVal)
        }
        for ((k, v) in extraHeaders) {
            if (v.isBlank()) continue
            if (k.equals("User-Agent", ignoreCase = true) ||
                k.equals("Referer", ignoreCase = true) ||
                k.equals("Origin", ignoreCase = true) ||
                k.equals("Connection", ignoreCase = true) ||
                k.equals("Keep-Alive", ignoreCase = true) ||
                k.equals("Transfer-Encoding", ignoreCase = true)
            ) {
                continue
            }
            reqBuilder.header(k, v)
        }
    }

    private suspend fun probeStreamcOnce(
        resolved: String,
        ref: String,
        extraHeaders: Map<String, String> = emptyMap()
    ): Pair<Int, StreamcCheck> =
        withContext(Dispatchers.IO) {
            val reqBuilder = Request.Builder()
                .url(resolved)
                .header("User-Agent", CHROME_UA)
            applyStreamHeaders(reqBuilder, ref, extraHeaders)
            val call = probeClient.newCall(reqBuilder.build())
            val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
                if (cause != null) call.cancel()
            }
            try {
                call.execute().use { resp ->
                    val code = resp.code
                    val finalUrl = resp.request.url.toString()
                    if (code == 401 || code == 403 || code == 404 || code == 410) {
                        return@use code to StreamcCheck(false, null, resolved, ref)
                    }
                    if (!resp.isSuccessful) {
                        return@use code to StreamcCheck(true, null, resolved, ref)
                    }
                    val ct = resp.header("Content-Type")?.lowercase().orEmpty()
                    val isOctet = ct.startsWith("application/octet-stream") || ct.startsWith("binary/octet-stream")
                    val isVideoUrl = (detectStreamType(finalUrl) == ExtractorLinkType.VIDEO ||
                        detectStreamType(resolved) == ExtractorLinkType.VIDEO) &&
                        !finalUrl.contains(".m3u8", ignoreCase = true)
                    if (isDirectVideoContentType(ct) ||
                        (ct.startsWith("video/") && !ct.contains("mpegurl")) ||
                        (isOctet && isVideoUrl)
                    ) {
                        val chosenUrl = if (isDirectVideoContentType(ct) && !finalUrl.contains(".m3u8", ignoreCase = true)) {
                            finalUrl
                        } else if (detectStreamType(finalUrl) == ExtractorLinkType.VIDEO) {
                            finalUrl
                        } else {
                            resolved
                        }
                        return@use code to StreamcCheck(true, null, chosenUrl, ref, ExtractorLinkType.VIDEO)
                    }
                    if (ct.startsWith("text/html") ||
                        ct.contains("application/json") ||
                        ct.startsWith("application/xml") ||
                        ct.startsWith("text/xml")
                    ) {
                        return@use code to StreamcCheck(false, null, finalUrl, ref)
                    }
                    val bodyRes = readBodyBoundedResult(resp, 2 * 1024 * 1024)
                    if (bodyRes.overflowed) {
                        return@use if (bodyRes.isM3u8Prefix || ct.contains("mpegurl")) {
                            code to StreamcCheck(
                                ok = true,
                                playlist = null,
                                finalUrl = finalUrl,
                                referer = ref,
                                forceType = ExtractorLinkType.M3U8
                            )
                        } else {
                            code to StreamcCheck(false, null, finalUrl, ref)
                        }
                    }
                    val cleaned = bodyRes.text.trimStart { it.isWhitespace() || it == '\uFEFF' }
                    if (cleaned.isBlank() || !isUsableM3u8(cleaned)) {
                        return@use code to StreamcCheck(false, null, finalUrl, ref)
                    }
                    code to StreamcCheck(
                        ok = true,
                        playlist = safePrefetchedPlaylist(finalUrl, finalUrl, cleaned),
                        finalUrl = finalUrl,
                        referer = ref,
                        forceType = ExtractorLinkType.M3U8
                    )
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                coroutineContext.ensureActive()
                0 to StreamcCheck(true, null, resolved, ref)
            } finally {
                cancelHandle?.dispose()
            }
        }

    private suspend fun probeStreamcSegmentOnce(
        segUrl: String,
        ref: String,
        extraHeaders: Map<String, String>
    ): Pair<Int, Boolean> =
        withContext(Dispatchers.IO) {
            val reqBuilder = Request.Builder()
                .url(segUrl)
                .header("User-Agent", CHROME_UA)
                .header("Range", "bytes=0-1023")
            applyStreamHeaders(reqBuilder, ref, extraHeaders)
            val call = probeClient.newCall(reqBuilder.build())
            val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
                if (cause != null) call.cancel()
            }
            try {
                call.execute().use { resp ->
                    val code = resp.code
                    if (code == 401 || code == 403 || code == 404 || code == 410) {
                        return@use code to false
                    }
                    if (!resp.isSuccessful) {
                        return@use code to true
                    }
                    val ct = resp.header("Content-Type")?.lowercase().orEmpty()
                    if (ct.startsWith("text/html") ||
                        ct.contains("application/json") ||
                        ct.startsWith("application/xml") ||
                        ct.startsWith("text/xml")
                    ) {
                        return@use code to false
                    }
                    val totalLen = if (code == 206) {
                        val crTotal = resp.header("Content-Range")
                            ?.substringAfter('/', "")
                            ?.trim()
                        if (crTotal.isNullOrEmpty() || crTotal == "*") -1L else crTotal.toLongOrNull() ?: -1L
                    } else {
                        resp.header("Content-Length")?.trim()?.toLongOrNull() ?: -1L
                    }
                    if (totalLen in 0..1024L) return@use code to false
                    val shouldInspectPrefix = code == 206 ||
                        totalLen < 0L ||
                        totalLen <= 262_144L ||
                        ct.startsWith("text/") ||
                        ct.startsWith("image/")
                    if (shouldInspectPrefix) {
                        val bodyStream = resp.body?.byteStream() ?: return@use code to false
                        val (buf, read) = readPrefixBytes(bodyStream, 128)
                        if (read <= 0 || isErrorPayloadPrefix(buf, read) || (ct.startsWith("image/") && read < 128)) {
                            return@use code to false
                        }
                    }
                    code to true
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                coroutineContext.ensureActive()
                0 to true
            } finally {
                cancelHandle?.dispose()
            }
        }

    private suspend fun probeStreamcMedia(
        playlistUrl: String,
        ref: String,
        playlistText: String,
        extraHeaders: Map<String, String>
    ): Boolean {
        val cleanPl = playlistText.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (!isUsableM3u8(cleanPl)) return false
        var mediaBaseUrl = playlistUrl
        var mediaPl = cleanPl
        if (cleanPl.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
            val variantUrl = extractBestVariantUrl(cleanPl, playlistUrl) ?: return false
            val (_, vCheck) = probeStreamcOnce(variantUrl, ref, extraHeaders)
            if (!vCheck.ok) return false
            val vText = vCheck.playlist
            if (vText.isNullOrBlank()) return true
            mediaBaseUrl = vCheck.finalUrl
            mediaPl = vText
        }
        val base = mediaBaseUrl.toHttpUrlOrNull()
        val firstSeg = mediaPl.lineSequence()
            .map { it.trim() }
            .firstOrNull { it.isNotEmpty() && !it.startsWith("#") }
            ?.let { raw ->
                if (raw.startsWith("http://", true) || raw.startsWith("https://", true)) raw
                else base?.resolve(raw)?.toString() ?: raw
            } ?: return false
        return probeStreamcSegmentOnce(firstSeg, ref, extraHeaders).second
    }

    private suspend fun probeStreamcCandidate(
        resolved: String,
        srcUrl: String,
        extraHeaders: Map<String, String> = emptyMap()
    ): StreamcCheck {
        val (firstCode, firstRes) = probeStreamcOnce(resolved, srcUrl, extraHeaders)
        if (!firstRes.ok && (firstCode == 401 || firstCode == 403)) {
            val mainRef = "${mainUrl.trimEnd('/')}/"
            if (originOf(mainRef) != originOf(srcUrl)) {
                val (_, mainRes) = probeStreamcOnce(resolved, mainRef, extraHeaders)
                if (mainRes.ok) return mainRes
            }
            val (_, bareRes) = probeStreamcOnce(resolved, "", extraHeaders)
            if (bareRes.ok) return bareRes
        }
        return firstRes
    }

    private suspend fun resolveStreamcWithValidation(srcUrl: String): SingleResolveResult? {
        val wasCached = StreamcDecryptor.isCached(srcUrl)
        val resolvedObj = StreamcDecryptor.resolvePlaylist(http, srcUrl, mainUrl) ?: return null
        val firstHdrs = resolvedObj.headers
        val firstRef = extractHeaderIgnoreCase(firstHdrs, "Referer") ?: srcUrl
        val firstPlaylist = resolvedObj.playlistText
        if (!firstPlaylist.isNullOrBlank() && isUsableM3u8(firstPlaylist)) {
            val mediaOk = probeStreamcMedia(resolvedObj.url, firstRef, firstPlaylist, firstHdrs)
            if (mediaOk || !wasCached) {
                return SingleResolveResult(
                    streamUrl = resolvedObj.url,
                    referer = firstRef,
                    prefetchedPlaylist = firstPlaylist,
                    forceType = ExtractorLinkType.M3U8,
                    probeFailed = !mediaOk,
                    extraHeaders = firstHdrs
                )
            }
            StreamcDecryptor.invalidate(srcUrl)
            val refreshedObj = StreamcDecryptor.resolvePlaylist(http, srcUrl, mainUrl)
            if (refreshedObj != null) {
                val refreshedHdrs = refreshedObj.headers
                val refreshedRef = extractHeaderIgnoreCase(refreshedHdrs, "Referer") ?: srcUrl
                val refreshedPlaylist = refreshedObj.playlistText
                if (!refreshedPlaylist.isNullOrBlank() && isUsableM3u8(refreshedPlaylist)) {
                    val recheckOk = probeStreamcMedia(refreshedObj.url, refreshedRef, refreshedPlaylist, refreshedHdrs)
                    return SingleResolveResult(
                        streamUrl = refreshedObj.url,
                        referer = refreshedRef,
                        prefetchedPlaylist = refreshedPlaylist,
                        forceType = ExtractorLinkType.M3U8,
                        probeFailed = !recheckOk,
                        extraHeaders = refreshedHdrs
                    )
                }
                val recheck = probeStreamcCandidate(refreshedObj.url, refreshedRef, refreshedHdrs)
                return SingleResolveResult(
                    streamUrl = recheck.finalUrl,
                    referer = recheck.referer,
                    prefetchedPlaylist = if (recheck.ok) recheck.playlist else null,
                    forceType = recheck.forceType,
                    probeFailed = !recheck.ok,
                    extraHeaders = refreshedHdrs
                )
            }
            return SingleResolveResult(
                streamUrl = resolvedObj.url,
                referer = firstRef,
                prefetchedPlaylist = firstPlaylist,
                forceType = ExtractorLinkType.M3U8,
                probeFailed = true,
                extraHeaders = firstHdrs
            )
        }
        val resolved = resolvedObj.url
        val check = probeStreamcCandidate(resolved, firstRef, firstHdrs)
        if (!check.ok) {
            if (!wasCached) {
                return SingleResolveResult(check.finalUrl, check.referer, null, check.forceType, probeFailed = true, extraHeaders = firstHdrs)
            }
            StreamcDecryptor.invalidate(srcUrl)
            val refreshedObj = StreamcDecryptor.resolvePlaylist(http, srcUrl, mainUrl)
            val refreshedHdrs = refreshedObj?.headers.orEmpty()
            val refreshedRef = extractHeaderIgnoreCase(refreshedHdrs, "Referer") ?: srcUrl
            val refreshedPlaylist = refreshedObj?.playlistText
            if (refreshedObj != null && !refreshedPlaylist.isNullOrBlank() && isUsableM3u8(refreshedPlaylist)) {
                val recheckOk = probeStreamcMedia(refreshedObj.url, refreshedRef, refreshedPlaylist, refreshedHdrs)
                return SingleResolveResult(
                    streamUrl = refreshedObj.url,
                    referer = refreshedRef,
                    prefetchedPlaylist = refreshedPlaylist,
                    forceType = ExtractorLinkType.M3U8,
                    probeFailed = !recheckOk,
                    extraHeaders = refreshedHdrs
                )
            }
            val refreshed = refreshedObj?.url
            if (refreshed != null && (refreshed != resolved || refreshedHdrs != firstHdrs)) {
                val recheck = probeStreamcCandidate(refreshed, refreshedRef, refreshedHdrs)
                if (recheck.ok) {
                    return SingleResolveResult(recheck.finalUrl, recheck.referer, recheck.playlist, recheck.forceType, extraHeaders = refreshedHdrs)
                }
                return SingleResolveResult(recheck.finalUrl, recheck.referer, null, recheck.forceType, probeFailed = true, extraHeaders = refreshedHdrs)
            }
            // Giữ lại link đã giải mã làm phương án cuối khi probe bị Cloudflare/403 chặn (tránh báo Không tìm thấy liên kết)
            return SingleResolveResult(check.finalUrl, check.referer, null, check.forceType, probeFailed = true, extraHeaders = firstHdrs)
        }
        return SingleResolveResult(check.finalUrl, check.referer, check.playlist, check.forceType, extraHeaders = firstHdrs)
    }

    private suspend fun resolveSingleServerUrl(srcUrl: String): SingleResolveResult? {
        val cleanMainRef = "${mainUrl.trimEnd('/')}/"
        val srcPath = srcUrl.substringBefore('?').substringBefore('#').lowercase()
        return when {
            srcUrl.contains("streamc", ignoreCase = true) -> {
                resolveStreamcWithValidation(srcUrl)
            }
            !srcUrl.contains("streamrpt", ignoreCase = true) && (
                srcPath.endsWith(".mp4") ||
                    srcPath.endsWith(".mpd") ||
                    srcPath.endsWith(".mkv") ||
                    srcPath.endsWith(".webm") ||
                    srcPath.endsWith(".mov") ||
                    srcPath.endsWith(".flv")
                ) -> {
                SingleResolveResult(srcUrl, cleanMainRef, forceType = detectStreamType(srcUrl))
            }
            else -> {
                val isDefifaHint = srcUrl.contains("streamrpt", ignoreCase = true)
                var resText = ""
                var finalUrl = srcUrl
                var statusCode = 0
                var usedReferer = cleanMainRef
                var triedBareOnCrossOrigin = false
                for (attempt in 0 until 2) {
                    val startMs = System.currentTimeMillis()
                    val reqRef = usedReferer
                    val outcome = withContext(Dispatchers.IO) {
                        val reqBuilder = Request.Builder()
                            .url(srcUrl)
                            .header("User-Agent", CHROME_UA)
                        if (reqRef.isNotBlank()) reqBuilder.header("Referer", reqRef)
                        val call = resolveClient.newCall(reqBuilder.build())
                        val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
                            if (cause != null) call.cancel()
                        }
                        try {
                            call.execute().use { resp ->
                                val code = resp.code
                                val fUrl = resp.request.url.toString()
                                if (!resp.isSuccessful) {
                                    val retryAfter = if (code == 429 || code == 503) {
                                        parseRetryAfterMs(resp.header("Retry-After"))
                                    } else null
                                    Triple(code, "", fUrl to retryAfter)
                                } else {
                                    val ct = resp.header("Content-Type")?.lowercase().orEmpty()
                                    val isOctet = ct.startsWith("application/octet-stream") || ct.startsWith("binary/octet-stream")
                                    val isDirectVideo = (isDirectVideoContentType(ct) && !fUrl.contains(".m3u8", ignoreCase = true)) ||
                                        ((ct.startsWith("video/") && !ct.contains("mpegurl")) && detectStreamType(fUrl) == ExtractorLinkType.VIDEO) ||
                                        (isOctet && detectStreamType(fUrl) == ExtractorLinkType.VIDEO && !fUrl.contains(".m3u8", ignoreCase = true))
                                    if (isDirectVideo) {
                                        Triple(-2, "", fUrl to null)
                                    } else {
                                        val skipBody = (ct.startsWith("video/") && !ct.contains("mpegurl")) || ct.startsWith("image/")
                                        if (skipBody) {
                                            Triple(-4, "", fUrl to null)
                                        } else {
                                            val bodyRes = readBodyBoundedResult(resp, 2 * 1024 * 1024)
                                            if (bodyRes.overflowed) {
                                                if (bodyRes.isM3u8Prefix || ct.contains("mpegurl")) {
                                                    Triple(-3, "", fUrl to null)
                                                } else {
                                                    Triple(-4, "", fUrl to null)
                                                }
                                            } else {
                                                Triple(code, bodyRes.text, fUrl to null)
                                            }
                                        }
                                    }
                                }
                            }
                        } catch (e: CancellationException) {
                            throw e
                        } catch (_: java.net.ProtocolException) {
                            coroutineContext.ensureActive()
                            Triple(-1, "", srcUrl to null)
                        } catch (_: Exception) {
                            coroutineContext.ensureActive()
                            Triple(0, "", srcUrl to null)
                        } finally {
                            cancelHandle?.dispose()
                        }
                    }
                    statusCode = outcome.first
                    resText = outcome.second
                    finalUrl = outcome.third.first
                    val retryAfterMs = outcome.third.second
                    if (statusCode == -2) {
                        return SingleResolveResult(finalUrl, usedReferer, forceType = ExtractorLinkType.VIDEO)
                    }
                    if (statusCode == -3) {
                        return SingleResolveResult(finalUrl, usedReferer, prefetchedPlaylist = null, forceType = ExtractorLinkType.M3U8)
                    }
                    if (statusCode == -1 || statusCode == -4) return null
                    if (resText.isNotBlank()) break
                    if ((statusCode == 401 || statusCode == 403) &&
                        !triedBareOnCrossOrigin &&
                        usedReferer.isNotBlank() &&
                        originOf(finalUrl) != null &&
                        originOf(finalUrl) != originOf(cleanMainRef)
                    ) {
                        triedBareOnCrossOrigin = true
                        usedReferer = ""
                        continue
                    }
                    if (statusCode in 400..499 && statusCode != 408 && statusCode != 429) return null
                    if (retryAfterMs != null && retryAfterMs > 2500L) return null
                    val elapsedMs = System.currentTimeMillis() - startMs
                    if (statusCode == 0 && ((isDefifaHint && elapsedMs >= 1500L) || elapsedMs >= 2800L)) return null
                    if (attempt == 0) {
                        val waitMs = (retryAfterMs ?: if (statusCode == 429) 350L else 140L).coerceIn(140L, 1500L)
                        delay(waitMs)
                    }
                }
                if (resText.isBlank()) return null
                val cleanedText = resText.trimStart { it.isWhitespace() || it == '\uFEFF' }
                if (cleanedText.startsWith("#EXTM3U", ignoreCase = true)) {
                    if (!isUsableM3u8(cleanedText)) return null
                    SingleResolveResult(
                        streamUrl = finalUrl,
                        referer = usedReferer,
                        prefetchedPlaylist = safePrefetchedPlaylist(finalUrl, finalUrl, cleanedText),
                        forceType = ExtractorLinkType.M3U8
                    )
                } else {
                    val effectiveRef = when {
                        usedReferer.isBlank() -> ""
                        originOf(finalUrl) != null && originOf(finalUrl) != originOf(srcUrl) -> finalUrl
                        else -> srcUrl
                    }
                    extractStreamUrlFromHtml(finalUrl, resText)?.let { SingleResolveResult(it, effectiveRef) }
                }
            }
        }
    }

    private data class RawResolved(
        val rawLabel: String,
        val srcUrl: String,
        val streamUrl: String,
        val referer: String,
        val isTikTok: Boolean,
        val isDefifa: Boolean,
        val tierKey: String,
        val normTierKey: String,
        val prio: Int,
        val prefetchedPlaylist: String? = null,
        val forceType: ExtractorLinkType? = null,
        val probeFailed: Boolean = false,
        val extraHeaders: Map<String, String> = emptyMap()
    )

    private suspend fun resolveServerBatch(
        servers: List<Pair<String, String>>,
        allowGenericExtractor: Boolean,
        resolvedDataUrl: String,
        anyExternal: AtomicBoolean,
        safeSubtitleCallback: (SubtitleFile) -> Unit,
        safeCallback: (ExtractorLink) -> Unit,
        deferredExtractors: MutableList<String>? = null
    ): List<RawResolved> {
        val cleanMainRef = "${mainUrl.trimEnd('/')}/"
        val mainOrigin = originOf(cleanMainRef)
        val dataOrigin = originOf(resolvedDataUrl)
        return servers.mapBounded(5) { (rawLabel, srcUrl) ->
            try {
                if (isExternalExtractorUrl(srcUrl)) {
                    val extTimeout = if (anyExternal.get()) 4_000L else 8_000L
                    val extOk = try {
                        withTimeoutOrNull(extTimeout) {
                            loadExtractor(srcUrl, cleanMainRef, safeSubtitleCallback, safeCallback)
                        } == true
                    } catch (e: CancellationException) {
                        throw e
                    } catch (_: Exception) {
                        false
                    }
                    if (extOk) {
                        anyExternal.set(true)
                    }
                    return@mapBounded null
                }
                val res = resolveSingleServerUrl(srcUrl)
                if (res != null) {
                    val flags = classifyFlags(rawLabel, srcUrl, res.streamUrl)
                    val resolvedPrio = getServerPriority(rawLabel, srcUrl, res.streamUrl)
                    RawResolved(
                        rawLabel = rawLabel,
                        srcUrl = srcUrl,
                        streamUrl = res.streamUrl,
                        referer = res.referer,
                        isTikTok = flags.isTikTok,
                        isDefifa = flags.isDefifa,
                        tierKey = baseTierKey(rawLabel),
                        normTierKey = normalizedTierKey(rawLabel, res.streamUrl),
                        prio = resolvedPrio,
                        prefetchedPlaylist = res.prefetchedPlaylist,
                        forceType = res.forceType,
                        probeFailed = res.probeFailed,
                        extraHeaders = res.extraHeaders
                    )
                } else {
                    val srcOrigin = originOf(srcUrl)
                    val isOwnHost = srcOrigin != null && (srcOrigin == mainOrigin || srcOrigin == dataOrigin)
                    if (!isOwnHost &&
                        !srcUrl.contains("streamc", ignoreCase = true) &&
                        !srcUrl.contains("streamrpt", ignoreCase = true)
                    ) {
                        if (allowGenericExtractor) {
                            val extTimeout = if (anyExternal.get()) 4_000L else 8_000L
                            val extOk = try {
                                withTimeoutOrNull(extTimeout) {
                                    loadExtractor(srcUrl, resolvedDataUrl, safeSubtitleCallback, safeCallback)
                                } == true
                            } catch (e: CancellationException) {
                                throw e
                            } catch (_: Exception) {
                                false
                            }
                            if (extOk) {
                                anyExternal.set(true)
                            }
                        } else if (deferredExtractors != null) {
                            synchronized(deferredExtractors) {
                                if (srcUrl !in deferredExtractors) deferredExtractors.add(srcUrl)
                            }
                        }
                    }
                    null
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                null
            }
        }.filterNotNull()
    }

    override suspend fun loadLinks(
        data: String,
        isCasting: Boolean,
        subtitleCallback: (SubtitleFile) -> Unit,
        callback: (ExtractorLink) -> Unit
    ): Boolean {
        val targetData = normalizeDomainUrl(data)
        val targetKey = targetData.trimEnd('/')
        val now = System.currentTimeMillis()
        linkCache[targetKey]?.let { entry ->
            val (ts, cached) = entry
            val streamcStillValid = cached.all {
                !it.srcUrl.contains("streamc", ignoreCase = true) || StreamcDecryptor.isCached(it.srcUrl)
            }
            val effectiveTtl = if (cached.any { hasStreamProofHeaders(it.extraHeaders) }) {
                LINK_CACHE_S02D_TTL_MS
            } else {
                LINK_CACHE_TTL_MS
            }
            if (now >= ts && now - ts < effectiveTtl && cached.isNotEmpty() && streamcStillValid) {
                var prewarmedM3u8 = false
                for (link in cached) {
                    val isM3u8 = effectiveStreamType(link.streamUrl, link.forceType) == ExtractorLinkType.M3U8
                    val prewarm = isM3u8 && !prewarmedM3u8 && !isCasting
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
                        prefetchedFallbackPlaylist = link.prefetchedFallbackPlaylist,
                        forceType = link.forceType,
                        extraHeaders = link.extraHeaders
                    )
                }
                return true
            } else {
                linkCache.remove(targetKey, entry)
            }
        }

        var resolvedDataUrl = targetData
        val cachedServers = watchServersCache[targetKey]?.let { entry ->
            val (ts, list) = entry
            if (now >= ts && now - ts < WATCH_SERVERS_CACHE_TTL_MS && list.isNotEmpty()) {
                list
            } else {
                watchServersCache.remove(targetKey, entry)
                null
            }
        }
        val allServers = cachedServers ?: run {
            val doc = getDocumentWithDomainRetry(targetData, timeoutSec = 8L)
            resolvedDataUrl = normalizeDomainUrl(data)
            parseServerPairs(doc).also { parsed ->
                if (parsed.isNotEmpty()) {
                    val ts = System.currentTimeMillis()
                    pruneCache(watchServersCache, MAX_WATCH_SERVERS_CACHE, WATCH_SERVERS_CACHE_TTL_MS, ts)
                    val entry = ts to parsed
                    val resolvedKey = resolvedDataUrl.trimEnd('/')
                    watchServersCache[resolvedKey] = entry
                    if (targetKey != resolvedKey) {
                        watchServersCache[targetKey] = entry
                    }
                }
            }
        }

        if (allServers.isEmpty()) return false
        val workingServers = allServers.filterNot { isTrailerServer(it.first, it.second) }
            .ifEmpty { allServers }

        // Tập hợp nhãn TikTok CDN (cả chính xác và chuẩn hóa theo độ phân giải) để ghép đôi mirror Defifa dù nhãn lệch nhẹ (vd: `4K-` + `4K VIP`)
        val tikTokExactTiers = HashSet<String>()
        val tikTokNormTiers = HashSet<String>()
        for ((rawLabel, srcUrl) in workingServers) {
            val trimmed = rawLabel.trim()
            if (classifyFlags(trimmed, srcUrl, "").isTikTok) {
                baseTierKey(trimmed).takeIf { it.isNotEmpty() }?.let { tikTokExactTiers.add(it) }
                normalizedTierKey(trimmed, srcUrl).takeIf { it.isNotEmpty() }?.let { tikTokNormTiers.add(it) }
            }
        }

        val fastAndPairedServers = workingServers.filter { (rawLabel, srcUrl) ->
            isFastServerPair(rawLabel, srcUrl) ||
                baseTierKey(rawLabel) in tikTokExactTiers ||
                normalizedTierKey(rawLabel, srcUrl) in tikTokNormTiers ||
                resolutionFromHint(rawLabel, srcUrl) >= 1080
        }.ifEmpty { workingServers }

        val anyExternal = AtomicBoolean(false)
        val safeSubtitleCallback: (SubtitleFile) -> Unit = { sub ->
            synchronized(emitLock) { subtitleCallback(sub) }
        }
        val safeCallback: (ExtractorLink) -> Unit = { link ->
            synchronized(emitLock) { callback(link) }
        }
        val deferredGenericEmbeds = ArrayList<String>()
        val hasPrimaryFastServers = fastAndPairedServers.any { isFastServerPair(it.first, it.second) }

        val resolvedRaw = resolveServerBatch(
            servers = fastAndPairedServers,
            allowGenericExtractor = !hasPrimaryFastServers,
            resolvedDataUrl = resolvedDataUrl,
            anyExternal = anyExternal,
            safeSubtitleCallback = safeSubtitleCallback,
            safeCallback = safeCallback,
            deferredExtractors = deferredGenericEmbeds
        )
        val attemptedSrcUrls = fastAndPairedServers.mapTo(HashSet()) { it.second }

        // Nếu chưa có link >= 1080p nào khỏe (hoặc chỉ mới có Defifa/StreamC lỗi probe) và còn server chưa thử, thử nốt để tránh tụt xuống 720p/HD
        val allRaw = ArrayList<RawResolved>(resolvedRaw)
        val hasHighResPrimary = resolvedRaw.any {
            !it.isDefifa && !it.probeFailed && resolutionFromHint(it.rawLabel, it.streamUrl) >= 1080
        }
        var attemptedAllWorking = attemptedSrcUrls.size >= workingServers.size
        if (!hasHighResPrimary && !attemptedAllWorking) {
            val remaining = workingServers.filterNot { it.second in attemptedSrcUrls }
            if (remaining.isNotEmpty()) {
                remaining.forEach { attemptedSrcUrls.add(it.second) }
                allRaw.addAll(
                    resolveServerBatch(
                        servers = remaining,
                        allowGenericExtractor = !anyExternal.get() && !hasPrimaryFastServers,
                        resolvedDataUrl = resolvedDataUrl,
                        anyExternal = anyExternal,
                        safeSubtitleCallback = safeSubtitleCallback,
                        safeCallback = safeCallback,
                        deferredExtractors = deferredGenericEmbeds
                    )
                )
                attemptedAllWorking = attemptedSrcUrls.size >= workingServers.size
            }
        }

        // Ghép đôi TikTok ↔ Defifa theo 2 lượt: chỉ ghép khi cùng M3U8, độ phân giải đã giải mã không mâu thuẫn và tránh ghép hai nhãn chung không rõ độ phân giải
        fun isMirrorResCompatible(tt: RawResolved, d: RawResolved): Boolean {
            if (d.streamUrl == tt.streamUrl) return false
            if (effectiveStreamType(tt.streamUrl, tt.forceType) != ExtractorLinkType.M3U8 ||
                effectiveStreamType(d.streamUrl, d.forceType) != ExtractorLinkType.M3U8
            ) {
                return false
            }
            val ttRes = resolutionFromHint(tt.rawLabel, tt.streamUrl)
            val dRes = resolutionFromHint(d.rawLabel, d.streamUrl)
            return ttRes > 0 && dRes > 0 && ttRes == dRes
        }

        val defifaCandidates = allRaw.filter { it.isDefifa }
        val assignedMirrors = HashMap<String, RawResolved>()
        val reservedDefifaSrcs = HashSet<String>()
        val tikTokItems = allRaw.filter { it.isTikTok }

        for (tt in tikTokItems) {
            val exact = defifaCandidates.firstOrNull { d ->
                d.srcUrl !in reservedDefifaSrcs &&
                    isMirrorResCompatible(tt, d) &&
                    d.tierKey.isNotEmpty() &&
                    d.tierKey == tt.tierKey
            }
            if (exact != null) {
                assignedMirrors[tt.srcUrl] = exact
                reservedDefifaSrcs.add(exact.srcUrl)
            }
        }
        for (tt in tikTokItems) {
            if (assignedMirrors.containsKey(tt.srcUrl)) continue
            val norm = defifaCandidates.firstOrNull { d ->
                d.srcUrl !in reservedDefifaSrcs &&
                    isMirrorResCompatible(tt, d) &&
                    tt.normTierKey.isNotEmpty() &&
                    d.normTierKey == tt.normTierKey
            }
            if (norm != null) {
                assignedMirrors[tt.srcUrl] = norm
                reservedDefifaSrcs.add(norm.srcUrl)
            }
        }

        val tikTokProbeMap = tikTokItems.mapBounded(4) { item ->
            val mirror = assignedMirrors[item.srcUrl]
            val probe = if (effectiveStreamType(item.streamUrl, item.forceType) == ExtractorLinkType.M3U8) {
                probeTikTokStream(item.streamUrl, item.referer, item.prefetchedPlaylist)
            } else {
                TikTokProbeResult(
                    healthy = true,
                    playlistText = null,
                    workingSegments = 1,
                    resolvedReferer = item.referer,
                    detectedType = item.forceType
                )
            }
            Triple(item, mirror, probe)
        }

        val finalLinks = ArrayList<ResolvedLink>()
        val usedDefifaSrcUrls = HashSet<String>()

        for ((item, mirror, probe) in tikTokProbeMap) {
            val effType = probe.detectedType ?: item.forceType
            val isDirectDetected = effType == ExtractorLinkType.VIDEO
            val effectiveMirror = if (isDirectDetected) null else mirror
            val hasMirror = effectiveMirror != null
            val usableWithMirror = hasMirror && (probe.healthy || probe.timedOut || (probe.playlistText != null && probe.workingSegments > 0))
            val usableStandalone = !hasMirror && (
                probe.healthy ||
                    probe.timedOut ||
                    (probe.playlistText != null && probe.workingSegments > 0 && (probe.firstSegOk || probe.workingSegments >= 2))
                )
            if (usableWithMirror || usableStandalone) {
                if (effectiveMirror != null) usedDefifaSrcUrls.add(effectiveMirror.srcUrl)
                // Chỉ đảo Defifa lên chính khi playlist hỏng hẳn, 0 segment chạy, seg[0] lỗi thật (không phải timeout), hoặc <=1 segment chạy
                val firstSegDead = !isDirectDetected && !probe.overflowed && !probe.timedOut && !probe.firstSegOk
                val majorityFailed = !isDirectDetected && (
                    (!probe.overflowed && probe.playlistText == null) ||
                        probe.workingSegments == 0 ||
                        firstSegDead ||
                        (probe.workingSegments <= 1 && !probe.timedOut)
                    )
                val preferMirrorPrimary = effectiveMirror != null && majorityFailed
                val (label, quality) = classifyServer(
                    item.rawLabel,
                    item.srcUrl,
                    item.streamUrl,
                    hasHybridMirror = (effectiveMirror != null)
                )
                if (preferMirrorPrimary && effectiveMirror != null) {
                    val (_, mirrorQuality) = classifyServer(effectiveMirror.rawLabel, effectiveMirror.srcUrl, effectiveMirror.streamUrl)
                    val cleanTier = effectiveMirror.rawLabel.trim().removeSuffix("-").removeSuffix("+").trim()
                        .ifBlank { item.rawLabel.trim().removeSuffix("-").removeSuffix("+").trim() }
                    finalLinks.add(
                        ResolvedLink(
                            priority = effectiveMirror.prio,
                            rawLabel = effectiveMirror.rawLabel,
                            srcUrl = effectiveMirror.srcUrl,
                            label = "$cleanTier [Defifa + Dự phòng]",
                            streamUrl = effectiveMirror.streamUrl,
                            referer = effectiveMirror.referer,
                            quality = mirrorQuality,
                            prefetchedPlaylist = effectiveMirror.prefetchedPlaylist,
                            fallbackUrl = item.streamUrl,
                            fallbackReferer = probe.resolvedReferer,
                            prefetchedFallbackPlaylist = probe.playlistText,
                            isDefifa = false,
                            isDegraded = true,
                            forceType = effectiveMirror.forceType
                        )
                    )
                } else {
                    val zeroWorking = !isDirectDetected && !probe.overflowed && probe.workingSegments == 0
                    finalLinks.add(
                        ResolvedLink(
                            priority = item.prio,
                            rawLabel = item.rawLabel,
                            srcUrl = item.srcUrl,
                            label = label,
                            streamUrl = item.streamUrl,
                            referer = probe.resolvedReferer,
                            quality = quality,
                            prefetchedPlaylist = probe.playlistText,
                            fallbackUrl = effectiveMirror?.streamUrl,
                            fallbackReferer = effectiveMirror?.referer.orEmpty(),
                            prefetchedFallbackPlaylist = effectiveMirror?.prefetchedPlaylist,
                            isDefifa = false,
                            isDegraded = probe.timedOut || !probe.healthy,
                            probeFailed = (zeroWorking || firstSegDead) && effectiveMirror == null,
                            forceType = effType
                        )
                    )
                }
            }
        }

        for (item in allRaw) {
            if (item.isTikTok) continue
            // Chỉ ẩn Defifa đã được gắn làm mirror thực sự cho TikTok khỏe; giữ lại mọi Defifa chưa dùng
            if (item.isDefifa && usedDefifaSrcUrls.contains(item.srcUrl)) continue
            val (label, quality) = classifyServer(
                item.rawLabel,
                item.srcUrl,
                item.streamUrl,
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
                    prefetchedPlaylist = item.prefetchedPlaylist,
                    isDefifa = item.isDefifa,
                    isDegraded = item.isDefifa || item.probeFailed,
                    probeFailed = item.probeFailed,
                    forceType = item.forceType,
                    extraHeaders = item.extraHeaders
                )
            )
        }

        // Nếu sau probe chưa có link khỏe nào (toàn bộ chết, timeout hoặc chỉ có Defifa), thử nốt các server chưa thử
        var hasUnprobedTikTok = false
        val hasHealthyNonDegraded = finalLinks.any { !it.isDegraded }
        if ((finalLinks.isEmpty() || !hasHealthyNonDegraded) && !anyExternal.get()) {
            val remaining = workingServers.filterNot { it.second in attemptedSrcUrls }
            if (remaining.isNotEmpty()) {
                remaining.forEach { attemptedSrcUrls.add(it.second) }
                val extra = resolveServerBatch(
                    servers = remaining,
                    allowGenericExtractor = true,
                    resolvedDataUrl = resolvedDataUrl,
                    anyExternal = anyExternal,
                    safeSubtitleCallback = safeSubtitleCallback,
                    safeCallback = safeCallback
                )
                attemptedAllWorking = attemptedSrcUrls.size >= workingServers.size
                for (item in extra) {
                    if (item.isTikTok) hasUnprobedTikTok = true
                    val (label, quality) = classifyServer(item.rawLabel, item.srcUrl, item.streamUrl, hasHybridMirror = false)
                    finalLinks.add(
                        ResolvedLink(
                            priority = item.prio,
                            rawLabel = item.rawLabel,
                            srcUrl = item.srcUrl,
                            label = label,
                            streamUrl = item.streamUrl,
                            referer = item.referer,
                            quality = quality,
                            prefetchedPlaylist = item.prefetchedPlaylist,
                            isDefifa = item.isDefifa,
                            isDegraded = item.isDefifa || item.isTikTok || item.probeFailed,
                            probeFailed = item.probeFailed,
                            forceType = item.forceType,
                            extraHeaders = item.extraHeaders
                        )
                    )
                }
            }
        }

        if ((finalLinks.isEmpty() || finalLinks.none { !it.isDegraded }) &&
            !anyExternal.get() &&
            deferredGenericEmbeds.isNotEmpty()
        ) {
            val embedsSnapshot = synchronized(deferredGenericEmbeds) { deferredGenericEmbeds.toList() }
            embedsSnapshot.mapBounded(4) { embedUrl ->
                val extTimeout = if (anyExternal.get()) 4_000L else 6_000L
                val extOk = try {
                    withTimeoutOrNull(extTimeout) {
                        loadExtractor(embedUrl, resolvedDataUrl, safeSubtitleCallback, safeCallback)
                    } == true
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    false
                }
                if (extOk) {
                    anyExternal.set(true)
                }
            }
        }

        if (finalLinks.isEmpty() && !anyExternal.get() && tikTokItems.isNotEmpty()) {
            for ((item, mirror, probe) in tikTokProbeMap) {
                val effType = probe.detectedType ?: item.forceType
                val effectiveMirror = if (effType == ExtractorLinkType.VIDEO) null else mirror
                val (label, quality) = classifyServer(item.rawLabel, item.srcUrl, item.streamUrl, hasHybridMirror = (effectiveMirror != null))
                finalLinks.add(
                    ResolvedLink(
                        priority = item.prio,
                        rawLabel = item.rawLabel,
                        srcUrl = item.srcUrl,
                        label = label,
                        streamUrl = item.streamUrl,
                        referer = probe.resolvedReferer,
                        quality = quality,
                        prefetchedPlaylist = probe.playlistText,
                        fallbackUrl = effectiveMirror?.streamUrl,
                        fallbackReferer = effectiveMirror?.referer.orEmpty(),
                        prefetchedFallbackPlaylist = effectiveMirror?.prefetchedPlaylist,
                        isDefifa = false,
                        isDegraded = true,
                        probeFailed = (effType != ExtractorLinkType.VIDEO && !probe.overflowed && (probe.workingSegments == 0 || (!probe.firstSegOk && !probe.timedOut)) && effectiveMirror == null),
                        forceType = effType
                    )
                )
            }
        }

        fun isLowConfidence(link: ResolvedLink): Boolean =
            link.probeFailed || (
                link.isDegraded &&
                    !link.isDefifa &&
                    link.prefetchedPlaylist == null &&
                    link.fallbackUrl == null &&
                    effectiveStreamType(link.streamUrl, link.forceType) == ExtractorLinkType.M3U8
                )

        val sortedLinks = finalLinks.sortedWith(
            compareBy<ResolvedLink> { isLowConfidence(it) }
                .thenByDescending { it.priority }
                .thenByDescending { it.fallbackUrl != null }
                .thenByDescending { it.prefetchedPlaylist != null }
                .thenBy { it.isDefifa }
        ).distinctBy { it.streamUrl }

        var prewarmedM3u8 = false
        for (link in sortedLinks) {
            val isM3u8 = effectiveStreamType(link.streamUrl, link.forceType) == ExtractorLinkType.M3U8
            val prewarm = isM3u8 && !prewarmedM3u8 && !isCasting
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
                prefetchedFallbackPlaylist = link.prefetchedFallbackPlaylist,
                forceType = link.forceType,
                extraHeaders = link.extraHeaders
            )
        }

        // Chỉ cache khi kết quả đầy đủ và không bị suy giảm, tránh che mất 4K/2K/1080p sau link 720p lỗi thoáng qua
        if (sortedLinks.isNotEmpty() && attemptedAllWorking && !hasUnprobedTikTok && sortedLinks.none { it.isDegraded }) {
            val storeNow = System.currentTimeMillis()
            val toCache = sortedLinks.map { it.copy(prefetchedPlaylist = null, prefetchedFallbackPlaylist = null) }
            pruneCache(linkCache, MAX_LINK_CACHE, LINK_CACHE_TTL_MS, storeNow)
            val entry = storeNow to toCache
            linkCache[targetKey] = entry
            linkCache[resolvedDataUrl.trimEnd('/')] = entry
        }
        return sortedLinks.isNotEmpty() || anyExternal.get()
    }

    private data class TikTokProbeResult(
        val healthy: Boolean,
        val playlistText: String?,
        val workingSegments: Int,
        val firstSegOk: Boolean = healthy,
        val timedOut: Boolean = false,
        val resolvedReferer: String = "",
        val detectedType: ExtractorLinkType? = null,
        val overflowed: Boolean = false
    )

    private data class PlaylistFetchResult(
        val code: Int,
        val body: String?,
        val finalUrl: String,
        val isDirectVideo: Boolean = false,
        val overflowed: Boolean = false
    )

    private data class SegProbe(val ok: Boolean, val timedOut: Boolean)

    private val tiktokResRegex = Regex("""RESOLUTION=(\d+)x(\d+)""", RegexOption.IGNORE_CASE)
    private val tiktokBwRegex = Regex("""(?:^|[,:\s])BANDWIDTH=(\d+)""", RegexOption.IGNORE_CASE)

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
                    val resMatch = tiktokResRegex.find(line)
                    val w = resMatch?.groupValues?.getOrNull(1)?.toIntOrNull() ?: 0
                    val h = resMatch?.groupValues?.getOrNull(2)?.toIntOrNull() ?: 0
                    curRes = maxOf(h, if (w > 0) (w * 9) / 16 else 0)
                    curBw = tiktokBwRegex.find(line)?.groupValues?.getOrNull(1)?.toLongOrNull() ?: 0L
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

    private fun isErrorPayloadPrefix(buf: ByteArray, len: Int): Boolean {
        if (len <= 0) return true
        val head = String(buf, 0, minOf(len, 128), Charsets.UTF_8).trimStart().lowercase()
        return head.startsWith("<!doctype") ||
            head.startsWith("<html") ||
            head.startsWith("<error") ||
            head.startsWith("<?xml") ||
            head.startsWith("{\"error") ||
            head.startsWith("{\"message") ||
            head.startsWith("{\"code")
    }

    private fun readPrefixBytes(stream: java.io.InputStream, maxBytes: Int = 128): Pair<ByteArray, Int> {
        val buf = ByteArray(maxBytes)
        var total = 0
        while (total < maxBytes) {
            val n = stream.read(buf, total, maxBytes - total)
            if (n <= 0) break
            total += n
        }
        return buf to total
    }

    private suspend fun fetchPlaylistRaw(streamUrl: String, ref: String): PlaylistFetchResult =
        withContext(Dispatchers.IO) {
            val reqBuilder = Request.Builder()
                .url(streamUrl)
                .header("User-Agent", CHROME_UA)
            if (ref.isNotBlank()) {
                reqBuilder.header("Referer", ref)
                if (!isTikTokHost(streamUrl) && (
                        ref.contains("streamrpt", ignoreCase = true) ||
                            streamUrl.contains("streamrpt", ignoreCase = true) ||
                            ref.contains("streamc", ignoreCase = true) ||
                            streamUrl.contains("streamc", ignoreCase = true)
                        )
                ) {
                    originOf(ref)?.let { reqBuilder.header("Origin", it) }
                }
            }
            val call = probeClient.newCall(reqBuilder.build())
            val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
                if (cause != null) call.cancel()
            }
            try {
                call.execute().use { resp ->
                    val code = resp.code
                    val finalUrl = resp.request.url.toString()
                    if (!resp.isSuccessful) {
                        val transient = code == 408 || code == 429 ||
                            code == 502 || code == 503 || code == 504
                        return@use PlaylistFetchResult(code, if (transient) null else "", finalUrl)
                    }
                    val ct = resp.header("Content-Type")?.lowercase().orEmpty()
                    if (isDirectVideoContentType(ct) || (ct.startsWith("video/") && !ct.contains("mpegurl"))) {
                        return@use PlaylistFetchResult(code, "", finalUrl, isDirectVideo = true)
                    }
                    val bodyRes = readBodyBoundedResult(resp, 2 * 1024 * 1024)
                    if (bodyRes.overflowed) {
                        return@use if (bodyRes.isM3u8Prefix || ct.contains("mpegurl")) {
                            PlaylistFetchResult(code, null, finalUrl, overflowed = true)
                        } else {
                            PlaylistFetchResult(code, "", finalUrl)
                        }
                    }
                    PlaylistFetchResult(code, bodyRes.text, finalUrl)
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: java.io.IOException) {
                coroutineContext.ensureActive()
                PlaylistFetchResult(0, null, streamUrl)
            } catch (_: Exception) {
                coroutineContext.ensureActive()
                PlaylistFetchResult(-1, "", streamUrl)
            } finally {
                cancelHandle?.dispose()
            }
        }

    private suspend fun probeTikTokSegmentOnce(segUrl: String, ref: String): Pair<Int, SegProbe> =
        withContext(Dispatchers.IO) {
            val reqBuilder = Request.Builder()
                .url(segUrl)
                .header("User-Agent", CHROME_UA)
                .header("Range", "bytes=0-1023")
            if (ref.isNotBlank()) reqBuilder.header("Referer", ref)
            val call = probeClient.newCall(reqBuilder.build())
            val cancelHandle = coroutineContext[Job]?.invokeOnCompletion { cause ->
                if (cause != null) call.cancel()
            }
            try {
                call.execute().use { resp ->
                    if (!resp.isSuccessful) {
                        val transient = resp.code == 408 || resp.code == 429 ||
                            resp.code == 502 || resp.code == 503 || resp.code == 504
                        return@use resp.code to SegProbe(ok = false, timedOut = transient)
                    }
                    val ct = resp.header("Content-Type")?.lowercase().orEmpty()
                    if (ct.startsWith("text/html") ||
                        ct.contains("application/json") ||
                        ct.startsWith("application/xml") ||
                        ct.startsWith("text/xml")
                    ) {
                        return@use resp.code to SegProbe(ok = false, timedOut = false)
                    }
                    // Phân biệt rõ 206 `bytes 0-1023/*` (tổng chưa rõ, Content-Length=1024 chỉ là độ dài range) với segment thật <= 1KB
                    val totalLen = if (resp.code == 206) {
                        val crTotal = resp.header("Content-Range")
                            ?.substringAfter('/', "")
                            ?.trim()
                        if (crTotal.isNullOrEmpty() || crTotal == "*") -1L else crTotal.toLongOrNull() ?: -1L
                    } else {
                        resp.header("Content-Length")?.trim()?.toLongOrNull() ?: -1L
                    }
                    if (totalLen in 0..1024L) return@use resp.code to SegProbe(ok = false, timedOut = false)
                    val shouldInspectPrefix = resp.code == 206 ||
                        totalLen < 0L ||
                        totalLen <= 262_144L ||
                        ct.startsWith("text/") ||
                        ct.startsWith("image/")
                    if (shouldInspectPrefix) {
                        val bodyStream = resp.body?.byteStream()
                            ?: return@use resp.code to SegProbe(ok = false, timedOut = false)
                        val (buf, read) = readPrefixBytes(bodyStream, 128)
                        if (read <= 0 || isErrorPayloadPrefix(buf, read) || (ct.startsWith("image/") && read < 128)) {
                            return@use resp.code to SegProbe(ok = false, timedOut = false)
                        }
                    }
                    resp.code to SegProbe(ok = true, timedOut = false)
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: java.io.IOException) {
                coroutineContext.ensureActive()
                0 to SegProbe(ok = false, timedOut = true)
            } catch (_: Exception) {
                coroutineContext.ensureActive()
                -1 to SegProbe(ok = false, timedOut = false)
            } finally {
                cancelHandle?.dispose()
            }
        }

    /** Kiểm tra nhanh playlist TikTok CDN trên tối đa 3 phân đoạn phân bố (0, 1, 3) để phát hiện link chết, rỗng, timeout hoặc 120B PNG. */
    private suspend fun probeTikTokStream(
        streamUrl: String,
        referer: String,
        prefetchedPlaylist: String? = null
    ): TikTokProbeResult {
        var effectiveReferer = referer.trim()
        var plText: String?
        var finalUrl = streamUrl
        if (!prefetchedPlaylist.isNullOrBlank() && isUsableM3u8(prefetchedPlaylist)) {
            plText = prefetchedPlaylist
        } else {
            val fetched = fetchPlaylistRaw(streamUrl, effectiveReferer)
            if (fetched.isDirectVideo) {
                return TikTokProbeResult(
                    healthy = true,
                    playlistText = null,
                    workingSegments = 1,
                    firstSegOk = true,
                    resolvedReferer = effectiveReferer,
                    detectedType = ExtractorLinkType.VIDEO
                )
            }
            if (fetched.overflowed) {
                return TikTokProbeResult(
                    healthy = true,
                    playlistText = null,
                    workingSegments = 1,
                    firstSegOk = true,
                    resolvedReferer = effectiveReferer,
                    detectedType = ExtractorLinkType.M3U8,
                    overflowed = true
                )
            }
            var code = fetched.code
            plText = fetched.body
            finalUrl = fetched.finalUrl
            if ((code == 401 || code == 403) && effectiveReferer.isNotBlank()) {
                val retry = fetchPlaylistRaw(streamUrl, "")
                if (retry.isDirectVideo) {
                    return TikTokProbeResult(
                        healthy = true,
                        playlistText = null,
                        workingSegments = 1,
                        firstSegOk = true,
                        resolvedReferer = "",
                        detectedType = ExtractorLinkType.VIDEO
                    )
                }
                if (retry.overflowed) {
                    return TikTokProbeResult(
                        healthy = true,
                        playlistText = null,
                        workingSegments = 1,
                        firstSegOk = true,
                        resolvedReferer = "",
                        detectedType = ExtractorLinkType.M3U8,
                        overflowed = true
                    )
                }
                if (retry.code in 200..299 && !retry.body.isNullOrBlank()) {
                    code = retry.code
                    plText = retry.body
                    finalUrl = retry.finalUrl
                    effectiveReferer = ""
                } else if (retry.body == null) {
                    plText = null
                }
            }
        }

        if (plText == null) {
            return TikTokProbeResult(
                healthy = false,
                playlistText = null,
                workingSegments = 0,
                firstSegOk = false,
                timedOut = true,
                resolvedReferer = effectiveReferer
            )
        }
        val cleanPl = plText.trimStart { it.isWhitespace() || it == '\uFEFF' }
        if (!isUsableM3u8(cleanPl)) {
            return TikTokProbeResult(
                healthy = false,
                playlistText = null,
                workingSegments = 0,
                firstSegOk = false,
                resolvedReferer = effectiveReferer
            )
        }

        val safePl = safePrefetchedPlaylist(streamUrl, finalUrl, cleanPl)
        if (cleanPl.contains("#EXT-X-STREAM-INF", ignoreCase = true)) {
            val variantUrl = extractBestVariantUrl(cleanPl, finalUrl)
                ?: return TikTokProbeResult(
                    healthy = false,
                    playlistText = null,
                    workingSegments = 0,
                    firstSegOk = false,
                    resolvedReferer = effectiveReferer
                )
            var varFetch = fetchPlaylistRaw(variantUrl, effectiveReferer)
            if ((varFetch.code == 401 || varFetch.code == 403) && effectiveReferer.isNotBlank()) {
                val bareVar = fetchPlaylistRaw(variantUrl, "")
                if (bareVar.overflowed || (bareVar.code in 200..299 && !bareVar.body.isNullOrBlank())) {
                    varFetch = bareVar
                    effectiveReferer = ""
                } else if (bareVar.body == null) {
                    varFetch = bareVar
                }
            }
            if (varFetch.overflowed) {
                return TikTokProbeResult(
                    healthy = true,
                    playlistText = safePl,
                    workingSegments = 1,
                    firstSegOk = true,
                    resolvedReferer = effectiveReferer,
                    overflowed = true
                )
            }
            val varBody = varFetch.body
            if (varBody == null) {
                return TikTokProbeResult(
                    healthy = false,
                    playlistText = safePl,
                    workingSegments = 0,
                    firstSegOk = false,
                    timedOut = true,
                    resolvedReferer = effectiveReferer
                )
            }
            val varClean = varBody.trimStart { it.isWhitespace() || it == '\uFEFF' }
            if (!isUsableM3u8(varClean)) {
                return TikTokProbeResult(
                    healthy = false,
                    playlistText = null,
                    workingSegments = 0,
                    firstSegOk = false,
                    resolvedReferer = effectiveReferer
                )
            }
            val varBase = varFetch.finalUrl.toHttpUrlOrNull() ?: variantUrl.toHttpUrlOrNull()
            val varFirstSeg = varClean.lineSequence()
                .map { it.trim() }
                .firstOrNull { it.isNotEmpty() && !it.startsWith("#") }
                ?.let { raw ->
                    if (raw.startsWith("http://", true) || raw.startsWith("https://", true)) raw
                    else varBase?.resolve(raw)?.toString() ?: raw
                }
            if (varFirstSeg == null) {
                return TikTokProbeResult(
                    healthy = false,
                    playlistText = null,
                    workingSegments = 0,
                    firstSegOk = false,
                    resolvedReferer = effectiveReferer
                )
            }
            val initialRef = effectiveReferer
            val (bareRes, refRes) = if (initialRef.isNotBlank()) {
                coroutineScope {
                    val bareJob = async(Dispatchers.IO) { probeTikTokSegmentOnce(varFirstSeg, "") }
                    val refJob = async(Dispatchers.IO) { probeTikTokSegmentOnce(varFirstSeg, initialRef) }
                    bareJob.await() to refJob.await()
                }
            } else {
                probeTikTokSegmentOnce(varFirstSeg, "") to null
            }
            val (segCode, bareProbe) = bareRes
            var segProbe = bareProbe
            var neededRef = false
            if ((segCode == 401 || segCode == 403) && refRes != null) {
                segProbe = refRes.second
                neededRef = segProbe.ok
            }
            if (initialRef.isNotBlank() && segProbe.ok && !neededRef && refRes != null) {
                val refCode = refRes.first
                if (refCode == 401 || refCode == 403) {
                    effectiveReferer = ""
                }
            }
            return TikTokProbeResult(
                healthy = segProbe.ok,
                playlistText = safePl,
                workingSegments = if (segProbe.ok) 1 else 0,
                firstSegOk = segProbe.ok,
                timedOut = segProbe.timedOut,
                resolvedReferer = effectiveReferer
            )
        }

        val base = finalUrl.toHttpUrlOrNull() ?: streamUrl.toHttpUrlOrNull()
        val segs = cleanPl.lineSequence()
            .map { it.trim() }
            .filter { it.isNotEmpty() && !it.startsWith("#") }
            .map { raw ->
                if (raw.startsWith("http://", true) || raw.startsWith("https://", true)) {
                    raw
                } else {
                    base?.resolve(raw)?.toString() ?: raw
                }
            }
            .toList()
        if (segs.isEmpty()) {
            return TikTokProbeResult(
                healthy = false,
                playlistText = null,
                workingSegments = 0,
                firstSegOk = false,
                resolvedReferer = effectiveReferer
            )
        }

        val initialRef = effectiveReferer
        val checkIndices = listOf(0, minOf(1, segs.lastIndex), minOf(3, segs.lastIndex)).distinct()
        val (results, refCheckRes) = coroutineScope {
            val refCheckJob = if (initialRef.isNotBlank()) {
                async(Dispatchers.IO) { probeTikTokSegmentOnce(segs[0], initialRef) }
            } else null
            val segJobs = checkIndices.map { idx ->
                async(Dispatchers.IO) {
                    val (firstCode, firstProbe) = probeTikTokSegmentOnce(segs[idx], "")
                    if ((firstCode == 401 || firstCode == 403) && initialRef.isNotBlank()) {
                        val refProbe = if (idx == 0 && refCheckJob != null) {
                            refCheckJob.await().second
                        } else {
                            probeTikTokSegmentOnce(segs[idx], initialRef).second
                        }
                        Triple(idx, refProbe, refProbe.ok)
                    } else {
                        Triple(idx, firstProbe, false)
                    }
                }
            }
            segJobs.awaitAll() to refCheckJob?.await()
        }
        val working = results.count { it.second.ok }
        val anyTimedOut = results.any { it.second.timedOut }
        val anyNeededRef = results.any { it.third }
        val firstSegOk = results.firstOrNull()?.second?.ok == true
        if (initialRef.isNotBlank() && working > 0 && !anyNeededRef) {
            val refCheckCode = if (firstSegOk && refCheckRes != null) {
                refCheckRes.first
            } else {
                val bareOkIdx = results.firstOrNull { it.second.ok }?.first
                if (bareOkIdx != null && bareOkIdx != 0) {
                    probeTikTokSegmentOnce(segs[bareOkIdx], initialRef).first
                } else {
                    refCheckRes?.first ?: 0
                }
            }
            if (refCheckCode == 401 || refCheckCode == 403) {
                effectiveReferer = ""
            }
        }
        return TikTokProbeResult(
            healthy = (working == checkIndices.size),
            playlistText = safePl,
            workingSegments = working,
            firstSegOk = firstSegOk,
            timedOut = anyTimedOut,
            resolvedReferer = effectiveReferer
        )
    }
}
