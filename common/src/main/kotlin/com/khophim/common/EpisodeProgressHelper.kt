package com.khophim.common

import com.lagradost.cloudstream3.ShowStatus
import java.util.Locale

/**
 * Chuẩn hóa số tập trên thẻ phim, tính tiến độ (ví dụ: 21/40) và xác định trạng thái
 * Hoàn thành / Đang tiến hành cho trang chi tiết Cloudstream.
 */
object EpisodeProgressHelper {
    private val trailerKeywords = listOf(
        "trailer", "sắp chiếu", "sap chieu", "chưa chiếu", "chua chieu",
        "teaser", "preview", "coming soon", "upcoming", "not yet aired"
    )
    private val pairRegex = Regex("""(?<![\d/])(\d+)\s*/\s*(\d+)(?![\d/])""")
    private val rangeRegex = Regex("""(?<![\d-])\d+\s*[~–—-]\s*(\d+)(?![\d-])""")
    private val labeledEpRegex = Regex(
        """(?:^|[^\p{L}\p{N}])(?:tập|tap|ep|episode)[\s.:#-]*(\d+)""",
        RegexOption.IGNORE_CASE
    )
    private val firstNumRegex = Regex("""\b(\d+)\b""")
    private val endWordRegex = Regex("""\bend\b""", RegexOption.IGNORE_CASE)
    private val nonEpUnitRegex = Regex(
        """^\s*(?:(?:phút|phut|min|mins|minute|minutes|giây|giay|sec|secs|p|h|giờ|gio|hr|hrs|k|tb|gb|mb|kb|kbps|mbps|fps|hz|bit)(?=$|[^\p{L}\p{N}])|(?:ova|oad|ona|sp|special|specials|pv|cm|ncop|nced|extra|bonus)(?=$|[^\p{L}]))""",
        RegexOption.IGNORE_CASE
    )
    private val nonEpPrefixRegex = Regex(
        """(?:^|[^\p{L}])(?:ova|oad|ona|sp|special|specials|pv|cm|ncop|nced|extra|bonus|ngoại\s*truyện|ngoai\s*truyen)[\s.:#-]*$""",
        RegexOption.IGNORE_CASE
    )

    private fun overlapsAny(range: IntRange, spans: List<IntRange>): Boolean =
        spans.any { range.first <= it.last && range.last >= it.first }

    private fun isNonEpMatch(text: String, match: MatchResult, checkPrefix: Boolean): Boolean {
        val tailStart = match.range.last + 1
        if (tailStart < text.length && nonEpUnitRegex.containsMatchIn(text.substring(tailStart))) return true
        if (checkPrefix && match.range.first > 0) {
            if (nonEpPrefixRegex.containsMatchIn(text.substring(0, match.range.first))) return true
        }
        return false
    }

    data class ProgressResult(
        val showStatus: ShowStatus?,
        val progressText: String?,
        val shortTag: String?
    )

    fun parseEpCountFromBadge(raw: String?, isMovie: Boolean = false): Int? {
        val clean = raw?.trim()?.takeIf { it.isNotEmpty() } ?: return null
        val lower = clean.lowercase(Locale.ROOT)
        if (trailerKeywords.any { lower.contains(it) }) return null
        if (lower == "full" || lower == "tập full" || lower == "tap full") {
            return if (isMovie) 1 else null
        }

        val rejectedSpans = ArrayList<IntRange>()
        for (m in pairRegex.findAll(clean)) {
            if (isNonEpMatch(clean, m, checkPrefix = true)) {
                rejectedSpans.add(m.range)
                continue
            }
            val cur = m.groupValues.getOrNull(1)?.toIntOrNull()
            if (cur != null && cur > 0) return cur
            // Prevent fallback regexes from picking up the denominator (e.g. "0/12" -> 12)
            rejectedSpans.add(m.range)
        }
        for (m in rangeRegex.findAll(clean)) {
            if (isNonEpMatch(clean, m, checkPrefix = true)) {
                rejectedSpans.add(m.range)
                continue
            }
            m.groupValues.getOrNull(1)?.toIntOrNull()?.takeIf { it > 0 }?.let { return it }
        }
        for (m in labeledEpRegex.findAll(clean)) {
            if (overlapsAny(m.range, rejectedSpans)) continue
            if (isNonEpMatch(clean, m, checkPrefix = false)) continue
            m.groupValues.getOrNull(1)?.toIntOrNull()?.takeIf { it > 0 }?.let { return it }
        }
        for (m in firstNumRegex.findAll(clean)) {
            if (overlapsAny(m.range, rejectedSpans)) continue
            if (isNonEpMatch(clean, m, checkPrefix = true)) continue
            val n = m.groupValues[1].toIntOrNull()
            if (n != null && n > 0) return n
        }
        return null
    }

    fun parsePositiveInt(raw: Any?): Int? {
        return when (raw) {
            is Int -> raw.takeIf { it > 0 }
            is Long -> raw.takeIf { it in 1L..Int.MAX_VALUE.toLong() }?.toInt()
            is Short -> raw.toInt().takeIf { it > 0 }
            is Byte -> raw.toInt().takeIf { it > 0 }
            is Number -> {
                val d = raw.toDouble()
                if (d.isNaN() || d.isInfinite() || d < 1.0 || d > Int.MAX_VALUE.toDouble()) null else d.toInt()
            }
            is String -> {
                val clean = raw.trim()
                clean.toIntOrNull()?.takeIf { it > 0 }
                    ?: run {
                        val rejectedSpans = ArrayList<IntRange>()
                        for (m in pairRegex.findAll(clean)) {
                            if (isNonEpMatch(clean, m, checkPrefix = true)) rejectedSpans.add(m.range)
                        }
                        for (m in rangeRegex.findAll(clean)) {
                            if (isNonEpMatch(clean, m, checkPrefix = true)) rejectedSpans.add(m.range)
                        }
                        for (m in firstNumRegex.findAll(clean)) {
                            if (overlapsAny(m.range, rejectedSpans)) continue
                            if (isNonEpMatch(clean, m, checkPrefix = true)) continue
                            val n = m.groupValues[1].toIntOrNull()
                            if (n != null && n > 0) return n
                        }
                        null
                    }
            }
            else -> null
        }
    }

    fun resolve(
        rawStatus: String?,
        rawCurrentText: String?,
        rawTotal: Int?,
        actualMaxEp: Int,
        isSingleMovie: Boolean = false
    ): ProgressResult {
        if (isSingleMovie) {
            return ProgressResult(showStatus = null, progressText = null, shortTag = null)
        }

        val currClean = rawCurrentText?.trim().orEmpty()
        val currLower = currClean.lowercase(Locale.ROOT)
        val statusLower = rawStatus?.trim()?.lowercase(Locale.ROOT).orEmpty()
        val isTrailer = trailerKeywords.any { currLower.contains(it) || statusLower.contains(it) }

        val pair = if (!isTrailer) {
            pairRegex.findAll(currClean).firstOrNull { !isNonEpMatch(currClean, it, checkPrefix = true) }
        } else {
            null
        }
        val currFromText = pair?.groupValues?.getOrNull(1)?.toIntOrNull()
            ?: parseEpCountFromBadge(currClean, isMovie = false)
        val totalFromText = pair?.groupValues?.getOrNull(2)?.toIntOrNull()

        val currentEp = maxOf(actualMaxEp, currFromText ?: 0)
        val parsedTotal = maxOf(rawTotal ?: 0, totalFromText ?: 0)
        val totalEp = if (parsedTotal > 0) maxOf(parsedTotal, currentEp) else 0

        val explicitCompleted = statusLower.contains("complet") ||
            statusLower.contains("finish") ||
            statusLower.contains("ended") ||
            statusLower.contains("hoàn thành") ||
            statusLower.contains("hoan thanh") ||
            statusLower.contains("hoàn tất") ||
            statusLower.contains("hoan tat") ||
            endWordRegex.containsMatchIn(statusLower) ||
            currLower.contains("hoàn tất") ||
            currLower.contains("hoàn thành") ||
            currLower.contains("hoan tat") ||
            currLower.contains("hoan thanh") ||
            currLower == "full" ||
            currLower == "tập full" ||
            currLower == "tap full" ||
            currLower.contains("full bộ") ||
            currLower.contains("full bo") ||
            currLower.contains("trọn bộ") ||
            currLower.contains("tron bo") ||
            endWordRegex.containsMatchIn(currLower)

        val explicitOngoing = statusLower.contains("ongoing") ||
            statusLower.contains("đang") ||
            statusLower.contains("dang")

        val isCompleted = !isTrailer && (
            explicitCompleted ||
                (!explicitOngoing && totalEp > 0 && currentEp >= totalEp && currentEp > 0)
            )

        if (isTrailer && currentEp == 0) {
            return ProgressResult(
                showStatus = null,
                progressText = if (totalEp > 0) "Sắp chiếu (dự kiến $totalEp tập)" else "Sắp chiếu / Trailer",
                shortTag = if (totalEp > 0) "Sắp chiếu ($totalEp tập)" else "Sắp chiếu"
            )
        }

        val showStatus = when {
            isCompleted -> ShowStatus.Completed
            currentEp > 0 || explicitOngoing -> ShowStatus.Ongoing
            else -> null
        }

        val isOngoingWithoutEp = currentEp == 0 && (totalEp > 0 || explicitOngoing)
        val progressText = when {
            totalEp > 0 && currentEp > 0 ->
                if (isCompleted) "Hoàn thành ($currentEp/$totalEp tập)" else "$currentEp/$totalEp Đang chiếu"
            totalEp > 0 ->
                if (isCompleted) "Hoàn thành ($totalEp tập)" else "0/$totalEp Đang chiếu"
            currentEp > 0 ->
                if (isCompleted) "Hoàn thành ($currentEp tập)" else "$currentEp/? Đang chiếu"
            isOngoingWithoutEp -> "?/? Đang chiếu"
            else -> null
        }

        val shortTag = when {
            totalEp > 0 && currentEp > 0 ->
                if (isCompleted) "$currentEp/$totalEp Hoàn thành" else "$currentEp/$totalEp Đang chiếu"
            totalEp > 0 ->
                if (isCompleted) "$totalEp tập Hoàn thành" else "0/$totalEp Đang chiếu"
            currentEp > 0 ->
                if (isCompleted) "$currentEp tập Hoàn thành" else "$currentEp/? Đang chiếu"
            isOngoingWithoutEp -> "?/? Đang chiếu"
            else -> null
        }

        return ProgressResult(showStatus = showStatus, progressText = progressText, shortTag = shortTag)
    }

    fun prependProgressToPlot(plot: String?, progressText: String?): String? {
        if (progressText.isNullOrBlank()) return plot
        val cleanPlot = plot?.trim()?.takeIf { it.isNotEmpty() }
        return if (cleanPlot == null) {
            "📺 Tiến độ: $progressText"
        } else {
            "📺 Tiến độ: $progressText\n\n$cleanPlot"
        }
    }
}
