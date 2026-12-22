package com.khophim.common

import com.lagradost.cloudstream3.Actor
import com.lagradost.cloudstream3.ActorData
import com.lagradost.nicehttp.Requests
import org.json.JSONArray
import org.json.JSONObject
import java.util.concurrent.ConcurrentHashMap

/**
 * Lấy danh sách diễn viên kèm ảnh đại diện từ TMDB khi phim có `tmdb_id`,
 * kèm cache trong RAM (30 phút) và timeout ngắn (2s) để không làm chậm trang chi tiết phim.
 */
object TmdbCreditsHelper {
    private const val TMDB_API_KEY = "e6333b32409e02a4a6eba6fb7ff866bb"
    private const val TMDB_IMAGE_BASE = "https://image.tmdb.org/t/p/w185"
    private const val CACHE_TTL_MS = 30 * 60 * 1000L
    private const val MAX_CACHE_ENTRIES = 200

    private val cache = ConcurrentHashMap<String, Pair<Long, List<ActorData>>>()

    suspend fun fetchCast(
        http: Requests,
        tmdbId: Int,
        isMovie: Boolean,
        fallbackNames: List<String>
    ): List<ActorData> {
        val fallback = fallbackNames.mapNotNull {
            val clean = it.trim()
            if (clean.isNotEmpty()) ActorData(Actor(clean)) else null
        }
        if (tmdbId <= 0) return fallback

        val mediaType = if (isMovie) "movie" else "tv"
        val cacheKey = "$mediaType:$tmdbId"
        val now = System.currentTimeMillis()
        cache[cacheKey]?.let { (ts, cached) ->
            if (now - ts < CACHE_TTL_MS && cached.isNotEmpty()) return cached
        }

        val parsed = try {
            val url = "https://api.themoviedb.org/3/$mediaType/$tmdbId/credits?api_key=$TMDB_API_KEY"
            val text = http.get(url, timeout = 3L).text
            parseCastArray(JSONObject(text).optJSONArray("cast"))
        } catch (_: Exception) {
            emptyList()
        }

        if (parsed.isNotEmpty()) {
            if (cache.size >= MAX_CACHE_ENTRIES) {
                cache.entries.sortedBy { it.value.first }.take(50).forEach { cache.remove(it.key) }
            }
            cache[cacheKey] = now to parsed
            return parsed
        }
        return fallback
    }

    private fun parseCastArray(castArr: JSONArray?): List<ActorData> {
        if (castArr == null || castArr.length() == 0) return emptyList()
        val limit = minOf(castArr.length(), 20)
        val out = ArrayList<ActorData>(limit)
        for (i in 0 until limit) {
            val obj = castArr.optJSONObject(i) ?: continue
            val actorName = obj.optString("name").trim().ifEmpty {
                obj.optString("original_name").trim()
            }
            if (actorName.isEmpty() || actorName == "null") continue

            val profilePath = obj.optString("profile_path").trim()
            val imgUrl = if (profilePath.startsWith("/")) "$TMDB_IMAGE_BASE$profilePath" else null
            val role = obj.optString("character").trim().takeIf { it.isNotEmpty() && it != "null" }

            out.add(ActorData(Actor(actorName, imgUrl), roleString = role))
        }
        return out
    }
}
