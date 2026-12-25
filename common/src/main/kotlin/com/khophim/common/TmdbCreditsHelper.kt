package com.khophim.common

import com.lagradost.cloudstream3.Actor
import com.lagradost.cloudstream3.ActorData
import com.lagradost.nicehttp.Requests
import kotlinx.coroutines.CancellationException
import org.json.JSONArray
import org.json.JSONObject
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap

/**
 * Lấy danh sách diễn viên kèm ảnh đại diện từ TMDB khi phim có `tmdb_id`,
 * kèm cache trong RAM (30 phút) và timeout ngắn (2s) để không làm chậm trang chi tiết phim.
 */
object TmdbCreditsHelper {
    private const val TMDB_API_KEY = "e6333b32409e02a4a6eba6fb7ff866bb"
    private const val TMDB_IMAGE_BASE = "https://image.tmdb.org/t/p/w185"
    private const val CACHE_TTL_MS = 30 * 60 * 1000L
    private const val EMPTY_CACHE_TTL_MS = 5 * 60 * 1000L
    private const val MAX_CACHE_ENTRIES = 200

    private data class CacheEntry(
        val timestamp: Long,
        val actors: List<ActorData>,
        val isEmpty: Boolean
    )

    private val cache = ConcurrentHashMap<String, CacheEntry>()
    private val inFlightKeys = KeyedMutex<String>()

    private fun buildFallback(fallbackNames: List<String>): List<ActorData> {
        if (fallbackNames.isEmpty()) return emptyList()
        val seen = HashSet<String>(fallbackNames.size * 2)
        val out = ArrayList<ActorData>(fallbackNames.size)
        for (raw in fallbackNames) {
            val clean = raw.trim()
            if (clean.isEmpty() || clean.equals("null", ignoreCase = true)) continue
            if (seen.add(clean.lowercase(Locale.ROOT))) {
                out.add(ActorData(Actor(clean)))
            }
        }
        return out
    }

    suspend fun fetchCast(
        http: Requests,
        tmdbId: Int,
        isMovie: Boolean,
        fallbackNames: List<String>
    ): List<ActorData> {
        val fallback = buildFallback(fallbackNames)
        if (tmdbId <= 0) return fallback

        val mediaType = if (isMovie) "movie" else "tv"
        val cacheKey = "$mediaType:$tmdbId"
        val now = System.currentTimeMillis()
        cache[cacheKey]?.let { entry ->
            val ttl = if (entry.isEmpty) EMPTY_CACHE_TTL_MS else CACHE_TTL_MS
            if (now - entry.timestamp < ttl) {
                return if (entry.actors.isNotEmpty()) entry.actors else fallback
            }
            cache.remove(cacheKey, entry)
        }

        return inFlightKeys.withLock(cacheKey) {
            val checkNow = System.currentTimeMillis()
            cache[cacheKey]?.let { entry ->
                val ttl = if (entry.isEmpty) EMPTY_CACHE_TTL_MS else CACHE_TTL_MS
                if (checkNow - entry.timestamp < ttl) {
                    return@withLock if (entry.actors.isNotEmpty()) entry.actors else fallback
                }
                cache.remove(cacheKey, entry)
            }

            var cacheableEmpty = false
            val parsed = try {
                val url = "https://api.themoviedb.org/3/$mediaType/$tmdbId/credits?api_key=$TMDB_API_KEY"
                val resp = http.get(url, timeout = 3L)
                if (resp.code == 404) {
                    cacheableEmpty = true
                    emptyList()
                } else if (resp.code !in 200..299) {
                    emptyList()
                } else {
                    val text = resp.text.removePrefix("\uFEFF").trimStart()
                    if (!text.startsWith("{")) {
                        emptyList()
                    } else {
                        val root = JSONObject(text)
                        val arr = root.optJSONArray("cast")
                        val result = parseCastArray(arr)
                        if (result.isEmpty() && arr != null) {
                            cacheableEmpty = true
                        }
                        result
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                emptyList()
            }

            if (parsed.isNotEmpty() || cacheableEmpty) {
                evictCacheEntries(
                    cache = cache,
                    maxSize = MAX_CACHE_ENTRIES,
                    dropCount = 50,
                    timestampOf = { it.timestamp },
                    isExpired = { cur, entry ->
                        val ttl = if (entry.isEmpty) EMPTY_CACHE_TTL_MS else CACHE_TTL_MS
                        cur - entry.timestamp >= ttl
                    }
                )
                cache[cacheKey] = CacheEntry(System.currentTimeMillis(), parsed, isEmpty = parsed.isEmpty())
            }
            if (parsed.isNotEmpty()) parsed else fallback
        }
    }

    private fun parseCastArray(castArr: JSONArray?): List<ActorData> {
        if (castArr == null || castArr.length() == 0) return emptyList()
        val maxItems = 20
        val out = ArrayList<ActorData>(minOf(castArr.length(), maxItems))
        val seenNames = HashSet<String>(minOf(castArr.length(), maxItems) * 2)
        for (i in 0 until castArr.length()) {
            if (out.size >= maxItems) break
            val obj = castArr.optJSONObject(i) ?: continue
            val actorName = obj.str("name") ?: obj.str("original_name") ?: continue
            if (!seenNames.add(actorName.lowercase(Locale.ROOT))) continue

            val profilePath = obj.str("profile_path")
            val imgUrl = when {
                profilePath == null -> null
                profilePath.startsWith("http://", ignoreCase = true) ||
                    profilePath.startsWith("https://", ignoreCase = true) -> profilePath
                profilePath.startsWith("//") -> "https:$profilePath"
                profilePath.startsWith("/") -> "$TMDB_IMAGE_BASE$profilePath"
                else -> null
            }
            val role = obj.str("character")

            out.add(ActorData(Actor(actorName, imgUrl), roleString = role))
        }
        return out
    }
}
