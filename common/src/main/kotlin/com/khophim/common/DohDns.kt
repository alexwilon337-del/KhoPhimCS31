package com.khophim.common

import okhttp3.Call
import okhttp3.Connection
import okhttp3.ConnectionPool
import okhttp3.Dispatcher
import okhttp3.Dns
import okhttp3.EventListener
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import org.json.JSONObject
import java.io.IOException
import java.io.InterruptedIOException
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ProtocolException
import java.net.Proxy
import java.net.SocketTimeoutException
import java.net.URLEncoder
import java.net.UnknownHostException
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorCompletionService
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.net.ssl.SSLPeerUnverifiedException

/**
 * DNS ưu tiên IPv4 (tránh nghẽn/treo trên tuyến IPv6 lỗi), đua DoH 1.1.1.1 & 8.8.8.8 song song
 * và tự động đẩy IP kết nối/đọc lỗi xuống cuối hàng đợi để tránh treo trên node CDN chập chờn.
 */
object DohDns : Dns {
    private const val CACHE_SOFT_TTL_MS = 10 * 60 * 1000L
    private const val CACHE_TTL_MS = 20 * 60 * 1000L
    private const val CACHE_MAX_ENTRIES = 512
    private const val NEGATIVE_CACHE_TTL_MS = 15 * 1000L
    private const val NEGATIVE_CACHE_MAX_ENTRIES = 256
    private const val IP_DEMOTE_MS = 3 * 60 * 1000L
    private const val ALL_DEMOTED_RECHECK_MS = 15 * 1000L
    private const val IP_SOFT_FAILURE_WINDOW_MS = 60 * 1000L
    private const val IP_SOFT_FAILURE_THRESHOLD = 2
    private const val SYSTEM_DNS_FAST_WAIT_MS = 90L
    private const val SWR_REFRESH_COOLDOWN_MS = 60 * 1000L
    private const val DOH_RACE_DEADLINE_MS = 1800L
    private const val APP_FALLBACK_TIMEOUT_MS = 1500L
    private const val IN_FLIGHT_WAIT_MS = 2500L
    private const val DOH_MAX_RESPONSE_BYTES = 64 * 1024
    private const val DOH_CIRCUIT_THRESHOLD = 3
    private const val DOH_CIRCUIT_BASE_BACKOFF_MS = 15 * 1000L
    private const val DOH_CIRCUIT_MAX_BACKOFF_MS = 5 * 60 * 1000L

    private class InFlightLookup {
        val latch = CountDownLatch(1)

        @Volatile
        var result: List<InetAddress>? = null

        @Volatile
        var error: UnknownHostException? = null

        @Volatile
        var leaderInterrupted: Boolean = false
    }

    private class EndpointHealth {
        val consecutiveFailures = AtomicInteger(0)

        @Volatile
        var openUntilMs: Long = 0L

        fun isOpen(now: Long): Boolean {
            val openUntil = openUntilMs
            if (openUntil <= now) return false
            if (openUntil - now > DOH_CIRCUIT_MAX_BACKOFF_MS) {
                openUntilMs = 0L
                return false
            }
            return true
        }

        fun recordSuccess() {
            consecutiveFailures.set(0)
            openUntilMs = 0L
        }

        fun recordFailure(now: Long) {
            val fails = consecutiveFailures.incrementAndGet()
            if (fails >= DOH_CIRCUIT_THRESHOLD) {
                val shift = minOf(fails - DOH_CIRCUIT_THRESHOLD, 4)
                val backoff = minOf(DOH_CIRCUIT_MAX_BACKOFF_MS, DOH_CIRCUIT_BASE_BACKOFF_MS shl shift)
                openUntilMs = now + backoff
            }
        }
    }

    private data class DohEndpoint(
        val id: String,
        val urlPrefix: String,
        val health: EndpointHealth = EndpointHealth()
    )

    private data class DohFetchOutcome(
        val addrs: List<InetAddress>,
        val cleanAnswer: Boolean
    )

    private val dohEndpoints = listOf(
        DohEndpoint("1.1.1.1", "https://1.1.1.1/dns-query?name="),
        DohEndpoint("8.8.8.8", "https://8.8.8.8/resolve?name=")
    )

    private val cache = ConcurrentHashMap<String, Pair<Long, List<InetAddress>>>()
    private val negativeCache = ConcurrentHashMap<String, Long>()
    private val demotedIps = ConcurrentHashMap<String, Long>()
    private val lastDemotedRecheckAt = ConcurrentHashMap<String, Long>()
    private val lastRefreshAttemptAt = ConcurrentHashMap<String, Long>()
    private val softFailures = ConcurrentHashMap<String, Pair<Long, Int>>()
    private val inFlightLookups = ConcurrentHashMap<String, InFlightLookup>()
    private val refreshingHosts: MutableSet<String> =
        java.util.Collections.newSetFromMap(ConcurrentHashMap<String, Boolean>())

    private val sysDnsPool = ThreadPoolExecutor(
        0,
        12,
        30L,
        TimeUnit.SECONDS,
        SynchronousQueue(),
        ThreadFactory { r -> Thread(r, "doh-sys-dns").apply { isDaemon = true } },
        ThreadPoolExecutor.AbortPolicy()
    )

    // Tách pool DoH riêng để các cuộc gọi getaddrinfo hệ thống bị treo không làm nghẽn DoH HTTPS
    private val dohPool = ThreadPoolExecutor(
        0,
        16,
        30L,
        TimeUnit.SECONDS,
        SynchronousQueue(),
        ThreadFactory { r -> Thread(r, "doh-http-dns").apply { isDaemon = true } },
        ThreadPoolExecutor.AbortPolicy()
    )

    // Pool riêng cho làm mới nền (chạy tuần tự) để không bao giờ tự làm cạn dohPool của foreground race
    private val dohRefreshPool = ThreadPoolExecutor(
        0,
        2,
        30L,
        TimeUnit.SECONDS,
        SynchronousQueue(),
        ThreadFactory { r -> Thread(r, "doh-refresh-dns").apply { isDaemon = true } },
        ThreadPoolExecutor.AbortPolicy()
    )

    @Volatile
    private var upstreamFallbackDns: Dns? = null

    private val sharedConnectionPool = ConnectionPool(16, 3, TimeUnit.MINUTES)
    private val sharedDispatcher = Dispatcher().apply {
        maxRequests = 48
        maxRequestsPerHost = 12
    }

    private val dohQueryClient: OkHttpClient by lazy {
        OkHttpClient.Builder()
            .dns(Dns.SYSTEM)
            .connectionPool(ConnectionPool(4, 2, TimeUnit.MINUTES))
            .pingInterval(20, TimeUnit.SECONDS)
            .connectTimeout(1500, TimeUnit.MILLISECONDS)
            .readTimeout(1700, TimeUnit.MILLISECONDS)
            .callTimeout(1800, TimeUnit.MILLISECONDS)
            .build()
    }

    private fun ipKey(hostname: String, addr: InetAddress): String {
        val ip = addr.hostAddress ?: return ""
        return "${hostname.lowercase(Locale.ROOT)}|$ip"
    }

    private fun putCache(hostKey: String, now: Long, addrs: List<InetAddress>) {
        if (addrs.isEmpty()) return
        negativeCache.remove(hostKey)
        if (cache.size >= CACHE_MAX_ENTRIES && !cache.containsKey(hostKey)) {
            for ((k, entry) in cache.entries.toList()) {
                if (now - entry.first >= CACHE_TTL_MS) cache.remove(k, entry)
            }
            if (cache.size >= CACHE_MAX_ENTRIES) {
                cache.entries.sortedBy { it.value.first }.take(64).forEach { cache.remove(it.key, it.value) }
            }
        }
        cache[hostKey] = now to addrs
    }

    private fun putNegativeCache(hostKey: String, now: Long) {
        if (negativeCache.size >= NEGATIVE_CACHE_MAX_ENTRIES && !negativeCache.containsKey(hostKey)) {
            for ((k, exp) in negativeCache.entries.toList()) {
                if (exp <= now) negativeCache.remove(k, exp)
            }
            if (negativeCache.size >= NEGATIVE_CACHE_MAX_ENTRIES) {
                negativeCache.entries.sortedBy { it.value }.take(64).forEach { negativeCache.remove(it.key, it.value) }
            }
        }
        negativeCache[hostKey] = now + NEGATIVE_CACHE_TTL_MS
    }

    private fun isNegativeCached(hostKey: String, now: Long): Boolean {
        val exp = negativeCache[hostKey] ?: return false
        if (exp <= now || exp - now > NEGATIVE_CACHE_TTL_MS) {
            negativeCache.remove(hostKey, exp)
            return false
        }
        return true
    }

    private fun isValidIpv4Literal(host: String): Boolean {
        val len = host.length
        if (len < 7 || len > 15) return false
        var parts = 0
        var value = 0
        var digits = 0
        for (i in 0 until len) {
            val c = host[i]
            if (c in '0'..'9') {
                if (digits == 1 && value == 0) return false
                value = value * 10 + (c - '0')
                digits++
                if (digits > 3 || value > 255) return false
            } else if (c == '.') {
                if (digits == 0) return false
                parts++
                if (parts > 3) return false
                value = 0
                digits = 0
            } else {
                return false
            }
        }
        return parts == 3 && digits > 0
    }

    private fun isIpLiteral(hostname: String): Boolean {
        if (isValidIpv4Literal(hostname)) return true
        return hostname.contains(':')
    }

    /** Đánh dấu tạm thời một IP bị lỗi kết nối/timeout để các request sau ưu tiên IP khác trước. */
    fun reportFailure(hostname: String, addr: InetAddress?) {
        if (addr == null || hostname.isBlank() || addr.isLoopbackAddress || isIpLiteral(hostname)) return
        val key = ipKey(hostname, addr)
        if (key.isEmpty()) return
        val now = System.currentTimeMillis()
        demotedIps[key] = now + IP_DEMOTE_MS
        softFailures.remove(key)
        if (demotedIps.size > 512) {
            for ((k, exp) in demotedIps.entries.toList()) {
                if (exp <= now || exp - now > IP_DEMOTE_MS) demotedIps.remove(k, exp)
            }
        }
    }

    private fun recordSoftFailure(hostname: String, addr: InetAddress?) {
        if (addr == null || hostname.isBlank() || addr.isLoopbackAddress || isIpLiteral(hostname)) return
        val key = ipKey(hostname, addr)
        if (key.isEmpty()) return
        val now = System.currentTimeMillis()
        val shouldDemote = synchronized(softFailures) {
            val prev = softFailures[key]
            val count = if (prev != null && (now - prev.first) in 0L..IP_SOFT_FAILURE_WINDOW_MS) {
                prev.second + 1
            } else {
                1
            }
            if (count >= IP_SOFT_FAILURE_THRESHOLD) {
                softFailures.remove(key)
                true
            } else {
                if (softFailures.size > 512 && !softFailures.containsKey(key)) {
                    for ((k, entry) in softFailures.entries.toList()) {
                        if (now < entry.first || now - entry.first > IP_SOFT_FAILURE_WINDOW_MS) {
                            softFailures.remove(k, entry)
                        }
                    }
                }
                softFailures[key] = now to count
                false
            }
        }
        if (shouldDemote) {
            demotedIps[key] = now + IP_DEMOTE_MS
            if (demotedIps.size > 512) {
                for ((k, exp) in demotedIps.entries.toList()) {
                    if (exp <= now || exp - now > IP_DEMOTE_MS) demotedIps.remove(k, exp)
                }
            }
        }
    }

    fun reportSuccess(hostname: String, addr: InetAddress?) {
        if (addr == null || hostname.isBlank()) return
        if (demotedIps.isEmpty() && softFailures.isEmpty() && lastDemotedRecheckAt.isEmpty()) return
        if (addr.isLoopbackAddress || isIpLiteral(hostname)) return
        val hostKey = hostname.lowercase(Locale.ROOT)
        val key = ipKey(hostname, addr)
        if (key.isEmpty()) return
        demotedIps.remove(key)
        softFailures.remove(key)
        lastDemotedRecheckAt.remove(hostKey)
    }

    private fun isDemotedRecheckCooling(hostKey: String, now: Long): Boolean {
        val lastAt = lastDemotedRecheckAt[hostKey] ?: return false
        if (now < lastAt || now - lastAt >= ALL_DEMOTED_RECHECK_MS) {
            lastDemotedRecheckAt.remove(hostKey, lastAt)
            return false
        }
        return true
    }

    private fun markDemotedRecheck(hostKey: String, now: Long) {
        if (lastDemotedRecheckAt.size > 256 && !lastDemotedRecheckAt.containsKey(hostKey)) {
            for ((k, ts) in lastDemotedRecheckAt.entries.toList()) {
                if (now < ts || now - ts >= ALL_DEMOTED_RECHECK_MS) {
                    lastDemotedRecheckAt.remove(k, ts)
                }
            }
        }
        lastDemotedRecheckAt[hostKey] = now
    }

    private fun isDemoted(hostname: String, addr: InetAddress, now: Long): Boolean {
        if (demotedIps.isEmpty()) return false
        val key = ipKey(hostname, addr)
        if (key.isEmpty()) return false
        val exp = demotedIps[key] ?: return false
        if (exp <= now || exp - now > IP_DEMOTE_MS) {
            demotedIps.remove(key, exp)
            return false
        }
        return true
    }

    private fun prioritizeHealthy(hostname: String, addrs: List<InetAddress>, now: Long): List<InetAddress> {
        if (addrs.size <= 1) return addrs
        val healthy = ArrayList<InetAddress>(addrs.size)
        val demoted = ArrayList<InetAddress>(addrs.size)
        for (addr in addrs) {
            if (isDemoted(hostname, addr, now)) demoted.add(addr) else healthy.add(addr)
        }
        return if (healthy.isEmpty()) addrs else healthy + demoted
    }

    private fun mergeIpv4First(primary: List<InetAddress>, extra: List<InetAddress>): List<InetAddress> {
        val out = ArrayList<InetAddress>(primary.size + extra.size)
        val seen = HashSet<String>()
        for (addr in primary) {
            val ip = addr.hostAddress ?: continue
            if (seen.add(ip)) out.add(addr)
        }
        for (addr in extra) {
            val ip = addr.hostAddress ?: continue
            if (seen.add(ip)) out.add(addr)
        }
        // Only drop IPv6 when primary itself contains IPv4 so fresh IPv6 is not lost to stale cached IPv4
        val primaryHasV4 = primary.any { it is Inet4Address }
        val v4 = out.filterIsInstance<Inet4Address>()
        return if (primaryHasV4 && v4.isNotEmpty()) v4 else out
    }

    override fun lookup(hostname: String): List<InetAddress> {
        if (hostname == "1.1.1.1" || hostname == "8.8.8.8" ||
            hostname == "127.0.0.1" || hostname == "localhost" ||
            hostname == "::1" || isIpLiteral(hostname)
        ) {
            return Dns.SYSTEM.lookup(hostname)
        }

        val hostKey = hostname.lowercase(Locale.ROOT)
        val now = System.currentTimeMillis()
        val cachedEntry = cache[hostKey]
        val cachedAddrs = cachedEntry?.second.orEmpty()
        val cacheAge = if (cachedEntry != null) now - cachedEntry.first else Long.MAX_VALUE
        val validCache = cachedEntry != null && cacheAge in 0L until CACHE_TTL_MS && cachedAddrs.isNotEmpty()
        val allCachedDemoted = validCache && cachedAddrs.all { isDemoted(hostKey, it, now) }
        if (validCache && (!allCachedDemoted || isDemotedRecheckCooling(hostKey, now))) {
            // Stale-while-revalidate: làm mới nền sau soft TTL để không chặn phát video tại mốc 20 phút
            if (!allCachedDemoted && cacheAge >= CACHE_SOFT_TTL_MS) {
                scheduleBackgroundRefresh(hostname, hostKey, emptyList())
            }
            return prioritizeHealthy(hostKey, cachedAddrs, now)
        }

        if (!validCache && isNegativeCached(hostKey, now)) {
            throw UnknownHostException("Negative-cached host \"$hostname\"")
        }

        // Gộp các request DNS đồng thời cho cùng hostname (tránh thundering herd lên hệ thống & DoH)
        return lookupCoalesced(hostname, hostKey, cachedEntry, allCachedDemoted, now, allowRetryAfterInterrupt = true)
    }

    private fun lookupCoalesced(
        hostname: String,
        hostKey: String,
        cachedEntry: Pair<Long, List<InetAddress>>?,
        allCachedDemoted: Boolean,
        now: Long,
        allowRetryAfterInterrupt: Boolean
    ): List<InetAddress> {
        val myInFlight = InFlightLookup()
        val existing = inFlightLookups.putIfAbsent(hostKey, myInFlight)
        if (existing != null) {
            val completed = try {
                existing.latch.await(IN_FLIGHT_WAIT_MS, TimeUnit.MILLISECONDS)
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                false
            } catch (_: Exception) {
                false
            }
            if (completed) {
                val res = existing.result
                if (!res.isNullOrEmpty()) {
                    return prioritizeHealthy(hostKey, res, System.currentTimeMillis())
                }
                if (existing.leaderInterrupted && allowRetryAfterInterrupt && !Thread.currentThread().isInterrupted) {
                    val retryNow = System.currentTimeMillis()
                    return lookupCoalesced(
                        hostname,
                        hostKey,
                        cache[hostKey] ?: cachedEntry,
                        allCachedDemoted,
                        retryNow,
                        allowRetryAfterInterrupt = false
                    )
                }
                existing.error?.let { throw it }
            }
            // Fallback cache cũ nếu leader timeout hoặc thất bại tạm thời
            cache[hostKey]?.second?.takeIf { it.isNotEmpty() }?.let {
                return prioritizeHealthy(hostKey, it, System.currentTimeMillis())
            }
            throw UnknownHostException("Unable to resolve host \"$hostname\" (coalesced lookup)")
        }

        try {
            val resolved = lookupAsLeader(hostname, hostKey, cachedEntry, allCachedDemoted, now)
            myInFlight.result = resolved
            return resolved
        } catch (e: UnknownHostException) {
            if (Thread.currentThread().isInterrupted) {
                myInFlight.leaderInterrupted = true
            } else {
                myInFlight.error = e
            }
            throw e
        } finally {
            inFlightLookups.remove(hostKey, myInFlight)
            myInFlight.latch.countDown()
        }
    }

    private fun scheduleBackgroundRefresh(
        hostname: String,
        hostKey: String,
        baseIpv4: List<InetAddress>
    ) {
        val now = System.currentTimeMillis()
        val lastAt = lastRefreshAttemptAt[hostKey]
        if (lastAt != null && (now - lastAt) in 0L until SWR_REFRESH_COOLDOWN_MS) return
        if (!refreshingHosts.add(hostKey)) return
        if (lastRefreshAttemptAt.size > 512 && !lastRefreshAttemptAt.containsKey(hostKey)) {
            for ((k, ts) in lastRefreshAttemptAt.entries.toList()) {
                if (now < ts || now - ts >= SWR_REFRESH_COOLDOWN_MS) {
                    lastRefreshAttemptAt.remove(k, ts)
                }
            }
        }
        lastRefreshAttemptAt[hostKey] = now
        runCatching {
            dohRefreshPool.execute {
                try {
                    val extra = resolveViaDohSequential(hostname)
                    if (extra.isNotEmpty()) {
                        val merged = if (baseIpv4.isNotEmpty()) mergeIpv4First(baseIpv4, extra) else extra
                        putCache(hostKey, System.currentTimeMillis(), merged)
                    }
                } finally {
                    refreshingHosts.remove(hostKey)
                }
            }
        }.onFailure {
            refreshingHosts.remove(hostKey)
        }
    }

    private fun isUsableResolvedAddr(addr: InetAddress): Boolean =
        !addr.isLoopbackAddress && !addr.isAnyLocalAddress && !addr.isMulticastAddress && !addr.isLinkLocalAddress

    private fun lookupAsLeader(
        hostname: String,
        hostKey: String,
        cachedEntry: Pair<Long, List<InetAddress>>?,
        allCachedDemoted: Boolean,
        now: Long
    ): List<InetAddress> {
        val sysFut = submitSystemLookup(hostname)
        val fastSys = if (allCachedDemoted) {
            emptyList()
        } else {
            awaitLookup(sysFut, SYSTEM_DNS_FAST_WAIT_MS)
                .filter(::isUsableResolvedAddr)
        }
        if (Thread.currentThread().isInterrupted) {
            throw UnknownHostException("DNS lookup interrupted for \"$hostname\"")
        }

        val fastIpv4 = fastSys.filterIsInstance<Inet4Address>()
        val fastNow = System.currentTimeMillis()
        val fastHasHealthy = fastIpv4.any { !isDemoted(hostKey, it, fastNow) }
        if (fastIpv4.isNotEmpty() && fastHasHealthy) {
            lastDemotedRecheckAt.remove(hostKey)
            putCache(hostKey, fastNow, fastIpv4)
            // Nếu DNS hệ thống chỉ trả về 1 IP, làm giàu thêm danh sách IP từ DoH ở nền để sẵn sàng dự phòng khi IP đầu chậm
            if (fastIpv4.size == 1 && !allCachedDemoted) {
                scheduleBackgroundRefresh(hostname, hostKey, fastIpv4)
            }
            return prioritizeHealthy(hostKey, fastIpv4, fastNow)
        }

        // System DNS chậm hoặc toàn bộ IP trả về/cache đều đang bị demote: đua song song system DNS (nếu chưa xong) với DoH 1.1.1.1 & 8.8.8.8
        val preferHealthy = allCachedDemoted || fastIpv4.isNotEmpty()
        val (raced, dohCleanEmpty) = raceSystemAndDoh(hostname, sysFut, hostKey, preferHealthy)
        if (Thread.currentThread().isInterrupted && raced.isEmpty()) {
            throw UnknownHostException("DNS lookup interrupted for \"$hostname\"")
        }
        if (raced.isNotEmpty()) {
            val storeNow = System.currentTimeMillis()
            // Chỉ gộp IP cũ khi entry chưa hết hạn để không gia hạn vĩnh viễn IP CDN cũ đã xoay vòng
            val baseList = if (cachedEntry != null && (storeNow - cachedEntry.first) in 0L until CACHE_TTL_MS) {
                cachedEntry.second
            } else {
                emptyList()
            }
            val merged = mergeIpv4First(raced, baseList)
            putCache(hostKey, storeNow, merged)
            val mergedAllDemoted = merged.all { isDemoted(hostKey, it, storeNow) }
            if (preferHealthy && mergedAllDemoted) {
                markDemotedRecheck(hostKey, storeNow)
                if (sysFut != null && sysFut.isDone) {
                    val sysV6 = awaitLookup(sysFut, 0L)
                        .filter { it !is Inet4Address && isUsableResolvedAddr(it) }
                    if (sysV6.isNotEmpty()) {
                        // Giữ IPv4 trước để tránh treo kết nối trên tuyến IPv6 lỗi (Android TV) khi IPv4 chỉ mới lỗi tạm thời
                        val orderedV4 = prioritizeHealthy(hostKey, merged, storeNow)
                        val orderedV6 = prioritizeHealthy(hostKey, sysV6, storeNow)
                        return orderedV4 + orderedV6
                    }
                }
            } else {
                lastDemotedRecheckAt.remove(hostKey)
            }
            return prioritizeHealthy(hostKey, merged, storeNow)
        }
        if (Thread.currentThread().isInterrupted) {
            throw UnknownHostException("DNS lookup interrupted for \"$hostname\"")
        }

        val lateSys = fastSys.ifEmpty {
            awaitLookup(sysFut, 50L).filter(::isUsableResolvedAddr)
        }
        if (lateSys.isNotEmpty()) {
            val preferred = lateSys.filterIsInstance<Inet4Address>().ifEmpty { lateSys }
            val storeNow = System.currentTimeMillis()
            putCache(hostKey, storeNow, preferred)
            if (preferHealthy && preferred.all { isDemoted(hostKey, it, storeNow) }) {
                markDemotedRecheck(hostKey, storeNow)
                val sysV6 = lateSys.filter { it !is Inet4Address }
                if (sysV6.isNotEmpty()) {
                    val orderedV4 = prioritizeHealthy(hostKey, preferred, storeNow)
                    val orderedV6 = prioritizeHealthy(hostKey, sysV6, storeNow)
                    return orderedV4 + orderedV6
                }
            } else {
                lastDemotedRecheckAt.remove(hostKey)
            }
            return prioritizeHealthy(hostKey, preferred, storeNow)
        }
        if (Thread.currentThread().isInterrupted) {
            throw UnknownHostException("DNS lookup interrupted for \"$hostname\"")
        }

        val fallback = upstreamFallbackDns
        val appFallback = if (fallback != null && fallback !== this && fallback !== Dns.SYSTEM) {
            val fbFut = try {
                dohPool.submit<List<InetAddress>> {
                    try {
                        fallback.lookup(hostname)
                    } catch (_: Throwable) {
                        emptyList()
                    }
                }
            } catch (_: Exception) {
                null
            }
            val result = awaitLookup(fbFut, APP_FALLBACK_TIMEOUT_MS).filter(::isUsableResolvedAddr)
            if (fbFut != null && !fbFut.isDone) fbFut.cancel(true)
            result
        } else {
            emptyList()
        }
        if (appFallback.isNotEmpty()) {
            val preferred = appFallback.filterIsInstance<Inet4Address>().ifEmpty { appFallback }
            val storeNow = System.currentTimeMillis()
            putCache(hostKey, storeNow, preferred)
            if (preferred.any { !isDemoted(hostKey, it, storeNow) }) {
                lastDemotedRecheckAt.remove(hostKey)
            } else if (preferHealthy) {
                markDemotedRecheck(hostKey, storeNow)
            }
            return prioritizeHealthy(hostKey, preferred, storeNow)
        }

        // Fallback về IP đã cache trước đó nếu DNS mạng/DoH chập chờn tạm thời giữa lúc phát
        if (cachedEntry != null && cachedEntry.second.isNotEmpty()) {
            if (preferHealthy) markDemotedRecheck(hostKey, System.currentTimeMillis())
            return prioritizeHealthy(hostKey, cachedEntry.second, now)
        }

        // Chỉ negative-cache khi cả system DNS thực sự hoàn tất rỗng và ít nhất một DoH trả NXDOMAIN (status 3)
        if (!Thread.currentThread().isInterrupted && dohCleanEmpty && sysFut != null && sysFut.isDone) {
            putNegativeCache(hostKey, System.currentTimeMillis())
        }

        throw UnknownHostException("Unable to resolve host \"$hostname\" via system DNS or DoH")
    }

    private fun submitSystemLookup(hostname: String): java.util.concurrent.Future<List<InetAddress>>? {
        return try {
            sysDnsPool.submit<List<InetAddress>> {
                try {
                    Dns.SYSTEM.lookup(hostname)
                } catch (_: Throwable) {
                    emptyList()
                }
            }
        } catch (_: Exception) {
            null
        }
    }

    private fun awaitLookup(
        fut: java.util.concurrent.Future<List<InetAddress>>?,
        timeoutMs: Long
    ): List<InetAddress> {
        if (fut == null) return emptyList()
        return try {
            fut.get(timeoutMs, TimeUnit.MILLISECONDS)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            emptyList()
        } catch (_: Exception) {
            emptyList()
        }
    }

    private fun readBodyBounded(resp: Response, maxBytes: Int): String? {
        val body = resp.body ?: return null
        val contentLen = body.contentLength()
        if (contentLen > maxBytes) return null
        val input = body.byteStream()
        val out = java.io.ByteArrayOutputStream(if (contentLen in 1..maxBytes) contentLen.toInt() else 4096)
        val buf = ByteArray(4096)
        var total = 0
        while (true) {
            val n = input.read(buf)
            if (n < 0) break
            total += n
            if (total > maxBytes) return null
            out.write(buf, 0, n)
        }
        return out.toString("UTF-8")
    }

    private fun selectDohEndpoints(now: Long): List<DohEndpoint> {
        val healthy = dohEndpoints.filter { !it.health.isOpen(now) }
        if (healthy.isNotEmpty()) return healthy
        // Nếu mọi endpoint đều đang mở circuit, half-open thử endpoint sắp hết backoff nhất để tự hồi phục
        val nextProbe = dohEndpoints.minByOrNull { it.health.openUntilMs }
        return if (nextProbe != null) listOf(nextProbe) else dohEndpoints
    }

    private fun shouldIgnoreDohFailure(raceDone: AtomicBoolean): Boolean =
        raceDone.get() || Thread.currentThread().isInterrupted

    private fun fetchDohEndpoint(
        endpoint: DohEndpoint,
        encodedHost: String,
        raceDone: AtomicBoolean,
        activeCalls: MutableList<Call>? = null
    ): DohFetchOutcome {
        if (shouldIgnoreDohFailure(raceDone)) {
            return DohFetchOutcome(emptyList(), cleanAnswer = false)
        }
        val url = "${endpoint.urlPrefix}$encodedHost&type=A"
        var call: Call? = null
        return try {
            val req = Request.Builder()
                .url(url)
                .header("Accept", "application/dns-json")
                .build()
            val created = dohQueryClient.newCall(req)
            call = created
            if (activeCalls != null) {
                var aborted = false
                synchronized(activeCalls) {
                    if (raceDone.get()) {
                        aborted = true
                    } else {
                        activeCalls.add(created)
                    }
                }
                if (aborted) {
                    created.cancel()
                    return DohFetchOutcome(emptyList(), cleanAnswer = false)
                }
            }
            created.execute().use { resp ->
                if (!resp.isSuccessful) {
                    if (!shouldIgnoreDohFailure(raceDone)) {
                        endpoint.health.recordFailure(System.currentTimeMillis())
                    }
                    return DohFetchOutcome(emptyList(), cleanAnswer = false)
                }
                val rawBody = readBodyBounded(resp, DOH_MAX_RESPONSE_BYTES)
                val body = rawBody?.removePrefix("\uFEFF")?.trimStart()
                if (body.isNullOrBlank() || !body.startsWith("{")) {
                    if (!shouldIgnoreDohFailure(raceDone)) {
                        endpoint.health.recordFailure(System.currentTimeMillis())
                    }
                    return DohFetchOutcome(emptyList(), cleanAnswer = false)
                }
                val json = JSONObject(body)
                val status = json.optInt("Status", 0)
                if (status != 0 && status != 3) { // SERVFAIL / FORMERR / NOTIMP / REFUSED
                    if (!shouldIgnoreDohFailure(raceDone)) {
                        endpoint.health.recordFailure(System.currentTimeMillis())
                    }
                    return DohFetchOutcome(emptyList(), cleanAnswer = false)
                }
                endpoint.health.recordSuccess()
                val answers = json.optJSONArray("Answer")
                    ?: return DohFetchOutcome(emptyList(), cleanAnswer = (status == 3))
                val addrs = ArrayList<InetAddress>(answers.length())
                for (i in 0 until answers.length()) {
                    val ans = answers.optJSONObject(i) ?: continue
                    if (ans.optInt("type") == 1) {
                        val ip = ans.optString("data").trim()
                        if (isValidIpv4Literal(ip)) {
                            runCatching { InetAddress.getByName(ip) }.getOrNull()
                                ?.takeIf { it is Inet4Address && isUsableResolvedAddr(it) }
                                ?.let { addrs.add(it) }
                        }
                    }
                }
                DohFetchOutcome(addrs, cleanAnswer = (status == 3))
            }
        } catch (_: Exception) {
            // Không mở circuit breaker cho endpoint thua cuộc bị race cancel/interrupt
            if (!shouldIgnoreDohFailure(raceDone) && call?.isCanceled() != true) {
                endpoint.health.recordFailure(System.currentTimeMillis())
            }
            DohFetchOutcome(emptyList(), cleanAnswer = false)
        } finally {
            if (activeCalls != null && call != null) {
                synchronized(activeCalls) { activeCalls.remove(call) }
            }
        }
    }

    private fun raceSystemAndDoh(
        hostname: String,
        sysFut: java.util.concurrent.Future<List<InetAddress>>?,
        hostKey: String,
        preferHealthy: Boolean
    ): Pair<List<InetAddress>, Boolean> {
        if (Thread.currentThread().isInterrupted) {
            return emptyList<InetAddress>() to false
        }
        val encoded = URLEncoder.encode(hostname, "UTF-8")
        val endpoints = selectDohEndpoints(System.currentTimeMillis())
        val futs = ArrayList<java.util.concurrent.Future<DohFetchOutcome>>(endpoints.size)
        val activeCalls = ArrayList<Call>(endpoints.size)
        val raceDone = AtomicBoolean(false)
        var sawCleanAnswer = false
        var sysChecked = (sysFut == null)
        return try {
            val ecs = ExecutorCompletionService<DohFetchOutcome>(dohPool)
            for (ep in endpoints) {
                runCatching {
                    futs.add(ecs.submit(java.util.concurrent.Callable { fetchDohEndpoint(ep, encoded, raceDone, activeCalls) }))
                }
            }
            val deadline = System.currentTimeMillis() + DOH_RACE_DEADLINE_MS
            var fallbackDemotedV4: List<InetAddress> = emptyList()
            var fallbackV6: List<InetAddress> = emptyList()
            var completedDoh = 0
            while (completedDoh < futs.size || !sysChecked) {
                if (!sysChecked && sysFut != null && sysFut.isDone) {
                    sysChecked = true
                    val sysAddrs = awaitLookup(sysFut, 0L)
                        .filter(::isUsableResolvedAddr)
                    val v4 = sysAddrs.filterIsInstance<Inet4Address>()
                    if (v4.isNotEmpty()) {
                        val checkNow = System.currentTimeMillis()
                        if (!preferHealthy || v4.any { !isDemoted(hostKey, it, checkNow) }) {
                            return v4 to true
                        }
                        if (fallbackDemotedV4.isEmpty()) fallbackDemotedV4 = v4
                    }
                    if (fallbackV6.isEmpty() && sysAddrs.any { it !is Inet4Address }) {
                        fallbackV6 = sysAddrs.filter { it !is Inet4Address }
                    }
                }
                val remain = deadline - System.currentTimeMillis()
                if (remain <= 0L) break
                if (completedDoh < futs.size) {
                    val waitMs = if (!sysChecked) minOf(remain, 80L) else remain
                    val fut = ecs.poll(waitMs, TimeUnit.MILLISECONDS) ?: continue
                    completedDoh++
                    val outcome = runCatching { fut.get() }.getOrNull() ?: continue
                    if (outcome.cleanAnswer) sawCleanAnswer = true
                    val v4 = outcome.addrs.filterIsInstance<Inet4Address>()
                    if (v4.isNotEmpty()) {
                        val checkNow = System.currentTimeMillis()
                        if (!preferHealthy || v4.any { !isDemoted(hostKey, it, checkNow) }) {
                            return v4 to true
                        }
                        if (fallbackDemotedV4.isEmpty()) fallbackDemotedV4 = v4
                    }
                    if (fallbackV6.isEmpty() && outcome.addrs.any { it !is Inet4Address }) {
                        fallbackV6 = outcome.addrs.filter { it !is Inet4Address }
                    }
                } else {
                    val sysAddrs = awaitLookup(sysFut, remain)
                        .filter(::isUsableResolvedAddr)
                    sysChecked = true
                    val v4 = sysAddrs.filterIsInstance<Inet4Address>()
                    if (v4.isNotEmpty()) {
                        val checkNow = System.currentTimeMillis()
                        if (!preferHealthy || v4.any { !isDemoted(hostKey, it, checkNow) }) {
                            return v4 to true
                        }
                        if (fallbackDemotedV4.isEmpty()) fallbackDemotedV4 = v4
                    }
                    if (fallbackV6.isEmpty() && sysAddrs.any { it !is Inet4Address }) {
                        fallbackV6 = sysAddrs.filter { it !is Inet4Address }
                    }
                    break
                }
            }
            if (fallbackDemotedV4.isNotEmpty()) fallbackDemotedV4 to true else fallbackV6 to sawCleanAnswer
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            emptyList<InetAddress>() to sawCleanAnswer
        } catch (_: Exception) {
            emptyList<InetAddress>() to sawCleanAnswer
        } finally {
            raceDone.set(true)
            val toCancel = synchronized(activeCalls) {
                val copy = ArrayList(activeCalls)
                activeCalls.clear()
                copy
            }
            for (c in toCancel) {
                runCatching { c.cancel() }
            }
            for (f in futs) {
                if (!f.isDone) f.cancel(true)
            }
        }
    }

    private fun resolveViaDohSequential(hostname: String): List<InetAddress> {
        val encoded = URLEncoder.encode(hostname, "UTF-8")
        val endpoints = selectDohEndpoints(System.currentTimeMillis())
        val unusedCancel = AtomicBoolean(false)
        for (ep in endpoints) {
            val outcome = fetchDohEndpoint(ep, encoded, unusedCancel)
            if (outcome.addrs.isNotEmpty()) {
                return outcome.addrs
            }
        }
        return emptyList()
    }

    private val ipHealthEventListenerFactory = EventListener.Factory {
        object : EventListener() {
            @Volatile
            private var activeHost: String = ""

            @Volatile
            private var activeAddr: InetAddress? = null

            @Volatile
            private var redirected: Boolean = false

            override fun connectStart(call: Call, inetSocketAddress: InetSocketAddress, proxy: Proxy) {
                if (!redirected && proxy.type() == Proxy.Type.DIRECT) {
                    activeHost = call.request().url.host
                    activeAddr = inetSocketAddress.address
                } else {
                    activeHost = ""
                    activeAddr = null
                }
            }

            override fun connectEnd(
                call: Call,
                inetSocketAddress: InetSocketAddress,
                proxy: Proxy,
                protocol: Protocol?
            ) {
                if (!redirected && proxy.type() == Proxy.Type.DIRECT) {
                    reportSuccess(call.request().url.host, inetSocketAddress.address)
                }
            }

            override fun connectFailed(
                call: Call,
                inetSocketAddress: InetSocketAddress,
                proxy: Proxy,
                protocol: Protocol?,
                ioe: IOException
            ) {
                if (!call.isCanceled() && !redirected && proxy.type() == Proxy.Type.DIRECT) {
                    reportFailure(call.request().url.host, inetSocketAddress.address)
                }
            }

            override fun connectionAcquired(call: Call, connection: Connection) {
                if (connection.route().proxy.type() == Proxy.Type.DIRECT) {
                    activeHost = connection.route().address.url.host
                    activeAddr = connection.route().socketAddress.address
                } else {
                    activeHost = ""
                    activeAddr = null
                }
                redirected = false
            }

            override fun responseHeadersEnd(call: Call, response: Response) {
                // Xóa tham chiếu host/IP cũ khi server trả 3xx redirect để không đánh dấu lỗi nhầm nếu hop sau lỗi DNS/connect
                if (response.code in 300..399) {
                    if (activeHost.isNotEmpty() && activeAddr != null) {
                        reportSuccess(activeHost, activeAddr)
                    }
                    activeHost = ""
                    activeAddr = null
                    redirected = true
                } else if (response.code in 200..299 && activeHost.isNotEmpty() && activeAddr != null) {
                    reportSuccess(activeHost, activeAddr)
                }
            }

            override fun callFailed(call: Call, ioe: IOException) {
                val msg = ioe.message
                if (
                    !call.isCanceled() &&
                    !msg.equals("Canceled", ignoreCase = true) &&
                    !msg.equals("Socket closed", ignoreCase = true) &&
                    ioe !is UnknownHostException &&
                    ioe !is ProtocolException &&
                    ioe !is SSLPeerUnverifiedException &&
                    ioe.javaClass.simpleName != "StreamResetException" &&
                    (ioe !is InterruptedIOException || ioe is SocketTimeoutException)
                ) {
                    val host = activeHost
                    val addr = activeAddr
                    if (host.isNotEmpty() && addr != null) {
                        recordSoftFailure(host, addr)
                    }
                }
            }
        }
    }

    fun buildOptimizedClient(
        baseClient: OkHttpClient,
        connectTimeoutSec: Long = 6L,
        readTimeoutSec: Long = 12L,
        maxRequestsPerHost: Int = 12
    ): OkHttpClient {
        if (baseClient.dns !== this && baseClient.dns !== Dns.SYSTEM) {
            upstreamFallbackDns = baseClient.dns
        }
        return baseClient.newBuilder()
            .dns(this)
            .dispatcher(sharedDispatcher)
            .connectionPool(sharedConnectionPool)
            .eventListenerFactory(ipHealthEventListenerFactory)
            .pingInterval(20, TimeUnit.SECONDS)
            .retryOnConnectionFailure(true)
            .connectTimeout(connectTimeoutSec, TimeUnit.SECONDS)
            .readTimeout(readTimeoutSec, TimeUnit.SECONDS)
            .writeTimeout(6, TimeUnit.SECONDS)
            .build()
    }
}
