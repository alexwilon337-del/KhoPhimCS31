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
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Proxy
import java.net.URLEncoder
import java.net.UnknownHostException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorCompletionService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * DNS ưu tiên IPv4 (tránh nghẽn/treo trên tuyến IPv6 lỗi), đua DoH 1.1.1.1 & 8.8.8.8 song song
 * và tự động đẩy IP kết nối/đọc lỗi xuống cuối hàng đợi để tránh treo trên node CDN chập chờn.
 */
object DohDns : Dns {
    private const val CACHE_TTL_MS = 20 * 60 * 1000L
    private const val CACHE_MAX_ENTRIES = 512
    private const val IP_DEMOTE_MS = 3 * 60 * 1000L
    private const val SYSTEM_DNS_FAST_WAIT_MS = 150L
    private const val DOH_RACE_DEADLINE_MS = 1800L
    private val ipv4LiteralRegex = Regex("""^\d{1,3}(?:\.\d{1,3}){3}$""")
    private val cache = ConcurrentHashMap<String, Pair<Long, List<InetAddress>>>()
    private val demotedIps = ConcurrentHashMap<String, Long>()
    private val enrichingHosts: MutableSet<String> = java.util.Collections.newSetFromMap(ConcurrentHashMap<String, Boolean>())
    private val dnsPool = Executors.newCachedThreadPool { r ->
        Thread(r, "doh-sys-dns").apply { isDaemon = true }
    }

    @Volatile
    private var upstreamFallbackDns: Dns? = null

    private val sharedConnectionPool = ConnectionPool(10, 2, TimeUnit.MINUTES)
    private val sharedDispatcher = Dispatcher().apply {
        maxRequests = 48
        maxRequestsPerHost = 12
    }

    private val dohQueryClient: OkHttpClient by lazy {
        OkHttpClient.Builder()
            .dns(Dns.SYSTEM)
            .connectionPool(ConnectionPool(4, 2, TimeUnit.MINUTES))
            .connectTimeout(1500, TimeUnit.MILLISECONDS)
            .readTimeout(1700, TimeUnit.MILLISECONDS)
            .callTimeout(1800, TimeUnit.MILLISECONDS)
            .build()
    }

    private fun ipKey(hostname: String, addr: InetAddress): String =
        "${hostname.lowercase()}|${addr.hostAddress}"

    private fun putCache(hostKey: String, now: Long, addrs: List<InetAddress>) {
        if (addrs.isEmpty()) return
        if (cache.size >= CACHE_MAX_ENTRIES && !cache.containsKey(hostKey)) {
            for ((k, entry) in cache.entries.toList()) {
                if (now - entry.first >= CACHE_TTL_MS) cache.remove(k)
            }
            if (cache.size >= CACHE_MAX_ENTRIES) {
                cache.entries.sortedBy { it.value.first }.take(64).forEach { cache.remove(it.key) }
            }
        }
        cache[hostKey] = now to addrs
    }

    private fun isIpLiteral(hostname: String): Boolean {
        if (ipv4LiteralRegex.matches(hostname)) return true
        return hostname.contains(':')
    }

    /** Đánh dấu tạm thời một IP bị lỗi kết nối/timeout để các request sau ưu tiên IP khác trước. */
    fun reportFailure(hostname: String, addr: InetAddress?) {
        if (addr == null || hostname.isBlank()) return
        val now = System.currentTimeMillis()
        demotedIps[ipKey(hostname, addr)] = now + IP_DEMOTE_MS
        if (demotedIps.size > 512) {
            for ((k, exp) in demotedIps.entries.toList()) {
                if (exp <= now) demotedIps.remove(k)
            }
        }
    }

    fun reportSuccess(hostname: String, addr: InetAddress?) {
        if (addr == null || hostname.isBlank()) return
        demotedIps.remove(ipKey(hostname, addr))
    }

    private fun isDemoted(hostname: String, addr: InetAddress, now: Long): Boolean {
        val exp = demotedIps[ipKey(hostname, addr)] ?: return false
        if (exp <= now) {
            demotedIps.remove(ipKey(hostname, addr), exp)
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

        val hostKey = hostname.lowercase()
        val now = System.currentTimeMillis()
        val cachedEntry = cache[hostKey]
        val validCache = cachedEntry != null && now - cachedEntry.first < CACHE_TTL_MS && cachedEntry.second.isNotEmpty()
        val allCachedDemoted = validCache && cachedEntry!!.second.all { isDemoted(hostKey, it, now) }
        if (validCache && !allCachedDemoted) {
            return prioritizeHealthy(hostKey, cachedEntry!!.second, now)
        }

        val sysFut = submitSystemLookup(hostname)
        val fastSys = if (allCachedDemoted) {
            emptyList()
        } else {
            awaitLookup(sysFut, SYSTEM_DNS_FAST_WAIT_MS)
                .filter { !it.isLoopbackAddress && !it.isAnyLocalAddress }
        }

        val fastIpv4 = fastSys.filterIsInstance<Inet4Address>()
        if (fastIpv4.isNotEmpty()) {
            putCache(hostKey, now, fastIpv4)
            // Nếu DNS hệ thống chỉ trả về 1 IP, làm giàu thêm danh sách IP từ DoH ở nền để sẵn sàng dự phòng khi IP đầu chậm
            if (fastIpv4.size == 1 && !allCachedDemoted && enrichingHosts.add(hostKey)) {
                runCatching {
                    dnsPool.execute {
                        try {
                            val extra = resolveViaDoh(hostname)
                            if (extra.isNotEmpty()) {
                                val merged = mergeIpv4First(fastIpv4, extra)
                                putCache(hostKey, System.currentTimeMillis(), merged)
                            }
                        } finally {
                            enrichingHosts.remove(hostKey)
                        }
                    }
                }.onFailure {
                    enrichingHosts.remove(hostKey)
                }
            }
            return prioritizeHealthy(hostKey, fastIpv4, now)
        }

        // System DNS chậm hoặc toàn bộ IP cache bị demote: đua song song system DNS (nếu chưa xong) với DoH 1.1.1.1 & 8.8.8.8
        val raced = raceSystemAndDoh(hostname, sysFut)
        if (raced.isNotEmpty()) {
            val baseList = cachedEntry?.second.orEmpty()
            val merged = mergeIpv4First(raced, baseList)
            putCache(hostKey, now, merged)
            return prioritizeHealthy(hostKey, merged, now)
        }

        val lateSys = fastSys.ifEmpty {
            awaitLookup(sysFut, 50L).filter { !it.isLoopbackAddress && !it.isAnyLocalAddress }
        }
        if (lateSys.isNotEmpty()) {
            val preferred = lateSys.filterIsInstance<Inet4Address>().ifEmpty { lateSys }
            putCache(hostKey, now, preferred)
            return prioritizeHealthy(hostKey, preferred, now)
        }

        val appFallback = runCatching { upstreamFallbackDns?.lookup(hostname) }.getOrNull()
            ?.filter { !it.isLoopbackAddress && !it.isAnyLocalAddress }
            .orEmpty()
        if (appFallback.isNotEmpty()) {
            val preferred = appFallback.filterIsInstance<Inet4Address>().ifEmpty { appFallback }
            putCache(hostKey, now, preferred)
            return prioritizeHealthy(hostKey, preferred, now)
        }

        // Fallback về IP đã cache trước đó nếu DNS mạng/DoH chập chờn tạm thời giữa lúc phát
        if (cachedEntry != null && cachedEntry.second.isNotEmpty()) {
            return prioritizeHealthy(hostKey, cachedEntry.second, now)
        }

        throw UnknownHostException("Unable to resolve host \"$hostname\" via system DNS or DoH")
    }

    private fun submitSystemLookup(hostname: String): java.util.concurrent.Future<List<InetAddress>>? {
        return try {
            dnsPool.submit<List<InetAddress>> {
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
        } catch (_: Exception) {
            emptyList()
        }
    }

    private fun fetchDohEndpoint(url: String): List<InetAddress> {
        return try {
            val req = Request.Builder()
                .url(url)
                .header("Accept", "application/dns-json")
                .build()
            dohQueryClient.newCall(req).execute().use { resp ->
                if (!resp.isSuccessful) return emptyList()
                val body = resp.body?.string() ?: return emptyList()
                val answers = JSONObject(body).optJSONArray("Answer") ?: return emptyList()
                val addrs = ArrayList<InetAddress>(answers.length())
                for (i in 0 until answers.length()) {
                    val ans = answers.optJSONObject(i) ?: continue
                    if (ans.optInt("type") == 1) {
                        val ip = ans.optString("data").trim()
                        if (ip.isNotEmpty() && ipv4LiteralRegex.matches(ip)) {
                            runCatching { InetAddress.getByName(ip) }.getOrNull()
                                ?.takeIf { it is Inet4Address && !it.isLoopbackAddress && !it.isAnyLocalAddress }
                                ?.let { addrs.add(it) }
                        }
                    }
                }
                addrs
            }
        } catch (_: Exception) {
            emptyList()
        }
    }

    private fun raceSystemAndDoh(
        hostname: String,
        sysFut: java.util.concurrent.Future<List<InetAddress>>?
    ): List<InetAddress> {
        val encoded = URLEncoder.encode(hostname, "UTF-8")
        val endpoints = listOf(
            "https://1.1.1.1/dns-query?name=$encoded&type=A",
            "https://8.8.8.8/resolve?name=$encoded&type=A"
        )
        val futs = ArrayList<java.util.concurrent.Future<List<InetAddress>>>(endpoints.size + 1)
        return try {
            val ecs = ExecutorCompletionService<List<InetAddress>>(dnsPool)
            if (sysFut != null && !sysFut.isDone) {
                futs.add(ecs.submit(java.util.concurrent.Callable {
                    awaitLookup(sysFut, DOH_RACE_DEADLINE_MS)
                        .filter { !it.isLoopbackAddress && !it.isAnyLocalAddress }
                }))
            }
            for (url in endpoints) {
                futs.add(ecs.submit(java.util.concurrent.Callable { fetchDohEndpoint(url) }))
            }
            val deadline = System.currentTimeMillis() + DOH_RACE_DEADLINE_MS
            var fallbackV6: List<InetAddress> = emptyList()
            for (i in futs.indices) {
                val remain = deadline - System.currentTimeMillis()
                if (remain <= 0L) break
                val fut = ecs.poll(remain, TimeUnit.MILLISECONDS) ?: break
                val addrs = runCatching { fut.get() }.getOrNull().orEmpty()
                val v4 = addrs.filterIsInstance<Inet4Address>()
                if (v4.isNotEmpty()) return v4
                if (fallbackV6.isEmpty() && addrs.isNotEmpty()) fallbackV6 = addrs
            }
            fallbackV6
        } catch (_: Exception) {
            emptyList()
        } finally {
            for (f in futs) {
                if (!f.isDone) f.cancel(true)
            }
        }
    }

    private fun resolveViaDoh(hostname: String): List<InetAddress> {
        val encoded = URLEncoder.encode(hostname, "UTF-8")
        val endpoints = listOf(
            "https://1.1.1.1/dns-query?name=$encoded&type=A",
            "https://8.8.8.8/resolve?name=$encoded&type=A"
        )
        val futs = ArrayList<java.util.concurrent.Future<List<InetAddress>>>(endpoints.size)
        return try {
            val ecs = ExecutorCompletionService<List<InetAddress>>(dnsPool)
            for (url in endpoints) {
                futs.add(ecs.submit(java.util.concurrent.Callable { fetchDohEndpoint(url) }))
            }
            val deadline = System.currentTimeMillis() + DOH_RACE_DEADLINE_MS
            for (i in endpoints.indices) {
                val remain = deadline - System.currentTimeMillis()
                if (remain <= 0L) break
                val fut = ecs.poll(remain, TimeUnit.MILLISECONDS) ?: break
                val addrs = runCatching { fut.get() }.getOrNull().orEmpty()
                if (addrs.isNotEmpty()) {
                    return addrs
                }
            }
            emptyList()
        } catch (_: Exception) {
            emptyList()
        } finally {
            for (f in futs) {
                if (!f.isDone) f.cancel(true)
            }
        }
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
                    activeHost = ""
                    activeAddr = null
                    redirected = true
                } else if (response.code in 200..299 && activeHost.isNotEmpty() && activeAddr != null) {
                    reportSuccess(activeHost, activeAddr)
                }
            }

            override fun callFailed(call: Call, ioe: IOException) {
                if (!call.isCanceled() && ioe.message != "Canceled" && ioe !is UnknownHostException) {
                    val host = activeHost
                    val addr = activeAddr
                    if (host.isNotEmpty() && addr != null) {
                        reportFailure(host, addr)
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
