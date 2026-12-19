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
    private const val IP_DEMOTE_MS = 3 * 60 * 1000L
    private const val SYSTEM_DNS_FAST_WAIT_MS = 900L
    private const val SYSTEM_DNS_RETRY_WAIT_MS = 1400L
    private val cache = ConcurrentHashMap<String, Pair<Long, List<InetAddress>>>()
    private val demotedIps = ConcurrentHashMap<String, Long>()
    private val dnsPool = Executors.newCachedThreadPool { r ->
        Thread(r, "doh-sys-dns").apply { isDaemon = true }
    }

    @Volatile
    private var upstreamFallbackDns: Dns? = null

    private val sharedConnectionPool = ConnectionPool(16, 3, TimeUnit.MINUTES)

    private val dohQueryClient: OkHttpClient by lazy {
        OkHttpClient.Builder()
            .dns(Dns.SYSTEM)
            .connectionPool(ConnectionPool(4, 2, TimeUnit.MINUTES))
            .connectTimeout(2200, TimeUnit.MILLISECONDS)
            .readTimeout(2500, TimeUnit.MILLISECONDS)
            .build()
    }

    private fun ipKey(hostname: String, addr: InetAddress): String =
        "${hostname.lowercase()}|${addr.hostAddress}"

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
        val v4 = out.filterIsInstance<Inet4Address>()
        return if (v4.isNotEmpty()) v4 else out
    }

    override fun lookup(hostname: String): List<InetAddress> {
        if (hostname == "1.1.1.1" || hostname == "8.8.8.8" ||
            hostname == "127.0.0.1" || hostname == "localhost"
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
            // Nếu DNS hệ thống chỉ trả về 1 IP, làm giàu thêm danh sách IP từ DoH ở nền để sẵn sàng dự phòng khi IP đầu chậm
            if (fastIpv4.size == 1 && !allCachedDemoted) {
                dnsPool.execute {
                    val extra = resolveViaDoh(hostname)
                    if (extra.isNotEmpty()) {
                        val merged = mergeIpv4First(fastIpv4, extra)
                        cache[hostKey] = System.currentTimeMillis() to merged
                    }
                }
            }
            cache[hostKey] = now to fastIpv4
            return prioritizeHealthy(hostKey, fastIpv4, now)
        }

        val dohAddrs = resolveViaDoh(hostname)
        if (dohAddrs.isNotEmpty()) {
            val baseList = cachedEntry?.second.orEmpty()
            val merged = mergeIpv4First(dohAddrs, baseList)
            cache[hostKey] = now to merged
            return prioritizeHealthy(hostKey, merged, now)
        }

        // Nếu DoH lỗi/bị chặn, đợi nốt system DNS rồi mới fallback sang DNS mặc định của app
        val lateSys = if (sysFut != null && !sysFut.isDone) {
            awaitLookup(sysFut, SYSTEM_DNS_RETRY_WAIT_MS)
                .filter { !it.isLoopbackAddress && !it.isAnyLocalAddress }
        } else {
            fastSys
        }
        val lateIpv4 = lateSys.filterIsInstance<Inet4Address>()
        if (lateIpv4.isNotEmpty()) {
            cache[hostKey] = now to lateIpv4
            return prioritizeHealthy(hostKey, lateIpv4, now)
        }
        if (lateSys.isNotEmpty()) {
            cache[hostKey] = now to lateSys
            return prioritizeHealthy(hostKey, lateSys, now)
        }

        val appFallback = runCatching { upstreamFallbackDns?.lookup(hostname) }.getOrNull()
            ?.filter { !it.isLoopbackAddress && !it.isAnyLocalAddress }
            .orEmpty()
        if (appFallback.isNotEmpty()) {
            val preferred = appFallback.filterIsInstance<Inet4Address>().ifEmpty { appFallback }
            cache[hostKey] = now to preferred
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
                        if (ip.isNotEmpty()) {
                            runCatching { InetAddress.getByName(ip) }.getOrNull()?.let { addrs.add(it) }
                        }
                    }
                }
                addrs
            }
        } catch (_: Exception) {
            emptyList()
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
            val deadline = System.currentTimeMillis() + 2800L
            for (i in endpoints.indices) {
                val remain = (deadline - System.currentTimeMillis()).coerceAtLeast(100L)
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

            override fun connectStart(call: Call, inetSocketAddress: InetSocketAddress, proxy: Proxy) {
                activeHost = call.request().url.host
                activeAddr = inetSocketAddress.address
            }

            override fun connectEnd(
                call: Call,
                inetSocketAddress: InetSocketAddress,
                proxy: Proxy,
                protocol: Protocol?
            ) {
                reportSuccess(call.request().url.host, inetSocketAddress.address)
            }

            override fun connectFailed(
                call: Call,
                inetSocketAddress: InetSocketAddress,
                proxy: Proxy,
                protocol: Protocol?,
                ioe: IOException
            ) {
                if (!call.isCanceled()) {
                    reportFailure(call.request().url.host, inetSocketAddress.address)
                }
            }

            override fun connectionAcquired(call: Call, connection: Connection) {
                activeHost = connection.route().address.url.host
                activeAddr = connection.route().socketAddress.address
            }

            override fun responseHeadersEnd(call: Call, response: Response) {
                // Xóa tham chiếu host/IP cũ khi server trả 3xx redirect để không đánh dấu lỗi nhầm nếu hop sau lỗi DNS
                if (response.code in 300..399) {
                    activeHost = ""
                    activeAddr = null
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
        if (baseClient.dns !== this) {
            upstreamFallbackDns = baseClient.dns
        }
        val dispatcher = Dispatcher().apply {
            maxRequests = 64
            this.maxRequestsPerHost = maxRequestsPerHost
        }
        return baseClient.newBuilder()
            .dns(this)
            .dispatcher(dispatcher)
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
