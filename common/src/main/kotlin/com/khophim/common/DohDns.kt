package com.khophim.common

import okhttp3.ConnectionPool
import okhttp3.Dns
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONObject
import java.net.Inet4Address
import java.net.InetAddress
import java.net.URLEncoder
import java.net.UnknownHostException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * DNS ưu tiên IPv4 (tránh nghẽn/treo trên tuyến IPv6 lỗi) kết hợp fallback nhanh sang DoH
 * khi DNS hệ thống chậm (> 1.2s) và cache kết quả 10 phút cho cả API lẫn stream video.
 */
object DohDns : Dns {
    private const val CACHE_TTL_MS = 10 * 60 * 1000L
    private const val SYSTEM_DNS_TIMEOUT_MS = 1200L
    private val cache = ConcurrentHashMap<String, Pair<Long, List<InetAddress>>>()
    private val dnsPool = Executors.newCachedThreadPool { r ->
        Thread(r, "doh-sys-dns").apply { isDaemon = true }
    }

    private val dohQueryClient: OkHttpClient by lazy {
        OkHttpClient.Builder()
            .dns(Dns.SYSTEM)
            .connectionPool(ConnectionPool(4, 2, TimeUnit.MINUTES))
            .connectTimeout(2500, TimeUnit.MILLISECONDS)
            .readTimeout(2500, TimeUnit.MILLISECONDS)
            .build()
    }

    override fun lookup(hostname: String): List<InetAddress> {
        if (hostname == "1.1.1.1" || hostname == "8.8.8.8" ||
            hostname == "127.0.0.1" || hostname == "localhost"
        ) {
            return Dns.SYSTEM.lookup(hostname)
        }

        val now = System.currentTimeMillis()
        cache[hostname]?.let { (ts, addrs) ->
            if (now - ts < CACHE_TTL_MS && addrs.isNotEmpty()) return addrs
        }

        val rawSys = lookupSystemBounded(hostname)
        val sysAddrs = rawSys.filter { !it.isLoopbackAddress && !it.isAnyLocalAddress }

        // Ưu tiên tuyệt đối IPv4 vì một số nhà mạng/TV bị treo khi kết nối IPv6 tới CDN
        val ipv4Only = sysAddrs.filterIsInstance<Inet4Address>()
        if (ipv4Only.isNotEmpty()) {
            cache[hostname] = now to ipv4Only
            return ipv4Only
        }

        val dohAddrs = resolveViaDoh(hostname)
        if (dohAddrs.isNotEmpty()) {
            cache[hostname] = now to dohAddrs
            return dohAddrs
        }

        if (sysAddrs.isNotEmpty()) {
            cache[hostname] = now to sysAddrs
            return sysAddrs
        }

        throw UnknownHostException("Unable to resolve host \"$hostname\" via system DNS or DoH")
    }

    private fun lookupSystemBounded(hostname: String): List<InetAddress> {
        return try {
            val fut = dnsPool.submit<List<InetAddress>> {
                try {
                    Dns.SYSTEM.lookup(hostname)
                } catch (_: UnknownHostException) {
                    emptyList()
                }
            }
            fut.get(SYSTEM_DNS_TIMEOUT_MS, TimeUnit.MILLISECONDS)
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
        for (url in endpoints) {
            try {
                val req = Request.Builder()
                    .url(url)
                    .header("Accept", "application/dns-json")
                    .build()
                dohQueryClient.newCall(req).execute().use { resp ->
                    if (!resp.isSuccessful) continue
                    val body = resp.body?.string() ?: continue
                    val answers = JSONObject(body).optJSONArray("Answer") ?: continue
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
                    if (addrs.isNotEmpty()) return addrs
                }
            } catch (_: Exception) {
            }
        }
        return emptyList()
    }

    fun buildOptimizedClient(
        baseClient: OkHttpClient,
        connectTimeoutSec: Long = 6L,
        readTimeoutSec: Long = 12L
    ): OkHttpClient {
        return baseClient.newBuilder()
            .dns(this)
            .connectionPool(ConnectionPool(10, 2, TimeUnit.MINUTES))
            .retryOnConnectionFailure(true)
            .connectTimeout(connectTimeoutSec, TimeUnit.SECONDS)
            .readTimeout(readTimeoutSec, TimeUnit.SECONDS)
            .writeTimeout(6, TimeUnit.SECONDS)
            .build()
    }
}
