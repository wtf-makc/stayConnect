package com.stayconnect.app.p2p

import com.stayconnect.app.AppLog
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import okhttp3.Interceptor
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import java.io.IOException
import java.net.Proxy
import java.util.concurrent.TimeUnit

internal fun endpointLabel(url: String): String = runCatching {
    val parsed = url.toHttpUrlOrNull() ?: return@runCatching "invalid endpoint"
    val host = parsed.host
    val hostLabel = if (':' in host) "[$host]" else host
    "$hostLabel:${parsed.port}"
}.getOrDefault("invalid endpoint")

class P2pException(val code: Int, message: String) : IOException(message)

data class IndexItem(val id: ByteArray, val cid: ByteArray, val version: Long)

/** HTTP поверх Yggdrasil: Ygg-адрес и порт соединения передаются узлу при каждом запросе. */
class P2pClient {
    private val bulkTransferGate = Semaphore(MAX_CONCURRENT_BULK_TRANSFERS)
    private val local = OkHttpClient.Builder()
        .proxy(Proxy.NO_PROXY)
        .addNetworkInterceptor(localLoopbackGuard)
        .connectTimeout(15, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()
    private val viaYgg = OkHttpClient.Builder()
        .proxy(Proxy.NO_PROXY)
        .addNetworkInterceptor(yggOnlyGuard)
        .socketFactory(YggSocketFactory())
        .connectTimeout(12, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()

    private val octet = "application/octet-stream".toMediaType()

    fun clientFor(url: String): OkHttpClient = when {
        isYggUrl(url) -> viaYgg
        isLocalLoopbackUrl(url) -> local
        else -> throw IOException("P2P endpoints must use a Yggdrasil IPv6 address")
    }

    /** Долгий запрос (распознавание фото на другом узле): до 2 минут на ответ. */
    private val slowYgg by lazy { viaYgg.newBuilder().readTimeout(120, TimeUnit.SECONDS).writeTimeout(60, TimeUnit.SECONDS).build() }

    suspend fun callSlow(method: String, url: String, body: ByteArray): ByteArray {
        if (!isYggUrl(url)) throw IOException("Long-running P2P requests require a Yggdrasil IPv6 address")
        return withBulkTransfer("slow request to ${endpointLabel(url)}") {
            withContext(Dispatchers.IO) {
                YggNode.use(com.stayconnect.app.Graph.app) {
                    execute(slowYgg, method, url, body)
                }
            }
        }
    }

    suspend fun call(method: String, url: String, body: ByteArray? = null): ByteArray {
        val client = clientFor(url)
        val exec: suspend () -> ByteArray = {
            withContext(Dispatchers.IO) {
                execute(client, method, url, body)
            }
        }
        // Локальный loopback нужен только для собственного сервера; удалённые узлы идут через tcp_node.
        return if (isYggUrl(url)) YggNode.use(com.stayconnect.app.Graph.app) { exec() } else exec()
    }

    private fun execute(client: OkHttpClient, method: String, url: String, body: ByteArray?): ByteArray {
        val requestUrl = url.toHttpUrlOrNull() ?: throw IOException("Invalid P2P URL")
        val endpoint = endpointLabel(url)
        val path = requestUrl.encodedPath
        val started = System.currentTimeMillis()
        return try {
            // OkHttp requires a body for POST/PUT, even when it is empty.
            val payload = body ?: if (method == "POST" || method == "PUT") ByteArray(0) else null
            val req = Request.Builder().url(url).method(method, payload?.toRequestBody(octet)).build()
            client.newCall(req).execute().use { response ->
                val bytes = response.body?.bytes() ?: ByteArray(0)
                val elapsed = System.currentTimeMillis() - started
                if (!response.isSuccessful) {
                    AppLog.w("p2p-http", "$method $endpoint$path -> HTTP ${response.code}, ${bytes.size} bytes, ${elapsed}ms")
                    throw P2pException(
                        response.code,
                        String(bytes).trim().ifBlank { "HTTP ${response.code}" }.take(200),
                    )
                }
                AppLog.d("p2p-http", "$method $endpoint$path -> HTTP ${response.code}, ${bytes.size} bytes, ${elapsed}ms")
                bytes
            }
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: P2pException) {
            throw e
        } catch (e: Exception) {
            AppLog.w(
                "p2p-http",
                "$method $endpoint$path failed after ${System.currentTimeMillis() - started}ms: ${e.javaClass.simpleName}: ${e.message?.take(160)}",
            )
            throw e
        }
    }

    fun nodeUrl(ygg: String, port: Int) = "http://[$ygg]:$port"

    suspend fun node(base: String): NodeRecord = NodeRecord.parse(call("GET", "$base/p2p/v1/node"))

    suspend fun peers(base: String): List<ByteArray> {
        val r = BinReader(call("GET", "$base/p2p/v1/peers"))
        val n = r.uv().coerceAtMost(1000)
        return (0 until n.toInt()).map { r.bytes(512) }
    }

    suspend fun announce(base: String, rec: NodeRecord) {
        call("POST", "$base/p2p/v1/announce", rec.raw)
    }

    suspend fun index(base: String, since: Long, offset: Int = 0): List<IndexItem> {
        val r = BinReader(call("GET", "$base/p2p/v1/index?since=$since&offset=$offset"))
        val n = r.uv()
        if (n > 20_000) throw BinException("index page too large")
        return (0 until n.toInt()).map { IndexItem(r.fixed(16), r.fixed(32), r.u64()) }
    }

    suspend fun block(base: String, cid: String): ByteArray =
        withBulkTransfer("block download from ${endpointLabel(base)}") {
            call("GET", "$base/p2p/v1/block/$cid")
        }

    suspend fun putBlock(base: String, raw: ByteArray) {
        withBulkTransfer("block upload to ${endpointLabel(base)}") {
            call("PUT", "$base/p2p/v1/block", raw)
        }
    }

    private suspend fun <T> withBulkTransfer(label: String, block: suspend () -> T): T {
        val queuedAt = System.nanoTime()
        return bulkTransferGate.withPermit {
            val waitMs = (System.nanoTime() - queuedAt) / 1_000_000
            if (waitMs >= TRANSFER_QUEUE_LOG_THRESHOLD_MS) {
                val rtt = YggNode.status.value.bestPeerRttMs?.let { "${it}ms" } ?: "unknown"
                AppLog.d("p2p-transfer", "$label waited ${waitMs}ms for a transfer slot; current peer RTT=$rtt")
            }
            block()
        }
    }

    suspend fun putShare(base: String, raw: ByteArray) { call("PUT", "$base/p2p/v1/share", raw) }
    suspend fun release(base: String, req: ByteArray): ByteArray = call("POST", "$base/p2p/v1/release", req)

    companion object {
        private const val MAX_CONCURRENT_BULK_TRANSFERS = 2
        private const val TRANSFER_QUEUE_LOG_THRESHOLD_MS = 100L

        /** Cleartext policy for non-P2P clients such as a user-configured local OCR service. */
        internal val cleartextGuard = Interceptor { chain ->
            val url = chain.request().url
            if (url.isHttps || allowsCleartextHost(url.host)) {
                chain.proceed(chain.request())
            } else {
                throw IOException("Cleartext HTTP is only allowed for private or loopback addresses")
            }
        }

        private val yggOnlyGuard = Interceptor { chain ->
            if (!isYggUrl(chain.request().url.toString())) {
                throw IOException("P2P connections must stay within Yggdrasil")
            }
            chain.proceed(chain.request())
        }

        private val localLoopbackGuard = Interceptor { chain ->
            if (!isLocalLoopbackUrl(chain.request().url.toString())) {
                throw IOException("Local P2P connections are restricted to loopback")
            }
            chain.proceed(chain.request())
        }

        internal fun allowsCleartextHost(host: String): Boolean {
            if (host.equals("localhost", ignoreCase = true)) return true
            if (':' !in host) {
                val octets = host.split('.')
                if (octets.size != 4 || octets.any { it.isEmpty() || it.any { c -> !c.isDigit() } }) return false
                val address = octets.map { it.toIntOrNull()?.takeIf { value -> value in 0..255 } ?: return false }
                val first = address[0]
                val second = address[1]
                return first == 10 ||
                    first == 172 && second in 16..31 ||
                    first == 192 && second == 168 ||
                    first == 169 && second == 254 ||
                    first == 127
            }

            val bytes = runCatching { java.net.InetAddress.getByName(host).address }.getOrNull()
                ?: return false
            if (bytes.size != 16) return false
            val first = bytes[0].toInt() and 0xff
            val second = bytes[1].toInt() and 0xff
            val uniqueLocal = first and 0xfe == 0xfc
            val linkLocal = first == 0xfe && second and 0xc0 == 0x80
            val loopback = bytes.take(15).all { it == 0.toByte() } && bytes[15] == 1.toByte()
            return uniqueLocal || linkLocal || loopback
        }

        /** Remote P2P endpoints must use HTTP over a Yggdrasil IPv6 TCP connection. */
        fun isYggUrl(url: String): Boolean {
            val parsed = url.toHttpUrlOrNull() ?: return false
            if (parsed.scheme != "http" || parsed.username.isNotEmpty() || parsed.password.isNotEmpty() ||
                parsed.fragment != null || parsed.port !in 1..65535
            ) return false
            val bytes = runCatching { yggBytes(parsed.host) }.getOrNull() ?: return false
            return bytes.size == 16 && (bytes[0].toInt() and 0xfe) == 0x02
        }

        private fun isLocalLoopbackUrl(url: String): Boolean {
            val parsed = url.toHttpUrlOrNull() ?: return false
            if (parsed.scheme != "http" || parsed.username.isNotEmpty() || parsed.password.isNotEmpty() ||
                parsed.fragment != null || parsed.port !in 1..65535
            ) return false
            return parsed.host.equals("localhost", ignoreCase = true) ||
                parsed.host == "127.0.0.1" ||
                parsed.host == "::1"
        }
    }
}
