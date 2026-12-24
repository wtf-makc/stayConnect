package com.stayconnect.app.p2p

import android.content.Context
import android.util.Log
import com.stayconnect.app.AppLog
import com.stayconnect.app.Graph
import kotlinx.coroutines.runBlocking
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.Executors

/**
 * Узел хранения телефона: маленький HTTP-сервер на 127.0.0.1:7700.
 * tcp_node пробрасывает на него оверлейный порт 7700, так что его видят все узлы Yggdrasil.
 */
object StorageServer {
    private const val TAG = "StorageServer"
    private const val MAX_BODY = 4 * 1024 * 1024 // снимки для распознавания
    private const val MAX_SHARES = 20_000

    @Volatile private var server: ServerSocket? = null
    private val pool = Executors.newFixedThreadPool(6)

    private class Resp(val code: Int, val body: ByteArray = ByteArray(0))

    @Synchronized
    fun start(context: Context) {
        if (server?.isClosed == false) return
        val s = try {
            ServerSocket(YggNode.STORE_PORT, 50, InetAddress.getByName("127.0.0.1"))
        } catch (e: IOException) {
            Log.w(TAG, "cannot listen", e)
            throw IOException("Cannot start local P2P listener on 127.0.0.1:${YggNode.STORE_PORT}", e)
        }
        server = s
        AppLog.i(TAG, "P2P HTTP listener ready at 127.0.0.1:${YggNode.STORE_PORT}; tcp_node forwards the Ygg port")
        Thread({
            while (!s.isClosed) {
                val c = runCatching { s.accept() }.getOrNull() ?: break
                pool.execute { serve(c) }
            }
        }, "storage-accept").apply { isDaemon = true }.start()
    }

    @Synchronized
    fun stop() {
        if (server?.isClosed == false) {
            AppLog.i(TAG, "stopping P2P HTTP listener")
        }
        runCatching { server?.close() }
        server = null
    }

    private fun serve(socket: Socket) = socket.use { s ->
        val started = System.currentTimeMillis()
        var requestLabel = "invalid request"
        s.soTimeout = 15_000
        val input = BufferedInputStream(s.getInputStream())
        val resp = try {
            val requestLine = readLine(input) ?: return
            val parts = requestLine.split(' ')
            if (parts.size < 2) return
            requestLabel = "${parts[0]} ${parts[1].substringBefore('?')}"
            var length = 0
            while (true) {
                val h = readLine(input) ?: return
                if (h.isEmpty()) break
                if (h.startsWith("content-length:", ignoreCase = true)) length = h.substringAfter(':').trim().toIntOrNull() ?: 0
            }
            if (length > MAX_BODY) Resp(413)
            else {
                val body = ByteArray(length)
                var read = 0
                while (read < length) {
                    val n = input.read(body, read, length - read)
                    if (n < 0) return
                    read += n
                }
                runBlocking { route(parts[0], parts[1], body) }
            }
        } catch (e: Exception) {
            Log.w(TAG, "request failed", e)
            AppLog.w(TAG, "$requestLabel failed: ${e.javaClass.simpleName}: ${e.message?.take(160)}")
            Resp(400, (e.message ?: "error").toByteArray())
        }
        AppLog.d(TAG, "$requestLabel -> HTTP ${resp.code}, ${resp.body.size} bytes, ${System.currentTimeMillis() - started}ms")
        val out = s.getOutputStream()
        out.write(
            ("HTTP/1.1 ${resp.code} X\r\nContent-Type: application/octet-stream\r\n" +
                "Content-Length: ${resp.body.size}\r\nConnection: close\r\n\r\n").toByteArray()
        )
        out.write(resp.body)
        out.flush()
    }

    private fun readLine(input: InputStream): String? {
        val buf = ByteArrayOutputStream()
        while (true) {
            val b = input.read()
            if (b < 0) return if (buf.size() == 0) null else buf.toString()
            if (b == '\n'.code) return buf.toString().trimEnd('\r')
            buf.write(b)
            if (buf.size() > 8192) throw BinException("header too long")
        }
    }

    private suspend fun route(method: String, target: String, body: ByteArray): Resp {
        val path = target.substringBefore('?')
        val query = target.substringAfter('?', "")
        val dao = Graph.p2pDao
        val me = Graph.identity
        return when {
            method == "GET" && path == "/p2p/v1/node" -> {
                val addr = YggNode.address ?: return Resp(503)
                Resp(200, NodeRecord.build(me, yggBytes(addr), YggNode.STORE_PORT, YggNode.persistent, YggNode.notary).raw)
            }
            method == "GET" && path == "/p2p/v1/peers" -> {
                val now = System.currentTimeMillis()
                val list = dao.peers().filter { now - it.ts < 7L * 24 * 3600_000 }.take(300).map { it.raw }.toMutableList()
                YggNode.address?.let { list.add(0, NodeRecord.build(me, yggBytes(it), YggNode.STORE_PORT, YggNode.persistent, YggNode.notary).raw) }
                val w = BinWriter().uv(list.size.toLong())
                list.forEach { w.bytes(it) }
                Resp(200, w.toByteArray())
            }
            method == "POST" && path == "/p2p/v1/announce" -> {
                Graph.crawler.rememberPeer(NodeRecord.parse(body))
                Resp(204)
            }
            method == "GET" && path == "/p2p/v1/index" -> {
                val since = query.split('&').firstOrNull { it.startsWith("since=") }?.substringAfter('=')?.toLongOrNull() ?: 0
                // Все объекты, которые хранит телефон: каталог, база знаний (зашифрована), личные записи и доступы.
                val offset = query.split('&').firstOrNull { it.startsWith("offset=") }?.substringAfter('=')?.toIntOrNull()?.coerceIn(0, 2_000_000) ?: 0
                val items = dao.objectsSince(since, 20_000, offset)
                val w = BinWriter().uv(items.size.toLong())
                items.forEach { w.fixed(it.id.hexToBytes()).fixed(it.cid.hexToBytes()).u64(it.version) }
                Resp(200, w.toByteArray())
            }
            method == "GET" && path.startsWith("/p2p/v1/block/") -> {
                val cid = path.substringAfterLast('/')
                if (!cid.matches(Regex("[0-9a-f]{64}"))) return Resp(400)
                Graph.blocks.read(cid)?.let { Resp(200, it) } ?: Resp(404)
            }
            method == "POST" && path == "/p2p/v1/ocr" -> {
                val (code, out) = com.stayconnect.app.photo.OcrService.handle(body)
                Resp(code, out)
            }

            method == "PUT" && path == "/p2p/v1/block" -> {
                runCatching { Graph.blocks.putAny(body) }.fold({ Resp(204) }, { Resp(400, (it.message ?: "bad block").toByteArray()) })
            }

            // Журнал нотариуса целиком есть у каждого узла: читать его можно и с телефона.
            method == "GET" && path == "/n/v1/ledger" -> {
                val notary = Graph.notaryEngine?.notaryHex ?: Graph.settings.notaryKey
                    ?: return Resp(503, "notary unavailable".toByteArray())
                val from = query.split('&').firstOrNull { it.startsWith("from=") }?.substringAfter('=')?.toLongOrNull() ?: 1
                val rows = dao.ledger(notary).filter { it.seq >= from }.take(500)
                val w = BinWriter().uv(rows.size.toLong())
                rows.forEach { w.bytes(it.raw) }
                Resp(200, w.toByteArray())
            }

            // --- Выборы нотариуса: пульс, голоса, итог. ---
            method == "POST" && path == "/p2p/v1/hb" -> if (Election.onHeartbeat(body)) Resp(204) else Resp(400)
            method == "POST" && path == "/p2p/v1/vote" -> if (Election.onVote(body)) Resp(204) else Resp(404)
            method == "POST" && path == "/p2p/v1/elect" -> if (Election.onElect(body)) Resp(204) else Resp(409)
            method == "GET" && path == "/p2p/v1/elect" -> Election.lastElect()?.let { Resp(200, it) } ?: Resp(404)

            // --- Телефон-нотариус: ведёт журнал сам (упрощённый сервер в приложении). ---
            method == "GET" && path == "/n/v1/info" ->
                Graph.notaryEngine?.let { Resp(200, it.info()) } ?: Resp(503, "notary unavailable".toByteArray())
            method == "POST" && path == "/n/v1/challenge" ->
                Graph.notaryEngine?.let { Resp(200, it.challenge()) } ?: Resp(503, "notary unavailable".toByteArray())
            method == "POST" && path == "/n/v1/tx" -> {
                val eng = Graph.notaryEngine ?: return Resp(503, "notary unavailable".toByteArray())
                try {
                    Resp(200, Graph.submitLocalNotary(body))
                } catch (e: NotaryReject) {
                    Resp(e.code, e.message.orEmpty().toByteArray())
                } catch (e: Exception) {
                    Log.w(TAG, "tx failed", e); Resp(400, (e.message ?: "bad transaction").toByteArray())
                }
            }
            method == "PUT" && path == "/p2p/v1/share" -> {
                val share = ShareBlob.parse(body)
                me.unwrapShare(share.wrapped, ShareBlob.info(share.recordId, share.index)) // доля должна быть для нас
                if (dao.shareCount() >= MAX_SHARES) return Resp(507)
                dao.putShare(ShareEntity(share.recordId.toHex(), share.owner.toHex(), share.index, body))
                Resp(204)
            }
            method == "POST" && path == "/p2p/v1/release" -> release(body)
            else -> Resp(404)
        }
    }

    /** Выдать долю ключа по квитанции нотариуса. */
    private suspend fun release(body: ByteArray): Resp {
        val r = BinReader(body)
        val receipt = r.bytes(8192)
        val index = r.u8()
        val ts = r.u64()
        val sig = r.fixed(64)
        r.done()
        // Квитанция любого нотариуса, которого знает этот телефон (у сетей баллов разные ключи).
        val notaries = (Graph.servers.knownNotaryKeys() + listOfNotNull(Graph.settings.notaryKey)).distinct()
        if (notaries.isEmpty()) return Resp(503, "notary unknown".toByteArray())
        val entry = notaries.firstNotNullOfOrNull { k -> runCatching { LedgerEntry.parse(receipt, k.hexToBytes()) }.getOrNull() }
            ?: return Resp(403, "receipt is not signed by a known notary".toByteArray())
        val now = System.currentTimeMillis()
        if (kotlin.math.abs(now - ts) > 10 * 60_000) return Resp(403, "stale request".toByteArray())
        if (!ed25519Verify(entry.actor, releaseMessage(receipt, index, ts), sig)) return Resp(403, "bad signature".toByteArray())
        if (entry.type != TxType.TICKET && entry.type != TxType.PURCHASE && entry.type != TxType.NEARBY) return Resp(403)
        if ((entry.type == TxType.TICKET || entry.type == TxType.NEARBY) && now - entry.ts > 90 * 60_000) return Resp(403, "ticket expired".toByteArray())
        val access = TxBody.parseAccess(entry.body)
        val stored = Graph.p2pDao.share(access.recordId.toHex(), access.publisher.toHex(), index) ?: return Resp(404)
        val share = ShareBlob.parse(stored.raw)
        val info = ShareBlob.info(share.recordId, share.index)
        val plain = Graph.identity.unwrapShare(share.wrapped, info)
        return Resp(200, com.stayconnect.app.crypto.Envelope.wrapShare(plain, access.buyerBox, info))
    }
}
