package com.stayconnect.app.p2p

import android.util.Log
import com.stayconnect.app.AppLog
import com.stayconnect.app.Settings
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import java.net.URI

/** Сеть баллов: серверы с одним ключом нотариуса (кластер). */
/**
 * Реестр серверов: встроенные, введённые вручную, из списков кластеров и найденные при обходе сети.
 * Запросы к нотариусу идут к серверам активной сети по очереди — от живого и быстрого к остальным.
 */
class ServerRegistry(private val dao: P2pDao, private val client: P2pClient, private val settings: Settings) {

    fun observe(): Flow<List<ServerEntity>> = dao.observeServers()

    suspend fun ensureSeeded() {
        BOOTSTRAP.forEach { dao.insertServer(ServerEntity(normalize(it), null, SOURCE_DEFAULT)) }
    }

    fun normalize(url: String): String = normalizeUrl(url)

    suspend fun add(url: String, source: String = SOURCE_MANUAL): ServerEntity {
        val u = normalize(url)
        dao.insertServer(ServerEntity(u, null, source))
        return probe(dao.server(u)!!)
    }

    suspend fun remove(url: String) = dao.deleteServer(url)

    suspend fun setEnabled(url: String, on: Boolean) {
        dao.server(url)?.let { dao.upsertServer(it.copy(enabled = on)) }
    }

    /** Идентификатор общего ledger пула; отдельные серверы в сеть не переключают. */
    val activeNotary: String? get() = settings.notaryKey

    /** Серверы выбранного нотариуса; разные ключи нотариуса означают разные журналы. */
    suspend fun activeServers(): List<String> {
        val urls = unifiedServerCandidates(dao.servers(), activeNotary)
            .sortedWith(compareBy<ServerEntity> { !it.online }.thenBy { it.failures }.thenBy { if (it.rttMs > 0) it.rttMs else Int.MAX_VALUE })
            .map { it.url }
        settings.serverUrl = urls.firstOrNull().orEmpty()
        return urls
    }

    /** Все рабочие серверы любых сетей — для обмена каталогом и узлами. */
    suspend fun p2pServers(): List<String> =
        dao.servers().filter {
            it.enabled && (it.online || it.lastTry == 0L) && P2pClient.isYggUrl(it.url)
        }.map { it.url }

    /** Все ключи нотариусов, которым доверяем как хранитель (для проверки квитанций). */
    suspend fun knownNotaryKeys(): List<String> =
        dao.servers().filter { it.enabled }.mapNotNull { it.notaryKey }.distinct()

    suspend fun report(url: String, ok: Boolean, rttMs: Int = 0) {
        val s = dao.server(url) ?: return
        val now = System.currentTimeMillis()
        dao.upsertServer(
            if (ok) s.copy(lastOk = now, lastTry = now, failures = 0, rttMs = if (rttMs > 0) rttMs else s.rttMs)
            else s.copy(lastTry = now, failures = s.failures + 1)
        )
    }

    /** Проверка сервера: ключ нотариуса, время отклика, список кластера. */
    suspend fun probe(s: ServerEntity): ServerEntity {
        val started = System.currentTimeMillis()
        val raw = try {
            client.call("GET", "${s.url}/n/v1/info")
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (e: Exception) {
            Log.w(TAG, "probe ${s.url} failed: ${e.javaClass.simpleName}: ${e.message}", e)
            AppLog.w(
                "servers",
                "HTTP probe ${endpointLabel(s.url)} failed: ${e.javaClass.simpleName}: ${e.message?.take(160)}",
            )
            report(s.url, false)
            return dao.server(s.url) ?: s
        }
        val rtt = (System.currentTimeMillis() - started).toInt().coerceAtLeast(1)
        AppLog.i("servers", "HTTP response from ${endpointLabel(s.url)} (${raw.size} bytes, ${rtt} ms)")
        val r = BinReader(raw)
        val key = r.fixed(32).toHex()
        AppLog.i("servers", "HTTP service reachable at ${endpointLabel(s.url)} (${rtt} ms, notary ${key.take(12)})")
        if (s.notaryKey != null && s.notaryKey != key) {
            AppLog.w(
                "servers",
                "notary key changed at ${endpointLabel(s.url)}: ${s.notaryKey.take(12)} -> ${key.take(12)}",
            )
        }
        repeat(6) { r.u32() }
        r.u8()
        val cluster = if (r.hasMore()) (0 until r.uv().toInt().coerceAtMost(32)).map { r.str(256) } else emptyList()
        val now = System.currentTimeMillis()
        val updated = s.copy(
            notaryKey = key, keyChanged = s.notaryKey != null && s.notaryKey != key,
            lastOk = now, lastTry = now, failures = 0, rttMs = rtt,
        )
        dao.upsertServer(updated)
        for (u in cluster) {
            val n = runCatching { normalize(u) }.getOrNull() ?: continue
            if (n.startsWith("http") && dao.server(n) == null) dao.insertServer(ServerEntity(n, key, SOURCE_CLUSTER))
        }
        return updated
    }

    /**
     * Поиск серверов: проверяет известные, добавляет нотариусов, найденных среди узлов сети,
     * и при необходимости выбирает активную сеть. Возвращает число серверов на связи.
     * [force] — проверить и те серверы, что недавно не ответили (ручной поиск).
     */
    suspend fun discover(force: Boolean = false): Int = coroutineScope {
        ensureSeeded()
        // Узлы с флагом «нотариус» из обхода сети.
        for (p in dao.peers()) {
            val node = runCatching { NodeRecord.parse(p.raw) }.getOrNull() ?: continue
            if (node.flags and FLAG_NOTARY != 0) {
                dao.insertServer(ServerEntity(client.nodeUrl(p.ygg, p.port), null, SOURCE_FOUND))
            }
        }
        val gate = Semaphore(4)
        val now = System.currentTimeMillis()
        // Два прохода: первый может добавить серверы из списков кластеров — второй проверяет только новые.
        // Раньше проверялись все серверы дважды: недоступный сервер стоит до 25 с ожидания, и обход вставал.
        var probed = emptySet<String>()
        repeat(2) {
            val targets = dao.servers().filter { s ->
                s.enabled && P2pClient.isYggUrl(s.url) && s.url !in probed &&
                    (force || s.lastTry == 0L || s.online || now - s.lastTry > DEAD_RETRY_MS)
            }
            if (targets.isEmpty()) return@repeat
            targets.map { s -> async { gate.withPermit { probe(s) } } }.awaitAll()
            probed = probed + targets.map { it.url }
        }
        chooseActiveIfNeeded()
        dao.servers().count { it.enabled && it.online }
    }

    /** Без активной сети (или если в ней никого нет на связи) — берём сеть с наибольшим числом живых серверов. */
    suspend fun chooseActiveIfNeeded(): String? {
        val current = activeNotary
        if (current != null) return current
        val first = dao.servers()
            .filter { it.enabled && it.notaryKey != null }
            .sortedWith(compareBy<ServerEntity> { !it.online }.thenBy { it.failures })
            .firstOrNull()?.notaryKey
        if (first != null) {
            settings.notaryKey = first
            settings.notaryInfoHex = null
        }
        return first
    }

    companion object {
        fun unifiedServerCandidates(servers: List<ServerEntity>, notaryKey: String? = null): List<ServerEntity> =
            servers.filter {
                it.enabled && P2pClient.isYggUrl(it.url) &&
                    (notaryKey == null || it.notaryKey == notaryKey)
            }

        /** Normalizes a remote server URL and rejects endpoints outside the Yggdrasil overlay. */
        fun normalizeUrl(url: String): String {
            val input = url.trim().trimEnd('/')
            val candidate = if (input.startsWith("http://", ignoreCase = true) ||
                input.startsWith("https://", ignoreCase = true)
            ) {
                input
            } else {
                val host: String
                val port: String
                if (input.startsWith("[")) {
                    val end = input.indexOf(']')
                    require(end > 1) { "Invalid Yggdrasil IPv6 address" }
                    host = input.substring(1, end)
                    val suffix = input.substring(end + 1)
                    port = when {
                        suffix.isEmpty() -> "8080"
                        suffix.startsWith(":") -> suffix.substring(1)
                        else -> throw IllegalArgumentException("Invalid server port")
                    }
                } else {
                    host = input
                    port = "8080"
                }
                "http://[$host]:$port"
            }

            val parsed = runCatching { URI(candidate) }.getOrElse {
                throw IllegalArgumentException("Enter a Yggdrasil IPv6 address and TCP port", it)
            }
            require(
                parsed.rawUserInfo == null &&
                    (parsed.rawPath.isNullOrEmpty() || parsed.rawPath == "/") &&
                    parsed.rawQuery == null &&
                    parsed.rawFragment == null &&
                    P2pClient.isYggUrl(candidate)
            ) {
                "P2P servers must use http://[Yggdrasil-IPv6]:port"
            }
            return candidate
        }

        private const val TAG = "ServerRegistry"
        const val FLAG_NOTARY = 2
        const val SOURCE_DEFAULT = "default"
        const val SOURCE_MANUAL = "manual"
        const val SOURCE_CLUSTER = "cluster"
        const val SOURCE_FOUND = "found"

        /** Недоступный сервер не опрашиваем заново раньше этого срока: запрос стоит до 25 с ожидания. */
        const val DEAD_RETRY_MS = 5 * 60_000L

        /** Встроенный стартовый список: с него новый телефон входит в сеть без настройки. */
        val BOOTSTRAP = listOf("http://[200:7fb3:b0f5:93e:c854:de56:ae41:df58]:8080")
    }
}
