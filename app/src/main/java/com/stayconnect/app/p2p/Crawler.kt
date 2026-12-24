package com.stayconnect.app.p2p

import com.stayconnect.app.AppLog
import com.stayconnect.app.R
import com.stayconnect.app.str

import android.content.Context
import android.util.Log
import com.stayconnect.app.Settings
import com.stayconnect.app.crypto.Identity
import com.stayconnect.app.data.DbProgress
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.ConcurrentHashMap

/**
 * Обход сети: от сервера и известных узлов по спискам их соседей (как в BitTorrent/IPFS),
 * у каждого узла — новые записи по индексу. Запускается каждые 15 минут и вручную.
 */
class Crawler(
    private val context: Context,
    private val dao: P2pDao,
    private val blocks: BlockStore,
    private val client: P2pClient,
    private val settings: Settings,
    private val identity: () -> Identity,
    private val market: () -> Market,
    private val registry: () -> ServerRegistry,
    /** После обхода: открыть новые объекты (база знаний, личные записи, доступы). */
    private val onCrawled: suspend () -> Unit = {},
) {
    private val mutex = Mutex()

    data class Result(val visited: Int, val reachable: Int, val newRecords: Int, val tookMs: Long) {
        override fun toString() = str(R.string.s_f0f3f547, reachable, visited, newRecords, tookMs / 1000)
    }

    suspend fun rememberPeer(n: NodeRecord): Boolean {
        val key = n.sign.toHex()
        if (key == identity().signPub.toHex()) {
            AppLog.d("net", "ignoring own node record ${yggText(n.ygg)}:${n.port}")
            return false
        }
        val old = dao.peer(key)
        if (old != null && old.ts >= n.ts) return false
        dao.upsertPeer(
            PeerEntity(key, n.box.toHex(), yggText(n.ygg), n.port, n.persistent, n.ts, n.raw,
                old?.lastOk ?: 0, old?.lastTry ?: 0, old?.failures ?: 0, old?.indexSince ?: 0)
        )
        AppLog.i(
            "net",
            "${if (old == null) "learned" else "updated"} peer ${yggText(n.ygg)}:${n.port} " +
                "(persistent=${n.persistent}, notary=${n.notary}, signer=${key.take(12)})",
        )
        return old == null
    }

    suspend fun addPeer(endpoint: String): NodeRecord {
        val base = ServerRegistry.normalizeUrl(endpoint)
        AppLog.i("net", "direct peer introduction requested: ${endpointLabel(base)}")
        val node = client.node(base)
        if (!peerEndpointMatches(base, node)) {
            AppLog.w("net", "peer at ${endpointLabel(base)} returned a signed record for a different address or port")
            throw IOException("The peer address or port does not match its signed node record")
        }
        if (node.sign.contentEquals(identity().signPub)) {
            AppLog.w("net", "direct peer introduction points back to this device: ${endpointLabel(base)}")
            throw IOException("This address belongs to this device")
        }

        rememberPeer(node)
        val key = node.sign.toHex()
        dao.peer(key)?.let { peer ->
            dao.upsertPeer(peer.copy(lastOk = System.currentTimeMillis(), lastTry = 0, failures = 0))
        }
        AppLog.i("net", "verified direct peer ${endpointLabel(base)} signer=${key.take(12)}")
        return node
    }

    suspend fun crawl(): Result = mutex.withLock {
        DbProgress.begin(KEY, str(R.string.dbstate_task_crawl))
        try {
            YggNode.use(context) { crawlLocked() }
        } finally {
            DbProgress.finish(KEY)
        }
    }

    private suspend fun crawlLocked(): Result {
        val started = System.currentTimeMillis()
        val me = NodeRecord.build(
            identity(), yggBytes(YggNode.address!!), YggNode.STORE_PORT, YggNode.persistent, YggNode.notary,
        )
        val newRecords = AtomicInteger(0)
        val reservedRecords = AtomicInteger(0)
        val blockGate = Semaphore(MAX_BLOCK_DOWNLOADS)
        val rejectedCids = ConcurrentHashMap.newKeySet<String>().apply { addAll(dao.rejectedBlockCids()) }
        val pendingCids = ConcurrentHashMap.newKeySet<String>().apply { addAll(dao.pendingBlockCids()) }
        blocks.enforceStorageQuota()
        val reachable = AtomicInteger(0)
        val visited = HashSet<String>()
        val queue = ArrayDeque<PeerEntity>()

        // Сначала журнал: по нему проверяется, что авторы объектов — участники сети.
        registry().ensureSeeded()
        runCatching { market().refreshLedger() }.onFailure { Log.w(TAG, "ledger", it) }
        retryPendingBlocks(newRecords, reservedRecords, blockGate, rejectedCids, pendingCids)
        val servers = registry().p2pServers()
        AppLog.i(
            "net",
            "P2P crawl starting: Ygg=${YggNode.address}, server endpoints=${servers.size}, " +
                "known phone peers=${dao.peers().size}, persistent=${YggNode.persistent}",
        )
        for (s in servers) {
            if (visit(s, null, me, newRecords, reservedRecords, blockGate, rejectedCids, pendingCids)) reachable.incrementAndGet()
        }
        dao.peers()
            .filter { shouldAttempt(it, started) }
            .sortedWith(compareByDescending<PeerEntity> { it.persistent }.thenBy { it.failures }.thenByDescending { it.lastOk })
            .forEach(queue::addLast)

        while (queue.isNotEmpty() && visited.size < MAX_PEERS && System.currentTimeMillis() - started < MAX_TIME) {
            val ygg = YggNode.status.value
            val parallelism = crawlConcurrency(ygg.peersUp, ygg.bestPeerRttMs)
            val batch = generateSequence { queue.removeFirstOrNull() }.filter { visited.add(it.signKey) }.take(parallelism).toList()
            if (batch.isEmpty()) break
            coroutineScope {
                batch.map { p ->
                    async {
                        val ok = visit(
                            client.nodeUrl(p.ygg, p.port), p, me, newRecords, reservedRecords, blockGate,
                            rejectedCids, pendingCids
                        )
                        if (ok) reachable.incrementAndGet()
                    }
                }.awaitAll()
            }
            DbProgress.step(KEY, visited.size, MAX_PEERS, str(R.string.dbstate_task_crawl_nodes, visited.size))
            // Новые узлы, о которых узнали от соседей, тоже обходим.
            dao.peers().filter {
                it.signKey !in visited && queue.none { q -> q.signKey == it.signKey } &&
                    shouldAttempt(it, started)
            }
                .forEach(queue::addLast)
        }
        dao.prunePeers(24, System.currentTimeMillis() - 3 * 24 * 3600_000L)

        // Нотариусы, найденные среди узлов, попадают в реестр серверов.
        runCatching { registry().discover() }.onFailure { Log.w(TAG, "discover", it) }
        runCatching { market().replicate() }.onFailure { Log.w(TAG, "replicate", it) }
        runCatching { market().refreshLedger() }.onFailure { Log.w(TAG, "ledger", it) }
        runCatching { onCrawled() }.onFailure { Log.w(TAG, "after crawl", it) }

        val result = Result(visited.size + servers.size, reachable.get(), newRecords.get(), System.currentTimeMillis() - started)
        AppLog.i(
            "net",
            "обход сети: посещено " + result.visited + ", доступно " + result.reachable +
                ", новых записей " + result.newRecords + ", " + result.tookMs + " мс"
        )
        settings.lastCrawlAt = System.currentTimeMillis()
        settings.lastCrawlSummary = result.toString()
        return result
    }

    /** Один узел: соседи, новые записи, объявление о себе. */
    private suspend fun visit(
        base: String,
        peer: PeerEntity?,
        me: NodeRecord,
        newRecords: AtomicInteger,
        reservedRecords: AtomicInteger,
        blockGate: Semaphore,
        rejectedCids: MutableSet<String>,
        pendingCids: MutableSet<String>,
    ): Boolean {
        val now = System.currentTimeMillis()
        return try {
            val peerRecords = client.peers(base)
            var learned = 0
            peerRecords.forEach { raw ->
                try {
                    if (rememberPeer(NodeRecord.parse(raw))) learned++
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    AppLog.w(
                        "net",
                        "invalid peer record from ${endpointLabel(base)}: ${e.javaClass.simpleName}: ${e.message?.take(120)}",
                    )
                }
            }
            AppLog.d("net", "peer list from ${endpointLabel(base)}: ${peerRecords.size} records, $learned new")
            val since = peer?.indexSince ?: settings.serverIndexSince
            val pullComplete = AtomicBoolean(true)
            var offset = 0
            var previousPage: Triple<Int, String, String>? = null
            while (true) {
                // Offset pagination supports indexes larger than one page across all peer versions.
                val page = client.index(base, since, offset)
                if (page.isEmpty()) break
                val pageKey = Triple(page.size, page.first().id.toHex(), page.last().id.toHex())
                if (offset > 0 && pageKey == previousPage) {
                    pullComplete.set(false)
                    break
                }
                previousPage = pageKey
                val candidates = page.filter { item ->
                    val known = dao.objectById(item.id.toHex())
                    val cid = item.cid.toHex()
                    if (known != null && known.version >= item.version || cid in rejectedCids) {
                        false
                    } else if (cid in pendingCids) {
                        val pending = dao.pendingBlock(cid)
                        pending?.let { pendingBlockFromAlternate(it, item, base) }?.let {
                            dao.upsertPendingBlock(it)
                            AppLog.i("net", "retrying pending block $cid from ${endpointLabel(base)}")
                        }
                        false
                    } else {
                        true
                    }
                }
                val reserved = reserveRecords(reservedRecords, candidates.size)
                val wanted = candidates.take(reserved)
                if (wanted.size < candidates.size) pullComplete.set(false)
                if (wanted.isNotEmpty()) {
                    coroutineScope {
                        wanted.map { item ->
                            async {
                                try {
                                    val added = blockGate.withPermit {
                                        blocks.putIndexed(item.id, item.cid, item.version, client.block(base, item.cid.toHex()))
                                    }
                                    if (added) newRecords.incrementAndGet()
                                    else reservedRecords.decrementAndGet()
                                } catch (e: CancellationException) {
                                    throw e
                                } catch (e: BinException) {
                                    val cid = item.cid.toHex()
                                    dao.rejectBlock(
                                        RejectedBlockEntity(cid, (e.message ?: "invalid block").take(256), System.currentTimeMillis())
                                    )
                                    dao.deletePendingBlock(cid)
                                    rejectedCids.add(cid)
                                    pendingCids.remove(cid)
                                    reservedRecords.decrementAndGet()
                                    Log.w(TAG, "rejected block $cid from $base: ${e.message}")
                                } catch (e: Exception) {
                                    val cid = item.cid.toHex()
                                    val old = dao.pendingBlock(cid)
                                    dao.upsertPendingBlock(
                                        PendingBlockEntity(
                                            cid, item.id.toHex(), item.version, base, System.currentTimeMillis(),
                                            (old?.failures ?: 0) + 1,
                                        )
                                    )
                                    pendingCids.add(cid)
                                    reservedRecords.decrementAndGet()
                                    Log.w(TAG, "block ${item.cid.toHex()} from $base failed", e)
                                }
                            }
                        }
                        .awaitAll()
                    }
                }
                if (page.size < INDEX_PAGE_SIZE || wanted.size < candidates.size) break
                offset += page.size
            }
            try {
                client.announce(base, me)
                AppLog.d("net", "announced this node to ${endpointLabel(base)}")
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                AppLog.w(
                    "net",
                    "could not announce this node to ${endpointLabel(base)}: ${e.javaClass.simpleName}: ${e.message?.take(140)}",
                )
            }
            if (peer != null) {
                val old = dao.peer(peer.signKey) ?: peer
                dao.upsertPeer(
                    old.copy(
                        lastOk = now,
                        lastTry = now,
                        failures = 0,
                        indexSince = if (pullComplete.get()) now - 60_000 else old.indexSince,
                    )
                )
            } else {
                if (pullComplete.get()) settings.serverIndexSince = now - 60_000
            }
            true
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            AppLog.w("net", "P2P endpoint ${endpointLabel(base)} unavailable: ${e.javaClass.simpleName}: ${e.message?.take(160)}")
            if (peer != null) {
                val cur = dao.peer(peer.signKey) ?: peer
                dao.upsertPeer(cur.copy(lastTry = now, failures = cur.failures + 1))
            }
            false
        }
    }

    private suspend fun retryPendingBlocks(
        newRecords: AtomicInteger,
        reservedRecords: AtomicInteger,
        blockGate: Semaphore,
        rejectedCids: MutableSet<String>,
        pendingCids: MutableSet<String>,
) {
    coroutineScope {
        dao.pendingBlocks(MAX_PENDING_RETRIES).map { pending ->
            async {
                if (pending.cid in rejectedCids) {
                    dao.deletePendingBlock(pending.cid)
                    pendingCids.remove(pending.cid)
                    return@async
                }
                if (reserveRecords(reservedRecords, 1) == 0) return@async
                try {
                    val added = blockGate.withPermit {
                        blocks.putIndexed(
                            pending.id.hexToBytes(), pending.cid.hexToBytes(), pending.version,
                            client.block(pending.base, pending.cid),
                        )
                    }
                    if (added) newRecords.incrementAndGet() else reservedRecords.decrementAndGet()
                    dao.deletePendingBlock(pending.cid)
                    pendingCids.remove(pending.cid)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: BinException) {
                    dao.rejectBlock(
                        RejectedBlockEntity(pending.cid, (e.message ?: "invalid block").take(256), System.currentTimeMillis())
                    )
                    dao.deletePendingBlock(pending.cid)
                    pendingCids.remove(pending.cid)
                    rejectedCids.add(pending.cid)
                    reservedRecords.decrementAndGet()
                    Log.w(TAG, "rejected pending block ${pending.cid}: ${e.message}")
                } catch (e: Exception) {
                    dao.upsertPendingBlock(
                        pending.copy(lastAttemptAt = System.currentTimeMillis(), failures = pending.failures + 1)
                    )
                    reservedRecords.decrementAndGet()
                    Log.w(TAG, "pending block ${pending.cid} from ${pending.base} failed", e)
                }
                }
        }.awaitAll()
    }
    }

    private fun reserveRecords(reserved: AtomicInteger, requested: Int): Int {
        while (true) {
            val current = reserved.get()
            val count = minOf(requested, (MAX_NEW_RECORDS - current).coerceAtLeast(0))
            if (reserved.compareAndSet(current, current + count)) return count
        }
    }

    private fun shouldAttempt(peer: PeerEntity, now: Long): Boolean {
        if (peer.failures == 0 || peer.lastTry == 0L) return true
        return now - peer.lastTry >= peerRetryDelayMs(peer.failures)
    }

    companion object {
        private const val TAG = "Crawler"

        /** Ключ счётчика хода работы. */
        const val KEY = "crawl"
        private const val MAX_PEERS = 1000
        private const val MAX_TIME = 8 * 60_000L
        private const val MAX_BLOCK_DOWNLOADS = 8
        private const val MAX_NEW_RECORDS = 10_000
        private const val MAX_PENDING_RETRIES = 64
        private const val INDEX_PAGE_SIZE = 20_000
    }
}

internal fun crawlConcurrency(peersUp: Int, bestPeerRttMs: Int?): Int = when {
    peersUp <= 1 -> 1
    bestPeerRttMs != null && bestPeerRttMs > 250 -> 1
    peersUp == 2 || bestPeerRttMs == null || bestPeerRttMs > 150 -> 2
    else -> 4
}

internal fun peerRetryDelayMs(failures: Int): Long {
    if (failures <= 0) return 0
    val multiplier = 1L shl (failures - 1).coerceIn(0, 7)
    return (30_000L * multiplier).coerceAtMost(6 * 60 * 60_000L)
}

internal fun pendingBlockFromAlternate(
    pending: PendingBlockEntity,
    item: IndexItem,
    base: String,
): PendingBlockEntity? {
    if (pending.base == base || pending.id != item.id.toHex() || pending.version != item.version) return null
    return pending.copy(base = base, lastAttemptAt = 0)
}
