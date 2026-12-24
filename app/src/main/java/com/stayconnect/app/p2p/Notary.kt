package com.stayconnect.app.p2p

import com.stayconnect.app.R
import com.stayconnect.app.AppLog
import com.stayconnect.app.Graph
import com.stayconnect.app.str

import android.content.Context
import android.provider.Settings.Secure
import com.google.crypto.tink.subtle.Random
import com.stayconnect.app.Settings
import com.stayconnect.app.crypto.Identity
import com.stayconnect.app.crypto.sha256

data class NotaryInfo(
    val key: ByteArray, val starter: Long, val publishReward: Long, val confirmReward: Long, val maxPrice: Long,
    val ticketTtlMs: Long, val refundWindowMs: Long, val refundLimit: Int,
    /** Ключи администраторов (hex) — им доступны начисления, библиотека и статистика. */
    val admins: List<String> = emptyList(),
)

/** Состояние записи на рынке, восстановленное из журнала. */
enum class MarketState(private val labelRes: Int) {
    UNVERIFIED(R.string.s_65e1a723), TICKETED(R.string.s_fb024ac2), CONFIRMED(R.string.s_4b519aaf), FAILED(R.string.s_36d3002d), STALE(R.string.s_0bb1f4ba),
    REPLACED(R.string.s_bc0b7702);
    val label: String get() = str(labelRes)
}

class MarketRecord(
    val publisher: String, var price: Int, var version: Long, var state: MarketState,
    var ticketHolder: String? = null, var ticketSeq: Long = 0, var ticketExp: Long = 0,
    val refundDevices: MutableSet<String> = mutableSetOf(),
    /** Устройства, у которых пароль не подошёл (жалобы на текущую версию). */
    val reports: MutableSet<String> = mutableSetOf(),
    var replacedBy: String? = null,
    var replaces: String? = null,
)

/** Всё, что любой узел может пересчитать из журнала нотариуса. */
class LedgerState(
    val balances: Map<String, Long>,
    val market: Map<String, MarketRecord>,
    val purchases: Map<Pair<String, String>, Long>, // (recordId, buyer) -> seq
    val refunded: Set<Long>,
    val devices: Map<String, String>,
    val disabled: Set<String>,
    val history: List<LedgerEntry>,
) {
    fun balance(key: String) = balances[key] ?: 0L
    fun state(recordId: String, now: Long = System.currentTimeMillis()): MarketState? = market[recordId]?.let {
        if (it.state == MarketState.TICKETED && now > it.ticketExp) MarketState.UNVERIFIED else it.state
    }

    companion object {
        fun replay(entries: List<LedgerEntry>, info: NotaryInfo): LedgerState {
            val bal = HashMap<String, Long>()
            val market = HashMap<String, MarketRecord>()
            val purchases = HashMap<Pair<String, String>, Long>()
            val purchaseById = HashMap<Long, Pair<String, String>>()
            val refunded = HashSet<Long>()
            val devices = HashMap<String, String>()
            val deviceOwner = HashMap<String, String>()
            val disabled = HashSet<String>()
            for (e in entries) {
                for (t in e.transfers) {
                    if (t.from.any { it.toInt() != 0 }) bal.merge(t.from.toHex(), -t.amount, Long::plus)
                    bal.merge(t.to.toHex(), t.amount, Long::plus)
                }
                val actor = e.actor.toHex()
                runCatching {
                    when (e.type) {
                        TxType.REGISTER -> {
                            val dev = TxBody.parseRegister(e.body).deviceHash.toHex()
                            deviceOwner[dev]?.let { disabled += it }
                            deviceOwner[dev] = actor
                            devices[actor] = dev
                        }
                        TxType.PUBLISH -> {
                            val p = TxBody.parsePublish(e.body)
                            val id = p.recordId.toHex()
                            val m = market[id]
                            if (m == null) market[id] = MarketRecord(actor, p.price, p.version, MarketState.UNVERIFIED)
                            else {
                                if (m.state == MarketState.FAILED || m.state == MarketState.STALE || m.state == MarketState.REPLACED) {
                                    m.state = MarketState.UNVERIFIED
                                    m.refundDevices.clear()
                                    m.replacedBy = null
                                }
                                m.reports.clear()
                                m.price = p.price
                                m.version = p.version
                            }
                        }
                        TxType.TICKET -> market[TxBody.parseAccess(e.body).recordId.toHex()]?.apply {
                            state = MarketState.TICKETED; ticketHolder = actor; ticketSeq = e.seq; ticketExp = e.ts + info.ticketTtlMs
                        }
                        TxType.CONFIRM -> {
                            val c = TxBody.parseConfirm(e.body)
                            val id = c.recordId.toHex()
                            market[id]?.let { m ->
                                m.state = if (c.ok) MarketState.CONFIRMED else MarketState.FAILED
                                // Подтвердили замену нерабочего пароля — старая запись снята.
                                if (c.ok) m.replaces?.let { market[it] }?.takeIf { it.replacedBy == id }?.state = MarketState.REPLACED
                            }
                        }
                        TxType.REPORT -> market[e.body.copyOfRange(0, 16).toHex()]?.let { m ->
                            devices[actor]?.let { m.reports += it }
                            if (m.reports.size >= 2 && m.state != MarketState.FAILED) m.state = MarketState.STALE
                        }
                        TxType.REPLACE -> {
                            val old = e.body.copyOfRange(0, 16).toHex()
                            val new = e.body.copyOfRange(16, 32).toHex()
                            market[new]?.replaces = old
                            market[old]?.let { m ->
                                m.replacedBy = new
                                if (m.state == MarketState.FAILED || m.state == MarketState.STALE) m.state = MarketState.REPLACED
                            }
                        }
                        TxType.PURCHASE -> {
                            val key = TxBody.parseAccess(e.body).recordId.toHex() to actor
                            purchases[key] = e.seq
                            purchaseById[e.seq] = key
                        }
                        TxType.REFUND -> {
                            val seq = TxBody.parseRefundSeq(e.body)
                            refunded += seq
                            purchaseById[seq]?.let { (rid, _) ->
                                market[rid]?.let { m ->
                                    devices[actor]?.let { m.refundDevices += it }
                                    if (m.refundDevices.size >= info.refundLimit) m.state = MarketState.STALE
                                }
                            }
                        }
                    }
                }
            }
            return LedgerState(bal, market, purchases, refunded, devices, disabled, entries)
        }
    }
}

/** Сколько не пробовать сервер после отказа. */
private const val FAIL_COOLDOWN_MS = 60_000L
private const val LOCAL_NOTARY_URL = "http://127.0.0.1:7700"

/** Клиент нотариуса: регистрация устройства с аттестацией, заявки и журнал. */
class NotaryClient(
    private val context: Context,
    private val client: P2pClient,
    private val settings: Settings,
    private val registry: ServerRegistry,
    private val identity: () -> Identity,
) {
    /**
     * Разобранные записи журнала: подпись проверяется один раз на запись, а не при каждом
     * обновлении — иначе каждое обновление перечитывает и перепроверяет весь журнал.
     * Кэш общий для потоков: журнал читают и фоновое обновление, и действия пользователя.
     */
    private val parsedLock = Any()
    private val parsed = HashMap<Long, LedgerEntry>()

    /**
     * Серверы, к которым не удалось достучаться: минуту после отказа повторно их не пробуем.
     * Иначе один цикл обновления (журнал, роли, раздача) жжёт по 25 секунд на каждый запрос
     * к недоступному нотариусу — телефон «зависает» на полторы минуты.
     */
    private val failLock = Any()
    private val failed = HashMap<String, Long>()
    private var parsedNotary: String? = null
    private var parsedKey: String? = null

    /** Записи журнала с проверкой подписи; уже проверенные берутся из кэша. */
    suspend fun entries(dao: P2pDao, notary: String, key: ByteArray): List<LedgerEntry> {
        val hex = key.toHex()
        val rows = dao.ledger(notary)
        synchronized(parsedLock) {
            if (parsedNotary != notary || parsedKey != hex) {
                parsed.clear()
                parsedNotary = notary
                parsedKey = hex
            }
            return rows.map { row -> parsed.getOrPut(row.seq) { LedgerEntry.parse(row.raw, key) } }
        }
    }

    /**
     * Запрос к любому серверу кластера: сначала основной, при недоступности — остальные.
     * Ключ нотариуса у всех серверов кластера один, поэтому ответы взаимозаменяемы.
     */
    private suspend fun <T> anyServer(block: suspend (String) -> T): T {
        if (settings.selfHostedNotary) {
            Graph.startSelfHostedNotary()
            return block(LOCAL_NOTARY_URL)
        }
        var servers = registry.activeServers()
        if (servers.isEmpty()) {
            registry.discover()
            servers = registry.activeServers()
        }
        if (servers.isEmpty()) {
            Graph.startSelfHostedNotary()
            return block(LOCAL_NOTARY_URL)
        }
        var last: Exception? = null
        for (base in servers) {
            val now = System.currentTimeMillis()
            val cooling = synchronized(failLock) { (failed[base] ?: 0L) > now - FAIL_COOLDOWN_MS }
            if (cooling) {
                last = IllegalStateException(str(R.string.s_5c80a0c2))
                continue
            }
            val started = now
            try {
                return block(base).also {
                    synchronized(failLock) { failed.remove(base) }
                    registry.report(base, true, (System.currentTimeMillis() - started).toInt())
                }
            } catch (e: P2pException) {
                if (!e.isUnavailableNotaryEndpoint()) {
                    registry.report(base, true)
                    throw e
                }
                AppLog.w("notary", "${endpointLabel(base)} returned HTTP ${e.code}: ${e.message}")
                registry.report(base, false)
                last = e
            } catch (e: java.io.IOException) {
                AppLog.w("notary", "${endpointLabel(base)} connection failed: ${e.javaClass.simpleName}: ${e.message?.take(160)}")
                synchronized(failLock) { failed[base] = System.currentTimeMillis() }
                registry.report(base, false)
                last = e
            }
        }
        val failure = last ?: IllegalStateException(str(R.string.s_8afa9033))
        if (failure is java.io.IOException || failure is IllegalStateException) {
            AppLog.w("notary", "all external notary endpoints are unavailable; switching to the local ledger")
            Graph.startSelfHostedNotary()
            return block(LOCAL_NOTARY_URL)
        }
        throw failure
    }

    private fun P2pException.isUnavailableNotaryEndpoint(): Boolean =
        code == 502 || code == 503 || code == 504 ||
            (code == 404 && message in setOf("HTTP 404", "notary unavailable", "not a notary", "not found"))


    /** Если активная сеть — наш собственный нотариус на телефоне, обращаемся к движку напрямую (без сети). */
    private fun localEngine(): NotaryCore? =
        com.stayconnect.app.Graph.notaryEngine?.takeIf {
            settings.notaryKey == null || it.notaryHex == settings.notaryKey
        }

    suspend fun info(): NotaryInfo {
        val raw = localEngine()?.info() ?: anyServer { url -> client.call("GET", "$url/n/v1/info") }
        val info = parseInfo(raw)
        val actualKey = info.key.toHex()
        val selectedKey = settings.notaryKey
        if (selectedKey != null && selectedKey != actualKey) {
            AppLog.e("notary", "selected ledger $selectedKey does not match server ledger $actualKey")
            throw SecurityException("The selected notary server belongs to a different ledger; select a network notary again")
        }
        if (selectedKey == null) settings.notaryKey = actualKey
        settings.notaryInfoHex = raw.toHex()
        return info
    }

    private fun parseInfo(raw: ByteArray): NotaryInfo {
        val r = BinReader(raw)
        val head = NotaryInfo(r.fixed(32), r.u32(), r.u32(), r.u32(), r.u32(), r.u32() * 1000, r.u32() * 1000, r.u8())
        if (!r.hasMore()) return head
        repeat(r.uv().toInt().coerceAtMost(32)) { r.str(256) } // серверы кластера
        if (!r.hasMore()) return head
        val admins = (0 until r.uv().toInt().coerceAtMost(64)).map { r.fixed(32).toHex() }
        return head.copy(admins = admins)
    }

    fun cachedInfo(): NotaryInfo? = settings.notaryInfoHex?.let { runCatching { parseInfo(it.hexToBytes()) }.getOrNull() }

    private fun notaryKey(): ByteArray = settings.notaryKey?.hexToBytes() ?: throw IllegalStateException(str(R.string.s_850072ef))

    /** Отправить заявку; возвращает подписанную нотариусом запись журнала (квитанцию). */
    suspend fun submit(type: Int, body: ByteArray, attachment: ByteArray = ByteArray(0)): LedgerEntry =
        submitAs(identity(), type, body, attachment)

    /** Заявка от другого ключа — например, ключа группы администраторов. */
    suspend fun submitAs(signer: Identity, type: Int, body: ByteArray, attachment: ByteArray = ByteArray(0)): LedgerEntry {
        val req = txRequest(signer, type, body, attachment)
        localEngine()?.let {
            return try {
                LedgerEntry.parse(Graph.submitLocalNotary(req), it.notaryHex.hexToBytes())
            } catch (e: NotaryReject) {
                throw P2pException(e.code, e.message ?: "rejected")
            }
        }
        val raw = anyServer { client.call("POST", "$it/n/v1/tx", req) }
        return LedgerEntry.parse(raw, notaryKey())
    }

    private fun registrationMarker(key: String, me: Identity = identity()): String =
        "$key|${me.id}|${deviceHash().toHex()}"

    val registered: Boolean get() = settings.notaryKey?.let { key ->
        runCatching { registrationMarker(key) in settings.registeredNotaries }.getOrDefault(false)
    } ?: false

    /** Регистрация с автоматической привязкой к Android ID; аппаратная аттестация не требуется. */
    suspend fun register() {
        val selected = settings.notaryKey
        val info = cachedInfo()?.takeIf { it.key.toHex() == selected } ?: info()
        val me = identity()
        val marker = registrationMarker(info.key.toHex(), me)
        val deviceId = deviceHash().toHex()
        if (marker in settings.registeredNotaries) {
            val state = syncLedger(com.stayconnect.app.Graph.p2pDao)
            val signer = me.signPub.toHex()
            if (state.devices[signer] == deviceId && signer !in state.disabled) return
            settings.registeredNotaries = settings.registeredNotaries - marker
        }
        val nonce = BinReader(localEngine()?.challenge() ?: anyServer { client.call("POST", "$it/n/v1/challenge") }).bytes(64)
        try {
            submit(TxType.REGISTER, TxBody.register(me.boxPub, deviceHash(), 0, nonce), ByteArray(0))
        } catch (e: P2pException) {
            if (e.code == 403 && e.message.orEmpty().startsWith("attestation:")) {
                throw SecurityException(str(R.string.device_attestation_required))
            }
            if (e.code != 409) throw e
            val state = syncLedger(com.stayconnect.app.Graph.p2pDao)
            val signer = me.signPub.toHex()
            if (state.devices[signer] != deviceId || signer in state.disabled) throw e
        }
        settings.registeredNotaries = settings.registeredNotaries
            .minus("${info.key.toHex()}|${me.id}") + marker
    }

    private fun deviceHash(): ByteArray {
        @Suppress("HardwareIds")
        val androidId = Secure.getString(context.contentResolver, Secure.ANDROID_ID)
            ?.takeIf { it.isNotBlank() }
            ?: throw SecurityException(str(R.string.android_id_unavailable))
        return sha256("stayconnect-device:$androidId".toByteArray())
    }

    /** Догружает журнал, проверяя подпись нотариуса и цепочку хешей. */
    suspend fun syncLedger(dao: P2pDao): LedgerState {
        val info = cachedInfo() ?: info()
        val key = notaryKey()
        val notary = key.toHex()
        // Наш нотариус сам пишет журнал в ту же таблицу — читаем его прямо из базы.
        if (localEngine() != null) return LedgerState.replay(entries(dao, notary, key), info)
        var last = dao.maxSeq(notary) ?: 0L
        var prev = last.takeIf { it > 0 }?.let { dao.ledgerEntry(notary, it) }?.let { sha256(it.raw) } ?: ByteArray(32)
        while (true) {
            val from = last + 1
            val r = BinReader(anyServer { client.call("GET", "$it/n/v1/ledger?from=$from") })
            val n = r.uv().toInt()
            if (n == 0) break
            val rows = ArrayList<LedgerRow>(n)
            repeat(n) {
                val e = LedgerEntry.parse(r.bytes(64 * 1024), key)
                if (e.seq != last + 1 || !e.prev.contentEquals(prev)) throw SecurityException(str(R.string.s_f3bd5f58, e.seq))
                rows += LedgerRow(notary, e.seq, e.raw)
                last = e.seq
                prev = e.hash
            }
            dao.putLedger(rows)
            if (n < 500) break
        }
        return LedgerState.replay(entries(dao, notary, key), info)
    }

    fun newNonce(): ByteArray = Random.randBytes(16)
}

