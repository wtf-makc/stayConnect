package com.stayconnect.app.p2p

import com.stayconnect.app.R
import com.stayconnect.app.str

import android.util.Log
import com.stayconnect.app.Settings
import com.stayconnect.app.crypto.Envelope
import com.stayconnect.app.crypto.Identity
import com.stayconnect.app.net.json
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull

/**
 * Распределённая администрация на телефоне. Главного сервера нет: всё — записи журнала, который есть у каждого узла.
 * Администратор — тот, кто смог открыть конверт ключа группы; база знаний — у тех, кому выдан её ключ.
 */
class DistService(
    private val market: () -> Market,
    private val notary: NotaryClient,
    private val registry: ServerRegistry,
    private val dao: P2pDao,
    private val blocks: () -> BlockStore,
    private val client: P2pClient,
    val library: LibraryIndex,
    private val settings: Settings,
    private val identity: () -> Identity,
) {
    data class Snapshot(val state: DistState, val keys: MyKeys)

    private val _snap = MutableStateFlow<Snapshot?>(null)
    val snapshot: StateFlow<Snapshot?> = _snap
    private val mutex = Mutex()
    private var reconciledLedgerHash: String? = null

    val keys: MyKeys get() = _snap.value?.keys ?: MyKeys.NONE
    val state: DistState? get() = _snap.value?.state ?: market().ledger.value?.let { DistState.from(it.history) }
    private val me get() = identity().signPub.toHex()

    /** Пересчитать по журналу: кто я в администрации, какие ключи базы знаний у меня есть; открыть новые записи базы. */
    suspend fun update(): Snapshot? = mutex.withLock {
        val ledger = market().ledger.value
        if (ledger == null) {
            if (reconciledLedgerHash != "unknown") {
                blocks().reconcileMembership { null }
                reconciledLedgerHash = "unknown"
            }
            return@withLock null
        }
        val st = DistState.from(ledger.history)
        val k = MyKeys.discover(st, identity())
        val before = _snap.value?.keys?.libSecrets?.keys
        _snap.value = Snapshot(st, k)
        val ledgerHash = ledger.history.lastOrNull()?.hash?.toHex() ?: "empty"
        if (reconciledLedgerHash != ledgerHash) {
            blocks().reconcileMembership(::membershipStatus)
            reconciledLedgerHash = ledgerHash
        }
        runCatching { library.refresh(k.libSecrets, reopen = before != k.libSecrets.keys) }.onFailure { Log.w(TAG, "library", it) }
        _snap.value
    }

    /** Автор объекта — участник сети, узел-нотариус или сам нотариус. */
    fun membershipStatus(signer: ByteArray): Boolean? {
        if (market().ledger.value == null) return null
        val st = state ?: return null
        val h = signer.toHex()
        return h in st.active || st.notaryNodes.any { it.sign == h } || h == settings.notaryKey
    }

    fun allow(signer: ByteArray): Boolean = membershipStatus(signer) == true

    // --- Администрация ---

    /** Создать администрацию может ключ из SC_ADMIN_KEYS узла-нотариуса, пока её нет. */
    val canCreateGroup: Boolean get() = state?.hasGroup == false && notary.cachedInfo()?.admins?.contains(me) == true

    private fun envelopes(members: List<String>, st: DistState, payload: ByteArray, info: ByteArray): List<ByteArray> = members.map { m ->
        val box = st.boxKeys[m] ?: error(str(R.string.s_e73bd500, m.take(8)))
        Envelope.wrapShare(payload, box, info)
    }

    private fun vaultFor(groupBox: ByteArray, epoch: Int, v: Vault) = Envelope.wrapShare(v.encode(), groupBox, DistTx.info("SCVLT1", epoch))

    suspend fun createGroup() {
        val info = notary.cachedInfo() ?: notary.info()
        check(info.admins.contains(me)) { str(R.string.admin_group_bootstrap_required) }
        notary.register()
        market().refreshLedger()
        val st = update()?.state ?: error(str(R.string.s_fb5eea53))
        check(!st.hasGroup) { str(R.string.s_cd2127dc) }
        check(me in st.active && me in st.boxKeys) { str(R.string.admin_account_not_in_ledger) }
        val my = identity()
        // Состав: я и администраторы, назначенные прежним способом.
        val members = (listOf(me) + st.legacyAdmins.filter { it in st.active }).distinct()
        val seed = KeyGen.groupSeed()
        val g = Identity.fromPrivate(seed.copyOfRange(0, 32), seed.copyOfRange(32, 64))
        val lib = KeyGen.libSecret()
        val secrets = members.associateWith { KeyGen.libSecret() }
        val vault = Vault(members, mapOf(1 to lib), emptyList(), secrets)
        val proof = my.signPub + my.sign(DistTx.genesisMessage(g.signPub, g.boxPub))
        notary.submitAs(g, DistTx.ADMIN_KEYS, DistTx.adminKeys(1, g.signPub, g.boxPub,
            envelopes(members, st, seed, DistTx.info("SCADM1", 1)), vaultFor(g.boxPub, 1, vault), proof,
            members.map { DistTx.commitment(it, secrets.getValue(it)) }))
        notary.submitAs(g, DistTx.LIB_KEYS, DistTx.libKeys(1, KeyGen.boxOf(lib), emptyList(), vaultFor(g.boxPub, 1, vault)))
        market().refreshLedger()
        update()
    }

    private fun requireAdmin(): Pair<MyKeys, DistState> {
        val s = _snap.value ?: error(str(R.string.s_fb5eea53))
        check(s.keys.isAdmin && s.keys.vault != null) { str(R.string.s_998b7f08) }
        return s.keys to s.state
    }

    val admins: List<String> get() = keys.vault?.admins.orEmpty()

    /** Сколько администраторов — по журналу (видно всем, ключи скрыты). */
    val adminCount: Int get() = state?.adminKeys?.members?.size ?: keys.vault?.admins?.size ?: 0
    val readers: List<String> get() = keys.vault?.readers.orEmpty()

    /**
     * Новый состав администрации: новый ключ группы, конверты всем. Снять можно только себя — с подписью ухода;
     * узлы проверяют это по открытому составу.
     */
    suspend fun setAdmins(newAdmins: List<String>) {
        val (k, st) = requireAdmin()
        // Пока в журнале нет скрытого состава (первое изменение после 5.0), заменённые ключи выпадают сами;
        // потом они остаются в составе — иначе узлы не отличат это от снятия другого администратора.
        val hasList = st.adminKeys?.members != null
        val list = newAdmins.distinct().filter { hasList || it in st.active || it !in k.vault!!.admins }
        require(list.isNotEmpty()) { str(R.string.s_95bb4666) }
        list.filter { it !in k.vault!!.admins }.forEach { require(it in st.active) { str(R.string.s_bbfe203c, it.take(8)) } }
        val gone = k.vault!!.admins.filter { it !in list && (hasList || it in st.active) }
        require(list.toSet() != k.vault.admins.toSet()) { str(R.string.admin_already) }
        require(gone.all { it == me }) { str(R.string.s_466cf516) }
        val removed = gone.isNotEmpty()
        val epoch = st.groupEpoch + 1
        val leave = if (removed) identity().let { it.signPub + k.vault.secretFor(me) + it.sign(DistTx.leaveMessage(epoch)) } else ByteArray(0)
        val seed = KeyGen.groupSeed()
        val g = Identity.fromPrivate(seed.copyOfRange(0, 32), seed.copyOfRange(32, 64))
        // Секрет отпечатка у администратора постоянный: так узлы видят, что прежние остались в составе.
        val secrets = list.associateWith { k.vault.secretFor(it) }
        val vault = Vault(list, k.libSecrets, k.vault.readers, secrets)
        notary.submitAs(k.groupIdentity()!!, DistTx.ADMIN_KEYS, DistTx.adminKeys(epoch, g.signPub, g.boxPub,
            envelopes(list, st, seed, DistTx.info("SCADM1", epoch)), vaultFor(g.boxPub, epoch, vault), ByteArray(0),
            list.map { DistTx.commitment(it, secrets.getValue(it)) }, leave))
        market().refreshLedger()
        update()
        if (removed && keys.isAdmin) setReaders(readers) // новый ключ базы: снятый администратор не прочтёт новые записи
    }

    /** Читатели базы знаний (кроме администраторов): новый ключ эпохи, конверты со всеми ключами. */
    suspend fun setReaders(newReaders: List<String>) {
        val (k, st) = requireAdmin()
        val list = newReaders.distinct()
        list.forEach { require(it in st.active) { str(R.string.s_bbfe203c, it.take(8)) } }
        val epoch = st.libEpoch + 1
        val secrets = k.libSecrets + (epoch to KeyGen.libSecret())
        val payload = Vault.libPayload(secrets).toByteArray()
        val vault = Vault(k.vault!!.admins, secrets, list, k.vault.secrets)
        notary.submitAs(k.groupIdentity()!!, DistTx.LIB_KEYS, DistTx.libKeys(epoch, KeyGen.boxOf(secrets[epoch]!!),
            envelopes(list, st, payload, DistTx.info("SCLIB1", epoch)), vaultFor(st.groupBox!!, st.groupEpoch, vault)))
        market().refreshLedger()
        update()
    }

    suspend fun grant(toHex: String, amount: Long, memo: String) {
        check(keys.isAdmin) { str(R.string.s_998b7f08) }
        val body = TxBody.grant(toHex.hexToBytes(), amount, memo.take(100), notary.newNonce())
        // Группа есть — подписываем ключом группы; простой список — своим ключом (нотариус проверит по списку).
        val g = keys.groupIdentity()
        if (g != null) notary.submitAs(g, TxType.GRANT, body) else notary.submit(TxType.GRANT, body)
        market().refreshLedger()
    }

    /** Распределённый список администраторов (ключи, hex) — хранится в журнале, виден всем узлам. */
    val adminList: List<String> get() = state?.legacyAdmins?.toList().orEmpty()

    /** Я в распределённом списке администраторов. */
    val amAdmin: Boolean get() = me in (state?.legacyAdmins ?: emptySet())

    /** Назначить участника администратором. Разрешено только администратору (проверяет и нотариус). */
    suspend fun addAdmin(targetHex: String) {
        check(keys.isAdmin) { str(R.string.s_998b7f08) }
        notary.submit(TxType.ADMIN, TxBody.admin(targetHex.hexToBytes(), true, "", notary.newNonce()))
        market().refreshLedger()
        update()
    }

    /** Выйти из администраторов — можно только самого себя (проверяет и нотариус). */
    suspend fun leaveAdmin() {
        notary.submit(TxType.ADMIN, TxBody.admin(me.hexToBytes(), false, "", notary.newNonce()))
        market().refreshLedger()
        update()
    }

    val isMember: Boolean get() = state?.members?.contains(me) == true
    val members: List<String> get() = state?.members?.toList().orEmpty()

    /**
     * Авто-выдача ключа БД: любой админ-узел оплатившим доступ участникам (members), у которых ещё нет
     * ключа (не читатели), выдаёт ключ автоматически. Баланс проверен и баллы списаны при оплате (MEMBER_BUY).
     * Вызывается в фоне периодически; ничего не делает, если выдавать некому или я не админ с ключом группы.
     */
    suspend fun autoGrantKeys() {
        val s = _snap.value ?: return
        val vault = s.keys.vault ?: return
        if (!s.keys.isAdmin) return
        val st = s.state
        val need = st.members.filter { it in st.active && it !in vault.readers && it in st.boxKeys }
        if (need.isEmpty()) return
        runCatching { setReaders((vault.readers + need).distinct()) }
            .onFailure { Log.w(TAG, "autoGrantKeys", it) }
    }

    /** Обычный доступ (полный каталог) навсегда — себе или другому участнику (targetHex). Цена сгорает. */
    suspend fun buyMembership(targetHex: String? = null) {
        notary.register()
        val w = BinWriter().bytes(notary.newNonce())
        if (targetHex != null && targetHex != me) w.fixed(targetHex.hexToBytes())
        notary.submit(TxType.MEMBER_BUY, w.toByteArray())
        market().refreshLedger()
        update()
    }

    suspend fun setMember(targetHex: String, on: Boolean) {
        val (k, _) = requireAdmin()
        notary.submitAs(k.groupIdentity()!!, TxType.MEMBER_SET,
            BinWriter().fixed(targetHex.hexToBytes()).u8(if (on) 1 else 0).bytes(notary.newNonce()).toByteArray())
        market().refreshLedger()
        update()
    }

    suspend fun setNotaryNodes(nodes: List<DistTx.NotaryNode>) {
        val (k, _) = requireAdmin()
        require(nodes.isNotEmpty()) { str(R.string.s_4ab39029) }
        notary.submitAs(k.groupIdentity()!!, DistTx.NOTARY_NODES, DistTx.notaryNodes(nodes))
        market().refreshLedger()
        update()
    }

    /** Как добавить узел в нотариусы: он сам сообщает свой id, адреса и ключ. */
    suspend fun nodeSelf(url: String): DistTx.NotaryNode {
        val o = json.parseToJsonElement(String(client.call("GET", "${url.trimEnd('/')}/n/v1/self"))) as JsonObject
        fun f(k: String) = (o[k] as? JsonPrimitive)?.contentOrNull.orEmpty()
        require(f("sign").length == 64 && f("id").isNotBlank()) { str(R.string.s_6ac63e5a) }
        return DistTx.NotaryNode(f("id"), f("http"), f("raft"), f("sign"))
    }

    // --- База знаний ---

    /** Зашифровать запись ключом базы знаний и отдать в сеть. false — ключа базы ещё нет. */
    suspend fun publishKnowledge(id: ByteArray, payload: ByteArray): Boolean {
        val st = state ?: return false
        val box = st.libBox ?: return false
        val obj = NetObject.library(identity(), id, System.currentTimeMillis(), st.libEpoch, box, payload)
        blocks().putAny(obj.raw)
        pushToNodes(obj.raw)
        return true
    }

    /** Отправить объект нескольким узлам сразу; остальные получат его при обходе сети. */
    suspend fun pushToNodes(raw: ByteArray) = coroutineScope {
        val targets = (
            registry.p2pServers() +
                dao.alivePeers(System.currentTimeMillis() - 2 * 3600_000L).shuffled().take(4)
                    .map { client.nodeUrl(it.ygg, it.port) }
            ).distinct().take(MAX_PUSH_TARGETS)
        targets.map { t -> async { runCatching { client.putBlock(t, raw) } } }.awaitAll()
    }

    companion object {
        private const val TAG = "Dist"
        private const val MAX_PUSH_TARGETS = 8
    }
}
