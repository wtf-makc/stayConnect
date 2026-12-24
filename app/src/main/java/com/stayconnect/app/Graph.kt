package com.stayconnect.app

import com.stayconnect.app.p2p.toHex

import android.app.Application
import android.content.Context
import com.stayconnect.app.crypto.Identity
import com.stayconnect.app.crypto.IdentityStore
import com.stayconnect.app.data.AppDatabase
import com.stayconnect.app.data.Repository
import com.stayconnect.app.p2p.BlockStore
import com.stayconnect.app.p2p.Crawler
import com.stayconnect.app.p2p.CrawlWorker
import com.stayconnect.app.p2p.LedgerEntry
import com.stayconnect.app.p2p.LedgerRow
import com.stayconnect.app.p2p.Market
import com.stayconnect.app.p2p.NodeService
import com.stayconnect.app.p2p.NotaryClient
import com.stayconnect.app.p2p.NotaryCore
import com.stayconnect.app.p2p.YggNode
import com.stayconnect.app.p2p.hexToBytes
import com.stayconnect.app.p2p.P2pClient
import com.stayconnect.app.p2p.P2pDatabase
import com.stayconnect.app.p2p.ServerRegistry
import com.stayconnect.app.p2p.StorageServer
import com.stayconnect.app.photo.PhotoAnalyzer
import com.stayconnect.app.sync.SyncEngine
import com.stayconnect.app.sync.SyncWorker
import com.stayconnect.app.wigle.WigleClient
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.osmdroid.config.Configuration
import java.io.File

/** Простейший контейнер зависимостей приложения. */
object Graph {
    lateinit var app: Context; private set
    val db by lazy { AppDatabase.get(app) }
    val settings by lazy { Settings(app) }
    val identity: Identity get() = IdentityStore.get(app)
    val repo by lazy { Repository(db, settings) { identity } }
    val sync: SyncEngine by lazy { SyncEngine(db, settings, p2pDao, { blocks }, { dist }) { identity } }
    val wigle by lazy { WigleClient(settings) }
    val analyzer by lazy { PhotoAnalyzer(app, settings) }
    val openRouter by lazy { com.stayconnect.app.net.OpenRouterClient(app, settings) }

    // Распределённая сеть поверх Yggdrasil
    /** База распределённой сети — нужна и для служебных операций (упаковка файла). */
    val p2pDatabase by lazy { P2pDatabase.get(app) }
    val p2pDao by lazy { p2pDatabase.dao() }
    val blocks: BlockStore by lazy {
        BlockStore(app, p2pDao, { dist.membershipStatus(it) }, { identity.signPub.toHex() }) {
            db.networks().hasSavedDataKey(it)
        }
    }
    val p2pClient by lazy { P2pClient() }
    val servers by lazy { ServerRegistry(p2pDao, p2pClient, settings) }
    val notary by lazy { NotaryClient(app, p2pClient, settings, servers) { identity } }
    val dist: com.stayconnect.app.p2p.DistService by lazy {
        com.stayconnect.app.p2p.DistService({ market }, notary, servers, p2pDao, { blocks }, p2pClient,
            com.stayconnect.app.p2p.LibraryIndex(p2pDao, blocks), settings) { identity }
    }
    val market: Market by lazy { Market(app, p2pDao, blocks, p2pClient, notary, settings, db, { identity }, { crawler }) { servers } }
    val crawler: Crawler by lazy {
        Crawler(app, p2pDao, blocks, p2pClient, settings, { identity }, { market }, { servers }) {
            dist.update()
            runCatching { dist.autoGrantKeys() } // админ-узел: оплатившим выдать ключ БД автоматически
            sync.syncNow()
            com.stayconnect.app.wifi.SignalRecorder.ingest()
        }
    }

    /** Движок нотариуса (общее Rust-ядро), если этот телефон сам ведёт журнал своей сети. */
    @Volatile
    var notaryEngine: NotaryCore? = null
        private set
    private val notaryEngineMutex = Mutex()
    private val notarySubmitMutex = Mutex()
    private val _selfHostedNotary = MutableStateFlow(false)
    val selfHostedNotary: StateFlow<Boolean> = _selfHostedNotary

    /** Запустить нотариуса на телефоне: восстановить журнал из базы и начать подписывать новые записи. */
    suspend fun startNotaryEngine() = notaryEngineMutex.withLock {
        if (notaryEngine != null) return@withLock
        val seedHex = settings.notaryOwnSeed ?: run {
            val s = com.google.crypto.tink.subtle.Random.randBytes(32)
            settings.notaryOwnSeed = s.toHex()
            s.toHex()
        }
        val core = NotaryCore.open(seedHex.hexToBytes(), identity.signPub.toHex())
        core.load(p2pDao.ledger(core.notaryHex).map { it.raw })
        notaryEngine = core
        YggNode.notary = true
        if (!settings.electionNotaryOverride) {
            settings.electionFallbackNotaryKey = settings.notaryKey
            settings.electionFallbackNotaryInfoHex = settings.notaryInfoHex
            settings.electionNotaryOverride = true
        }
        settings.notaryKey = core.notaryHex
        settings.notaryInfoHex = core.info().toHex()
    }

    suspend fun submitLocalNotary(request: ByteArray): ByteArray = notarySubmitMutex.withLock {
        val engine = notaryEngine ?: throw com.stayconnect.app.p2p.NotaryReject(503, "notary unavailable")
        val raw = engine.submit(request)
        withContext(NonCancellable) {
            try {
                val entry = LedgerEntry.parse(raw, engine.notaryHex.hexToBytes())
                p2pDao.putLedger(listOf(LedgerRow(engine.notaryHex, entry.seq, raw)))
                check(p2pDao.ledgerEntry(engine.notaryHex, entry.seq)?.raw?.contentEquals(raw) == true) {
                    "Local notary entry was not persisted"
                }
                AppLog.d("notary", "local ledger entry persisted: seq=${entry.seq}, type=${entry.type}")
                raw
            } catch (e: Exception) {
                AppLog.e("notary", "local ledger persistence failed; stopping notary engine: ${e.message}")
                notaryEngine = null
                YggNode.notary = false
                engine.close()
                throw IllegalStateException("Local notary transaction was accepted but could not be persisted", e)
            }
        }
    }

    /** Автоматически включить собственный журнал, если ни один внешний нотариус недоступен. */
    suspend fun startSelfHostedNotary() {
        val newlyEnabled = !settings.selfHostedNotary
        settings.selfHostedNotary = true
        _selfHostedNotary.value = true
        startNotaryEngine()
        StorageServer.start(app)
        if (newlyEnabled) AppLog.i("notary", "external notaries unavailable; using local ledger ${notaryEngine?.notaryHex}")
        runCatching { NodeService.ensureRunning(app) }
            .onFailure { AppLog.w("notary", "could not start persistent node service: ${it.message}") }
    }

    /**
     * Этот узел избран нотариусом: телефон становится собственным сервером баллов.
     * Журнал остаётся отдельным от журналов других нотариусов.
     */
    suspend fun becomeNotary() {
        startNotaryEngine()
        runCatching { servers.chooseActiveIfNeeded() }
        runCatching { market.refreshLedger() }
        runCatching { crawler.crawl() }
            .onFailure { AppLog.w("notary", "P2P sync after election failed: ${it.message}") }
    }

    fun stopNotaryEngine() {
        notaryEngine?.close()
        notaryEngine = null
        YggNode.notary = false
        settings.selfHostedNotary = false
        _selfHostedNotary.value = false
        if (settings.electionNotaryOverride) {
            settings.notaryKey = settings.electionFallbackNotaryKey
            settings.notaryInfoHex = settings.electionFallbackNotaryInfoHex
            settings.electionFallbackNotaryKey = null
            settings.electionFallbackNotaryInfoHex = null
            settings.electionNotaryOverride = false
        }
    }

    fun init(context: Context) {
        app = context.applicationContext
        Lang.init(app)
        _selfHostedNotary.value = settings.selfHostedNotary
    }
}

class StayConnectApp : Application() {
    @OptIn(kotlinx.coroutines.DelicateCoroutinesApi::class)
    override fun onCreate() {
        super.onCreate()
        Graph.init(this)
        Configuration.getInstance().apply {
            userAgentValue = packageName
            osmdroidBasePath = File(cacheDir, "osmdroid")
            osmdroidTileCache = File(cacheDir, "osmdroid/tiles")
        }
        SyncWorker.schedulePeriodic(this)
        CrawlWorker.schedule(this)
        if (Graph.settings.nodePersistent || Graph.settings.notaryEnabled) runCatching { NodeService.setEnabled(this, true) }
        else if (Graph.settings.selfHostedNotary) runCatching { NodeService.ensureRunning(this) }
        // Участвует в выборах: движок нотариуса запустится, только если этот узел изберут.
        if (Graph.settings.notaryEnabled) runCatching { com.stayconnect.app.p2p.Election.start(this) }
    }
}
