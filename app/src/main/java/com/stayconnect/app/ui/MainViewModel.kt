package com.stayconnect.app.ui

import com.stayconnect.app.R
import com.stayconnect.app.str

import android.app.Application
import android.net.Uri
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateListOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import androidx.work.WorkInfo
import androidx.work.WorkManager
import com.stayconnect.app.AppLog
import com.stayconnect.app.Graph
import com.stayconnect.app.Throttle
import com.stayconnect.app.crypto.ContactLink
import com.stayconnect.app.data.DbProgress
import com.stayconnect.app.data.Contact
import com.stayconnect.app.data.CsvImport
import com.stayconnect.app.data.LocationSource
import com.stayconnect.app.data.RecordSource
import com.stayconnect.app.data.StatusCount
import com.stayconnect.app.data.WifiNetwork
import com.stayconnect.app.net.GrantInfo
import com.stayconnect.app.photo.Analysis
import com.stayconnect.app.photo.Gallery
import com.stayconnect.app.photo.LibraryWorker
import com.stayconnect.app.sync.SyncWorker
import com.stayconnect.app.p2p.CatalogEntity
import com.stayconnect.app.p2p.LedgerState
import com.stayconnect.app.p2p.NodeService
import com.stayconnect.app.p2p.YggNode
import com.stayconnect.app.p2p.hexToBytes
import com.stayconnect.app.p2p.toHex
import com.stayconnect.app.p2p.uuidFromBytes
import com.stayconnect.app.wifi.WifiQr
import com.stayconnect.app.wifi.WifiVerifier
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

class MainViewModel(app: Application) : AndroidViewModel(app) {
    private val repo = Graph.repo
    private val settings = Graph.settings
    private val context get() = getApplication<Application>()

    val me: String get() = repo.me

    /**
     * Сколько сетей показываем сейчас: страница × число подгруженных страниц.
     * Список растёт по мере прокрутки — в памяти не вся база, а нужная часть.
     */
    private val pageLimit = MutableStateFlow(PAGE)

    /** Поисковый запрос; null — обычный список. */
    private val searchQuery = MutableStateFlow<String?>(null)

    /**
     * Список сетей — постранично: в памяти не вся база, а несколько страниц.
     * Поиск делает база, поэтому он не ограничен загруженными страницами.
     */
    @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
    val networks: StateFlow<List<WifiNetwork>?> = combine(pageLimit, searchQuery) { limit, q -> limit to q }
        .flatMapLatest { (limit, q) ->
            if (q != null) repo.observeSearch(q, SEARCH_LIMIT) else repo.observeLimit(limit)
        }
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), null)

    /** Сколько всего живых сетей. */
    val networkCount: StateFlow<Int> = repo.observeCount()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), 0)

    /** Есть ли ещё сети за загруженными страницами. */
    val hasMoreNetworks: Boolean get() = searchQuery.value == null && pageLimit.value < networkCount.value

    /** Догрузить следующую страницу сетей. */
    fun loadMoreNetworks() {
        if (hasMoreNetworks) pageLimit.value += PAGE
    }

    /** Поиск: база ищет сама, загруженные страницы сбрасываются. */
    fun setNetworkSearch(query: String?) {
        searchQuery.value = query?.takeIf { it.isNotBlank() }
        pageLimit.value = PAGE
    }

    companion object {
        /** Сколько сетей держим в памяти за раз — остальные подгружаются по мере прокрутки. */
        const val PAGE = 200

        /** Сколько найденных сетей показывать в поиске. */
        const val SEARCH_LIMIT = 2000
    }

    /** Свои сети — для массовой публикации. */
    val ownedNetworks: StateFlow<List<WifiNetwork>> = repo.observeOwned(repo.me)
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), emptyList())

    /** Все сети кратко (без паролей и заметок) — для сопоставления с точками рядом. */
    val localRefs: StateFlow<List<com.stayconnect.app.data.NetworkRef>> = repo.observeRefs()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), emptyList())
    val contacts: StateFlow<List<Contact>> = repo.observeContacts()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), emptyList())

    /** Данные из отсканированного Wi-Fi QR, ждут подтверждения на экране редактирования. */
    var pendingImport by mutableStateOf<WifiQr.Payload?>(null)

    /** Сеть из «Сетей рядом», которую добавляют вручную (имя, BSSID, защита уже известны). */
    var pendingNearby by mutableStateOf<com.stayconnect.app.wifi.NearbyNetwork?>(null)

    /** Текст долгой операции (показывается диалогом), null — ничего не выполняется. */
    var busy by mutableStateOf<String?>(null)
        private set

    private val _messages = MutableSharedFlow<String>(extraBufferCapacity = 8)
    val messages: SharedFlow<String> = _messages

    private fun say(text: String) {
        _messages.tryEmit(text)
    }

    fun notify(text: String) = say(text)

    /** Фоновая операция: экран не блокируется, текст виден в строке сверху. */
    class BgTask(val key: String, label: String) {
        var label by mutableStateOf(label)
    }

    val bgTasks = mutableStateListOf<BgTask>()

    /** [quiet] — не показывать ошибку (автоматическое обновление). */
    private fun inBackground(key: String, label: String, quiet: Boolean = false, block: suspend (step: (String) -> Unit) -> Unit) {
        if (bgTasks.any { it.key == key }) return
        val t = BgTask(key, label)
        bgTasks += t
        DbProgress.begin(key, label)
        viewModelScope.launch {
            try {
                AppLog.i("task", "$label ${str(R.string.log_task_start)}")
                // Тяжёлое — вне главного потока: сеть, крипто и запись блоков на диск идут долго
                // и не должны замораживать интерфейс.
                withContext(Dispatchers.IO) { block { t.label = it; AppLog.d("task", it) } }
                AppLog.i("task", "$label ${str(R.string.log_task_done)}")
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                android.util.Log.w("StayConnect", "$label: ${e.javaClass.simpleName}: ${e.message}", e)
                AppLog.e("task", "$label ${str(R.string.log_task_error, e.javaClass.simpleName + ": " + e.message)}")
                if (!quiet) say(e.message ?: e.javaClass.simpleName)
            } finally {
                bgTasks.remove(t)
                DbProgress.finish(key)
            }
        }
    }

    /** Ограничитель фонового обновления: не чаще раза в минуту и не поверх себя. */
    private val refreshThrottle = Throttle(60_000)
    private var lastDiscover = 0L

    /**
     * Автообновление при открытии приложения и раз в заданный интервал, пока оно на экране:
     * серверы, журнал баллов, роли, раздача замеров. Всё в фоне, не чаще раза в минуту и не поверх себя.
     * Тяжёлая синхронизация — отдельной фоновой задаче (WorkManager): там ограничения по сети и заряду.
     */
    fun refreshAll(force: Boolean = false) {
        if (!refreshThrottle.tryAcquire(force = force)) return
        inBackground("refresh", str(R.string.s_f25d71e4), quiet = !force) { step ->
            try {
                val now = System.currentTimeMillis()
                // Локальный журнал — только если его ещё нет: полная переигровка на каждый цикл не нужна.
                if (Graph.market.ledger.value == null) runCatching { Graph.market.loadLocalLedger() }
                if (force || settings.notaryKey == null || now - lastDiscover > 30 * 60_000L) {
                    step(str(R.string.s_7ff8b704))
                    runCatching { Graph.servers.discover() }.onSuccess { lastDiscover = now }
                }
                step(str(R.string.s_afbc1c90))
                runCatching { Graph.notary.info() }
                runCatching { Graph.market.refreshLedger() }
                runCatching { Graph.dist.update() }.onFailure { android.util.Log.w("StayConnect", "dist", it) }
                updateRoles()
                if (com.stayconnect.app.photo.Knowledge.pending(context) > 0) com.stayconnect.app.photo.KnowledgeUploadWorker.start(context)
                step(str(R.string.s_86627bab))
                runCatching { com.stayconnect.app.wifi.SignalRecorder.share() }
                runCatching { com.stayconnect.app.wifi.SignalRecorder.ingest() }
                runCatching { com.stayconnect.app.wifi.SignalRecorder.pruneUnknown() }
                runCatching { Graph.p2pDao.pruneSamples(System.currentTimeMillis() - 30L * 24 * 3600_000) }
                step(str(R.string.s_b74947a5))
                runCatching { repo.migrateToNetworkRecords() }
                // Тяжёлое — в фоновом потоке WorkManager, где есть ограничения по сети, заряду и месту.
                SyncWorker.request(context)
                syncStatus = syncStatusText()
            } finally {
                refreshThrottle.release()
            }
        }
    }

    private fun task(label: String, block: suspend () -> Unit) {
        if (busy != null) return
        busy = label
        DbProgress.begin("task", label)
        viewModelScope.launch {
            try {
                AppLog.i("task", "$label ${str(R.string.log_task_start)}")
                // Работа — вне главного потока (см. inBackground).
                withContext(Dispatchers.IO) { block() }
                AppLog.i("task", "$label ${str(R.string.log_task_done)}")
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                android.util.Log.w("StayConnect", "$label: ${e.javaClass.simpleName}: ${e.message}", e)
                AppLog.e("task", "$label ${str(R.string.log_task_error, e.javaClass.simpleName + ": " + e.message)}")
                say(e.message ?: e.javaClass.simpleName)
            } finally {
                busy = null
                DbProgress.finish("task")
            }
        }
    }

    fun observe(id: Long): Flow<WifiNetwork?> = repo.observe(id)
    suspend fun get(id: Long) = repo.get(id)

    fun save(network: WifiNetwork, onSaved: (Long) -> Unit) {
        viewModelScope.launch {
            val id = withContext(Dispatchers.IO) { repo.saveOwned(network) }
            SyncWorker.request(context)
            onSaved(id)
        }
    }

    fun delete(network: WifiNetwork) {
        viewModelScope.launch {
            withContext(Dispatchers.IO) { repo.delete(network) }
            SyncWorker.request(context)
        }
    }

    /** Результат сканирования QR: Wi-Fi сеть или визитка контакта. Возвращает true, если нужно открыть редактор. */
    fun handleScanned(text: String): Boolean {
        WifiQr.parse(text)?.let {
            pendingImport = it
            return true
        }
        ContactLink.parse(text)?.let { contact ->
            if (contact.signKey == me) {
                say(str(R.string.s_1c62222b))
            } else viewModelScope.launch(Dispatchers.IO) {
                repo.addContact(contact)
                say(str(R.string.s_5d62f935, contact.name))
            }
            return false
        }
        say(str(R.string.s_51f01450))
        return false
    }

    fun analyzePhoto(uri: Uri, onDone: (List<Long>) -> Unit) = task(str(R.string.s_2b79261b)) {
        when (val a = Graph.analyzer.analyze(uri)) {
            is Analysis.Found -> {
                val ids = repo.importFromPhoto(a.networks, a.meta, uri.toString(), RecordSource.PHOTO)
                SyncWorker.request(context)
                say(if (ids.size == 1) str(R.string.s_5a39093f) else str(R.string.s_4cae0127, ids.size))
                withContext(Dispatchers.Main) { onDone(ids) }
            }
            is Analysis.NotLabel -> say(str(R.string.s_e22c5ff7))
        }
    }

    /** Скриншот или снимок с QR-кодом: распознаётся только на телефоне, без OpenRouter. */
    fun importQrImage(uri: Uri, onWifi: () -> Unit) = task(str(R.string.s_b4749f2a)) {
        val text = withContext(Dispatchers.Default) { com.stayconnect.app.photo.QrDecoder.decode(context, uri) }
        when {
            text == null -> say(str(R.string.s_a12c5fbb))
            handleScanned(text) -> withContext(Dispatchers.Main) { onWifi() }
        }
    }

    /**
     * Импорт сетей из CSV-файла (MAC, название, пароль) — в свои сети.
     * Разбор и сохранение идут в фоне, итог — сообщением.
     */
    fun importCsv(uri: Uri) = inBackground("csv-import", str(R.string.csv_importing)) { step ->
        val text = withContext(Dispatchers.IO) { readCsv(uri) }
        if (text.isBlank()) {
            say(str(R.string.csv_empty))
            return@inBackground
        }
        val parsed = CsvImport.parse(text)
        if (parsed.networks.isEmpty()) {
            say(if (parsed.skipped > 0) str(R.string.csv_nothing, parsed.skipped) else str(R.string.csv_empty))
            return@inBackground
        }
        step(str(R.string.csv_saving, parsed.networks.size))
        val stats = repo.importNetworks(parsed.networks)
        AppLog.i(
            "csv",
            "импорт из CSV: в файле " + parsed.networks.size + ", добавлено " + stats.added +
                ", обновлено " + stats.updated + ", пропущено " + parsed.skipped
        )
        var msg = str(R.string.csv_done, stats.added, stats.updated, parsed.skipped)
        if (parsed.problems.isNotEmpty()) msg += " " + str(R.string.csv_problems, parsed.problems.joinToString("; "))
        say(msg)
    }

    /** Читает CSV: UTF-8, UTF-16 или windows-1251; размер ограничен для защиты памяти. */
    private fun readCsv(uri: Uri): String {
        val bytes = context.contentResolver.openInputStream(uri)?.use { input ->
            val limited = java.io.ByteArrayOutputStream()
            val buffer = ByteArray(8192)
            var remaining = 10 * 1024 * 1024
            while (remaining > 0) {
                val read = input.read(buffer, 0, minOf(buffer.size, remaining))
                if (read < 0) break
                if (read == 0) continue
                limited.write(buffer, 0, read)
                remaining -= read
            }
            limited.toByteArray()
        } ?: return ""
        return CsvImport.decodeBytes(bytes)
    }

    /** Текст, присланный из другого приложения: Wi-Fi QR-строка или ключ контакта. */
    fun receiveText(text: String, onWifi: () -> Unit) {
        val t = text.trim()
        if (handleScanned(t)) onWifi()
    }

    /**
     * Изображения, присланные через «Поделиться». Одно — сначала QR (форма для проверки), иначе распознавание фото.
     * Несколько — разбираются в фоне, найденные сети сохраняются сразу.
     */
    fun receiveImages(uris: List<Uri>, onWifi: () -> Unit, onOpen: (Long) -> Unit) {
        if (uris.size == 1) task(str(R.string.s_69ce78a3)) {
            val local = withContext(Dispatchers.IO) { copyShared(uris[0]) } ?: error(str(R.string.s_e37996cc))
            try {
            val text = withContext(Dispatchers.Default) { com.stayconnect.app.photo.QrDecoder.decode(context, local) }
            if (text != null && (com.stayconnect.app.wifi.WifiQr.parse(text) != null || ContactLink.parse(text) != null)) {
                if (handleScanned(text)) withContext(Dispatchers.Main) { onWifi() }
                return@task
            }
            busy = str(R.string.s_2b79261b)
            when (val a = Graph.analyzer.analyze(local)) {
                is Analysis.Found -> {
                    val ids = repo.importFromPhoto(a.networks, a.meta, null, RecordSource.PHOTO)
                    SyncWorker.request(context)
                    say(if (ids.size == 1) str(R.string.s_5a39093f) else str(R.string.s_4cae0127, ids.size))
                    if (ids.size == 1) withContext(Dispatchers.Main) { onOpen(ids.first()) }
                }
                is Analysis.NotLabel -> say(str(R.string.s_36a4d266))
            }
            } finally {
                local.path?.let { java.io.File(it).delete() } // копия только на время распознавания
            }
        } else inBackground("shared-${System.currentTimeMillis()}", str(R.string.s_84d7cc9c)) { step ->
            val local = withContext(Dispatchers.IO) { uris.mapNotNull { copyShared(it) } }
            var found = 0
            for ((i, u) in local.withIndex()) {
                step(str(R.string.s_942b822b, i + 1, local.size, found))
                runCatching { Graph.analyzer.analyze(u) }
                    .onSuccess { a ->
                        if (a is Analysis.Found) {
                            found += repo.importFromPhoto(a.networks, a.meta, null, if (a.via == "QR") RecordSource.QR else RecordSource.PHOTO).size
                        }
                    }
                    .onFailure { android.util.Log.w("StayConnect", "shared image: ${it.message}", it) }
                u.path?.let { java.io.File(it).delete() }
            }
            if (found > 0) SyncWorker.request(context)
            say(str(R.string.s_ef1debe4, local.size, found))
        }
    }

    /** Права на присланный файл временные — копируем к себе. */
    private fun copyShared(uri: Uri): Uri? = runCatching {
        val file = java.io.File(context.filesDir, "photos/shared-${java.util.UUID.randomUUID()}.img").apply { parentFile?.mkdirs() }
        context.contentResolver.openInputStream(uri)!!.use { input -> file.outputStream().use { input.copyTo(it) } }
        Uri.fromFile(file)
    }.onFailure { android.util.Log.w("StayConnect", "copy shared: ${it.message}", it) }.getOrNull()

    fun addContact(contact: Contact) = viewModelScope.launch(Dispatchers.IO) { repo.addContact(contact) }
    fun deleteContact(contact: Contact) = viewModelScope.launch(Dispatchers.IO) { repo.deleteContact(contact) }

    // --- Доступ ---

    suspend fun grants(network: WifiNetwork): List<GrantInfo> = Graph.sync.grants(network)
    suspend fun grant(network: WifiNetwork, contact: Contact) = Graph.sync.grant(network, contact)
    suspend fun revoke(network: WifiNetwork, recipient: String) = Graph.sync.revoke(network, recipient)

    // --- Синхронизация и настройки ---

    var syncStatus by mutableStateOf(syncStatusText())
        private set

    private fun syncStatusText(): String = when {
        settings.lastSyncError != null -> str(R.string.s_58c7eccd, settings.lastSyncError)
        settings.lastSyncAt == 0L -> str(R.string.s_19aec6b9)
        else -> str(R.string.s_e771b42c) + android.text.format.DateUtils.getRelativeTimeSpanString(settings.lastSyncAt)
    }

    fun syncNow() = inBackground("sync", str(R.string.s_b74947a5)) {
        Graph.sync.syncNow()
        syncStatus = syncStatusText()
        settings.lastSyncError?.let { say(it) } ?: say(str(R.string.s_34e1413d))
    }

    fun saveProfile(name: String) {
        settings.displayName = name
        say(str(R.string.s_54a59b19))
    }

    // --- WiGLE ---

    fun locate(network: WifiNetwork) = inBackground("wigle-${network.id}", str(R.string.s_06556ffb, network.ssid)) {
        val hit = Graph.wigle.locate(network)
        if (hit == null) {
            say(str(R.string.s_c79ba54a) + if (network.bssid.isBlank()) str(R.string.s_f7aad1bd) else "")
        } else {
            repo.setLocation(network, hit.trilat!!, hit.trilong!!, LocationSource.WIGLE)
            SyncWorker.request(context)
            say(str(R.string.s_d4ee9469))
        }
    }

    fun locateAll() = inBackground("wigle-all", str(R.string.s_9801bc9f)) { step ->
        val todo = withContext(Dispatchers.IO) { Graph.db.networks().ownedWithoutLocation(me) }
        var found = 0
        for ((i, n) in todo.withIndex()) {
            step(str(R.string.s_36afd642, i + 1, todo.size, found))
            Graph.wigle.locate(n)?.let {
                repo.setLocation(n, it.trilat!!, it.trilong!!, LocationSource.WIGLE)
                found++
            }
            delay(1500) // бережём лимит запросов WiGLE
        }
        if (found > 0) SyncWorker.request(context)
        say(str(R.string.s_b731eb64, found, todo.size))
    }

    suspend fun wigleUploadCount(): Int = Graph.db.networks().wigleUploadCandidates(me).size

    fun uploadToWigle() = inBackground("wigle-upload", str(R.string.s_de9e18e9)) {
        val list = Graph.db.networks().wigleUploadCandidates(me)
        if (list.isEmpty()) {
            say(str(R.string.s_aaede173))
            return@inBackground
        }
        val msg = Graph.wigle.upload(list)
        Graph.db.networks().markWigleUploaded(list.map { it.id }, System.currentTimeMillis())
        say(str(R.string.s_0afc3b2c, msg, list.size))
    }

    // --- Библиотека снимков ---

    val jobCounts: StateFlow<List<StatusCount>> = Graph.db.photoJobs().observeCounts()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), emptyList())

    val libraryRunning: StateFlow<Boolean> = WorkManager.getInstance(app)
        .getWorkInfosForUniqueWorkFlow(LibraryWorker.NAME)
        .map { infos -> infos.any { it.state == WorkInfo.State.RUNNING || it.state == WorkInfo.State.ENQUEUED } }
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), false)

    val libraryStopReason: String? get() = settings.libraryStopReason

    fun processAlbums(bucketIds: Set<String>) = task(str(R.string.s_572b1eb6)) {
        val jobs = withContext(Dispatchers.IO) { Gallery.jobsFor(context, bucketIds) }
        val added = Graph.db.photoJobs().insertNew(jobs).count { it != -1L }
        LibraryWorker.start(context)
        say(str(R.string.s_e6185407, added))
    }

    fun resumeLibrary() = LibraryWorker.start(context)
    fun stopLibrary() = LibraryWorker.stop(context)
    fun retryFailed() = viewModelScope.launch(Dispatchers.IO) {
        Graph.db.photoJobs().retryFailed()
        LibraryWorker.start(context)
    }

    // --- Распределённая сеть, баллы ---

    val catalog: StateFlow<List<CatalogEntity>> = Graph.p2pDao.observeCatalog()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), emptyList())
    val ledger: StateFlow<LedgerState?> = Graph.market.ledger
    val nodeStatus = YggNode.status
    val alivePeers: StateFlow<Int> = Graph.p2pDao.observeAlive(System.currentTimeMillis() - 2 * 3600_000L)
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), 0)
    val meHex: String get() = Graph.identity.signPub.toHex()
    val deviceRegistered: Boolean get() = Graph.notary.registered
    val notaryInfo get() = Graph.notary.cachedInfo()

    /** Проверка не подключилась: спросить пользователя, неверны ли данные. */
    var pendingFailedCheck by mutableStateOf<Pair<String, Long>?>(null)

    init {
        // Переигровка журнала — на тяжёлом потоке: она линейна по числу записей.
        viewModelScope.launch(Dispatchers.IO) { runCatching { Graph.market.loadLocalLedger() } }
        // Копии присланных изображений от версии 3.10 больше не храним.
        viewModelScope.launch(Dispatchers.IO) {
            java.io.File(context.filesDir, "photos").listFiles { f -> f.name.startsWith("shared-") }?.forEach { it.delete() }
            com.stayconnect.app.photo.Knowledge.queueDir(context)
        }
    }

    val publishedAll = Graph.p2pDao.observeAllPublished()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), emptyList())

    fun observeCatalogEntry(id: String) = Graph.p2pDao.observeCatalog(id)
    fun observePublished(uuid: String) = Graph.p2pDao.observePublished(uuid)
    suspend fun localNetworkFor(recordId: String): WifiNetwork? =
        Graph.db.networks().getByUuid(uuidFromBytes(recordId.hexToBytes()))?.takeIf { !it.deleted }

    /** Та же сеть, но потоком: следить за её появлением. */
    fun observeLocalNetwork(recordId: String): Flow<WifiNetwork?> =
        repo.observeByUuid(uuidFromBytes(recordId.hexToBytes()))

    fun crawlNow() = inBackground("crawl", str(R.string.s_0055b52c)) {
        val r = Graph.crawler.crawl()
        say(str(R.string.s_a3aa5f71, r))
    }

    fun connectPeer(endpoint: String) = inBackground("connect-peer", str(R.string.p2p_peer_connecting)) {
        val peer = Graph.crawler.addPeer(endpoint)
        val result = Graph.crawler.crawl()
        say(str(R.string.p2p_peer_connected, com.stayconnect.app.p2p.yggText(peer.ygg), result.reachable))
    }

    fun registerDevice() = inBackground("register", str(R.string.s_0ad1cc13)) {
        Graph.notary.register()
        runCatching { Graph.market.refreshLedger() }
        say(str(R.string.s_61f8c0e4))
    }

    fun refreshLedger() = inBackground("ledger", str(R.string.s_8fe37a02)) { Graph.market.refreshLedger() }

    fun setNodePersistent(on: Boolean) = NodeService.setEnabled(context, on)

    val notaryOn: Boolean get() = Graph.settings.notaryEnabled

    val election = com.stayconnect.app.p2p.Election.status
    val selfHostedNotary = Graph.selfHostedNotary

    /**
     * Участвовать в выборах нотариуса. Узел рассылает пульс и голосует; движок нотариуса запускается,
     * только если этот узел изберут (Election.updateRole).
     */
    fun setNotary(on: Boolean) = inBackground("notary", str(R.string.notary_starting)) {
        Graph.settings.notaryEnabled = on
        if (on) {
            if (!Graph.settings.nodePersistent) NodeService.setEnabled(context, true)
            var waited = 0
            while (YggNode.address == null && waited < 30_000) { delay(300); waited += 300 }
            if (YggNode.address == null) throw IllegalStateException(str(R.string.notary_not_ready))
            com.stayconnect.app.p2p.Election.start(context)
            say(str(R.string.notary_started))
        } else {
            com.stayconnect.app.p2p.Election.stop()
            Graph.stopNotaryEngine()
            say(str(R.string.notary_stopped))
        }
    }

    fun useRemoteNotary() = inBackground("remote-notary", str(R.string.notary_remote_switching)) {
        Graph.settings.notaryEnabled = false
        com.stayconnect.app.p2p.Election.stop()
        Graph.stopNotaryEngine()
        Graph.settings.notaryKey = null
        Graph.settings.notaryInfoHex = null
        Graph.servers.discover(force = true)
        Graph.servers.chooseActiveIfNeeded()
        Graph.notary.info()
        Graph.market.refreshLedger()
        if (!Graph.settings.selfHostedNotary && !Graph.settings.nodePersistent) {
            NodeService.setEnabled(context, false)
        }
        say(
            str(
                if (Graph.settings.selfHostedNotary) R.string.notary_remote_unavailable
                else R.string.notary_remote_selected
            )
        )
    }

    fun publish(network: WifiNetwork, price: Int) = inBackground("publish-${network.uuid}", str(R.string.s_01633b37, network.ssid)) {
        val r = Graph.market.publish(network, price)
        say(
            if (r.onlyServer) str(R.string.s_a041b76a, r.guardians, r.threshold)
            else str(R.string.s_d398344b, r.guardians, r.threshold)
        )
    }

    // --- Администратор ---

    // --- Замеры сигнала и сети рядом ---

    /**
     * Зоны покрытия для карты: сводка по точкам доступа, а не сами замеры —
     * замеров бывают миллионы, в память они не влезают.
     */
    val sampleZones: StateFlow<List<com.stayconnect.app.p2p.SampleZone>> =
        Graph.p2pDao.observeSampleZones(System.currentTimeMillis() - 3L * 24 * 3600_000)
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), emptyList())

    /** Шаг замеров: пока приложение на экране, раз в 30 секунд. Тихо, без строки сверху. */
    fun signalTick() {
        // Экономный режим на низком заряде: Wi-Fi не будим.
        if (com.stayconnect.app.Battery.shouldSkipHeavy(context)) return
        viewModelScope.launch(Dispatchers.IO) {
            runCatching { com.stayconnect.app.wifi.SignalRecorder.tick(context) }
                .onFailure { android.util.Log.w("StayConnect", "signal", it) }
        }
    }

    /** Фоновые настройки: интервал обновления, интервал замеров, экономный режим. */
    fun setBackgroundInterval(min: Int) {
        settings.backgroundIntervalMin = min
        SyncWorker.schedulePeriodic(context)
        AppLog.i("bg", "интервал фонового обновления: " + min + " мин")
    }

    fun setSignalInterval(sec: Int) {
        settings.signalIntervalSec = sec
        AppLog.i("bg", "интервал замеров сигнала: " + sec + " с")
    }

    fun setBatterySaver(on: Boolean) {
        settings.batterySaver = on
        AppLog.i("bg", "экономный режим: " + if (on) "включён" else "выключен")
    }

    /** Я админ: мой ключ в распределённом списке (журнал или список нотариуса) либо есть ключ группы. */
    private fun computeAdmin() = Graph.dist.keys.isAdmin || Graph.notary.cachedInfo()?.admins?.contains(meHex) == true
    var isAdmin by mutableStateOf(Graph.dist.keys.isAdmin)
        private set
    var isReader by mutableStateOf(Graph.dist.keys.isReader)
        private set
    var canCreateGroup by mutableStateOf(false)
        private set
    var isMember by mutableStateOf(Graph.dist.isMember)
        private set

    private fun updateRoles() {
        isAdmin = computeAdmin()
        isReader = Graph.dist.keys.isReader
        canCreateGroup = Graph.dist.canCreateGroup
        isMember = Graph.dist.isMember
        if (!isMember && Graph.dist.state != null) viewModelScope.launch(Dispatchers.IO) { dropCatalogPasswords() }
    }

    /** Без обычного доступа пароли из каталога не хранятся: свои сети и выданные контактами остаются. */
    private suspend fun dropCatalogPasswords() {
        val catalogIds = Graph.p2pDao.catalogAll().map { com.stayconnect.app.p2p.uuidFromBytes(it.id.hexToBytes()) }.toSet()
        val granted = Graph.p2pDao.keysIn().filter { it.active }.map { it.recordId }.toSet()
        for (n in Graph.db.networks().allActive()) {
            if (n.owner != me && n.uuid in catalogIds && n.uuid !in granted) Graph.db.networks().hardDelete(n.id)
        }
        settings.pendingUses = emptyMap()
    }

    var simpleMode by mutableStateOf(settings.simpleMode)
        private set

    /** Сменить язык: "" — системный, "en", "ru". Активность пересоздаётся. */
    fun changeLanguage(tag: String, activity: android.app.Activity?) {
        settings.language = tag
        com.stayconnect.app.Lang.init(Graph.app)
        activity?.recreate()
    }

    fun changeSimpleMode(on: Boolean) {
        settings.simpleMode = on
        simpleMode = on
    }

    /** Последнее сканирование Wi-Fi: каталог без полного доступа показывает только эти сети. */
    val lastScan = com.stayconnect.app.wifi.SignalRecorder.lastScan

    fun buyFullCatalog() = inBackground("member-buy", str(R.string.s_f02d197b)) {
        Graph.dist.buyMembership()
        updateRoles()
        say(if (isMember) str(R.string.s_8ed5aea6) else str(R.string.s_47de0383))
    }

    /** Подарить обычный доступ другому участнику: 100 баллов списываются с вас. */
    fun buyAccessFor(targetHex: String) = inBackground("member-gift-$targetHex", str(R.string.s_2f048add)) {
        Graph.dist.buyMembership(targetHex)
        updateRoles()
        say(str(R.string.s_2f5424d1, targetHex.take(8)))
    }

    fun memberSet(targetHex: String, add: Boolean) =
        inBackground("member-$targetHex", if (add) str(R.string.s_98593e8d) else str(R.string.s_5d68c64a)) {
            Graph.dist.setMember(targetHex, add)
            updateRoles()
            say(if (add) str(R.string.s_cfdf5cbb, targetHex.take(8)) else str(R.string.s_f474856d, targetHex.take(8)))
        }

    /** С полным доступом пароль любой сети каталога открывается бесплатно; автору — баллы, когда к ней подключатся. */
    fun getPassword(recordId: String, onDone: (Long) -> Unit) = task(str(R.string.s_5b14bced)) {
        val acquired = Graph.market.acquire(recordId, verify = false, nearby = true)
        val uuid = com.stayconnect.app.p2p.uuidFromBytes(recordId.hexToBytes())
        settings.pendingUses = settings.pendingUses + (uuid to acquired.receiptSeq)
        say(str(R.string.s_0e534867))
        withContext(Dispatchers.Main) { onDone(acquired.networkId) }
    }

    /** Подключиться к своей сети, найденной рядом: пароль берём из базы. */
    fun connectLocal(id: Long) = task(str(R.string.connect_busy)) {
        val n = withContext(Dispatchers.IO) { repo.get(id) } ?: return@task
        withContext(Dispatchers.IO) { com.stayconnect.app.wifi.WifiTools.connect(context, n)?.let { say(it) } }
    }

    /** Подключиться к каталожной сети с доступом: получить её известный пароль и подставить в системный диалог Wi-Fi. */
    fun connectNearby(recordId: String) = task(str(R.string.connect_busy)) {
        val acquired = Graph.market.acquire(recordId, verify = false, nearby = true)
        val uuid = com.stayconnect.app.p2p.uuidFromBytes(recordId.hexToBytes())
        settings.pendingUses = settings.pendingUses + (uuid to acquired.receiptSeq)
        val net = withContext(Dispatchers.IO) { Graph.db.networks().getByUuid(uuid) } ?: return@task
        com.stayconnect.app.wifi.WifiTools.connect(context, net)?.let { say(it) }
    }

    fun createAdminGroup() = inBackground("admin-group", str(R.string.s_991cda3a)) {
        Graph.dist.createGroup()
        updateRoles()
        say(if (isAdmin) str(R.string.s_dc9c284c) else str(R.string.s_0f7feba7))
    }

    fun adminGrant(toHex: String, amount: Long, memo: String) = inBackground("grant-$toHex", str(R.string.s_0133e139, amount)) {
        Graph.dist.grant(toHex, amount, memo)
        say(str(R.string.s_6e315ebb, amount, toHex.take(8)))
    }

    fun adminSet(targetHex: String, add: Boolean) =
        inBackground("admin-$targetHex", if (add) str(R.string.s_fd3707e5) else str(R.string.s_6c44f09e)) {
            // Распределённый список ключей: админа назначает админ, снимает — только себя (проверяет нотариус).
            if (add) Graph.dist.addAdmin(targetHex) else Graph.dist.leaveAdmin()
            updateRoles()
            say(if (add) str(R.string.s_de2a1891, targetHex.take(8)) else str(R.string.s_12fc30ea, targetHex.take(8)))
        }

    fun readerSet(targetHex: String, add: Boolean) =
        inBackground("reader-$targetHex", if (add) str(R.string.s_9fef495d) else str(R.string.s_8075110e)) {
            val cur = Graph.dist.readers
            Graph.dist.setReaders(if (add) cur + targetHex else cur - targetHex)
            updateRoles()
            say(if (add) str(R.string.s_ced36770, targetHex.take(8)) else str(R.string.s_917a8a9c, targetHex.take(8)))
        }

    fun setNotaryNodes(nodes: List<com.stayconnect.app.p2p.DistTx.NotaryNode>) = inBackground("notary-nodes", str(R.string.s_f36cf6dd)) {
        Graph.dist.setNotaryNodes(nodes)
        say(str(R.string.s_bc2aa626, nodes.size))
    }

    suspend fun nodeSelf(url: String) = Graph.dist.nodeSelf(com.stayconnect.app.p2p.ServerRegistry.normalizeUrl(url))

    /**
     * Пароль сети из каталога не подходит. Телефон сам проверяет подключением: старый пароль не работает — жалоба в журнал.
     * Если указан новый пароль и с ним подключение удалось — он публикуется вашей записью и заменяет нерабочую
     * (сразу, если запись уже снята; иначе — когда новый пароль подтвердит кто-то другой).
     */
    fun fixPassword(network: WifiNetwork, newPassword: String, onDone: (Long) -> Unit) = task(str(R.string.s_9c20e38c)) {
        val recordId = com.stayconnect.app.p2p.uuidBytes(network.uuid)
        val rid = recordId.toHex()
        val old = ledger.value?.market?.get(rid) ?: error(str(R.string.s_de3ac907))
        when (WifiVerifier.test(context, network)) {
            WifiVerifier.Result.CONNECTED -> { say(str(R.string.s_eb785c3c)); return@task }
            WifiVerifier.Result.UNSUPPORTED -> { say(str(R.string.s_b70f11ce)); return@task }
            WifiVerifier.Result.FAILED -> Unit
        }
        runCatching { Graph.notary.submit(com.stayconnect.app.p2p.TxType.REPORT, com.stayconnect.app.p2p.TxBody.report(recordId, Graph.notary.newNonce())) }
            .onFailure { if (it.message?.contains("already reported") != true) throw it }
        if (newPassword.isBlank()) {
            runCatching { Graph.market.refreshLedger() }
            say(str(R.string.s_55fc6a09))
            return@task
        }
        busy = str(R.string.s_1847b016)
        val candidate = network.copy(password = newPassword)
        if (WifiVerifier.test(context, candidate) != WifiVerifier.Result.CONNECTED) error(str(R.string.s_506b2e26))
        busy = str(R.string.s_3ad77979)
        val id = repo.saveOwned(
            network.copy(id = 0, uuid = java.util.UUID.randomUUID().toString(), owner = "", password = newPassword, dataKey = null,
                note = network.note, remoteSeq = 0, wigleUploadedAt = null)
        )
        val mine = repo.get(id) ?: error(str(R.string.s_0cf874af))
        Graph.market.publish(mine, com.stayconnect.app.ui.networkPrice())
        Graph.notary.submit(com.stayconnect.app.p2p.TxType.REPLACE,
            com.stayconnect.app.p2p.TxBody.replace(recordId, com.stayconnect.app.p2p.uuidBytes(mine.uuid), Graph.notary.newNonce()))
        Graph.db.networks().hardDelete(network.id) // старая копия с нерабочим паролем больше не нужна
        runCatching { Graph.market.refreshLedger() }
        say(str(R.string.s_b076d31a))
        withContext(Dispatchers.Main) { onDone(id) }
    }

    /** Быстрая публикация: несколько сетей по одной цене, по очереди, в фоне. */
    fun publishMany(list: List<WifiNetwork>, price: Int) = inBackground("publish-many", str(R.string.s_25dc5ce5, list.size)) { step ->
        var ok = 0
        val failed = mutableListOf<String>()
        YggNode.use(context) {
            step(str(R.string.s_a461be86))
            Graph.notary.register()
            for ((i, n) in list.withIndex()) {
                step(str(R.string.s_e7371d17, i + 1, list.size, n.ssid))
                runCatching { Graph.market.publish(n, price, finish = false) }
                    .onSuccess { ok++ }
                    .onFailure {
                        android.util.Log.w("StayConnect", "publish ${n.ssid}: ${it.message}", it)
                        failed += it.message ?: it.javaClass.simpleName
                    }
                // Первые три подряд не прошли — дальше, скорее всего, то же самое (нет хранителей, нет сервера).
                if (ok == 0 && failed.size >= 3) break
            }
            if (ok > 0) {
                step(str(R.string.s_4a58ad33))
                runCatching { Graph.market.replicate() }
                runCatching { Graph.market.refreshLedger() }
            }
        }
        say(
            when {
                failed.isEmpty() -> str(R.string.s_09339ca9, ok, price)
                ok == 0 -> str(R.string.s_bed2634f, failed.first())
                else -> str(R.string.s_94bf025e, ok, failed.size, failed.first())
            }
        )
    }

    fun verify(recordId: String) = task(str(R.string.s_8378e09e)) {
        val acquired = Graph.market.acquire(recordId, verify = true)
        val n = repo.get(acquired.networkId) ?: error(str(R.string.s_0cf874af))
        busy = str(R.string.s_247197b9, n.ssid)
        when (WifiVerifier.test(context, n)) {
            WifiVerifier.Result.CONNECTED -> {
                Graph.market.confirm(recordId, acquired.receiptSeq, ok = true)
                say(str(R.string.s_b94b0bc6, notaryInfo?.confirmReward ?: ""))
            }
            WifiVerifier.Result.FAILED -> pendingFailedCheck = recordId to acquired.receiptSeq
            WifiVerifier.Result.UNSUPPORTED -> say(str(R.string.s_b70f11ce))
        }
    }

    fun reportCheckFailed(recordId: String, ticketSeq: Long) = task(str(R.string.s_ce23cc9f)) {
        pendingFailedCheck = null
        Graph.market.confirm(recordId, ticketSeq, ok = false)
        localNetworkFor(recordId)?.let { Graph.db.networks().hardDelete(it.id) }
        say(str(R.string.s_cd484f79))
    }

    fun buy(recordId: String, onDone: (Long) -> Unit) = task(str(R.string.s_d78c152f)) {
        val acquired = Graph.market.acquire(recordId, verify = false)
        say(str(R.string.s_0e534867))
        withContext(Dispatchers.Main) { onDone(acquired.networkId) }
    }

    fun reportBroken(recordId: String) = task(str(R.string.s_fc9d9963)) {
        val seq = ledger.value?.purchases?.get(recordId to meHex) ?: error(str(R.string.s_adb5875a))
        val n = localNetworkFor(recordId) ?: error(str(R.string.s_10eb4411))
        busy = str(R.string.s_247197b9, n.ssid)
        when (WifiVerifier.test(context, n)) {
            WifiVerifier.Result.CONNECTED -> say(str(R.string.s_aa247599))
            WifiVerifier.Result.FAILED -> {
                Graph.market.refund(seq)
                say(str(R.string.s_25b43dfc))
            }
            WifiVerifier.Result.UNSUPPORTED -> say(str(R.string.s_b70f11ce))
        }
    }

    // --- OpenRouter ---

    var models by mutableStateOf<List<com.stayconnect.app.net.OrModel>?>(null)
        private set
    var modelsError by mutableStateOf<String?>(null)
        private set

    fun loadModels(force: Boolean = false) {
        if (!force && models != null) return
        if (force) models = null
        modelsError = null
        viewModelScope.launch {
            runCatching { Graph.openRouter.models(force) }
                .onSuccess { models = it }
                .onFailure { modelsError = it.message ?: it.javaClass.simpleName }
        }
    }

    fun checkOpenRouterKey(key: String) = task(str(R.string.s_b69bbb6c)) {
        val info = Graph.openRouter.keyInfo(key)
        val rest = info.remaining?.let { str(R.string.s_eb091a5c) + String.format(java.util.Locale.US, "%.2f", it) } ?: str(R.string.s_8af62082)
        say(str(R.string.s_29c6cc43) + String.format(java.util.Locale.US, "%.2f", info.usage) + rest)
    }

    // --- Серверы ---

    val serverList: StateFlow<List<com.stayconnect.app.p2p.ServerEntity>> = Graph.servers.observe()
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5_000), emptyList())
    val activeNotary: String? get() = settings.notaryKey

    fun discoverServers() = inBackground("discover", str(R.string.s_496a9111)) {
        // Ручной поиск — проверяем и те серверы, что недавно не ответили.
        val n = Graph.servers.discover(force = true)
        lastDiscover = System.currentTimeMillis()
        syncStatus = syncStatusText()
        runCatching { Graph.market.refreshLedger() }
        say(str(R.string.s_7c88e361, n))
    }

    fun addServer(url: String) = inBackground("server-$url", str(R.string.s_b5d61a9f)) {
        val s = Graph.servers.add(url)
        Graph.servers.chooseActiveIfNeeded()
        say(if (s.online) str(R.string.s_26a5a017, s.rttMs) else str(R.string.s_415b5f9f))
    }

    fun removeServer(url: String) = viewModelScope.launch(Dispatchers.IO) { Graph.servers.remove(url) }
    fun setServerEnabled(url: String, on: Boolean) = viewModelScope.launch(Dispatchers.IO) { Graph.servers.setEnabled(url, on) }

}
