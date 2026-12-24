package com.stayconnect.app.p2p

import com.stayconnect.app.R
import com.stayconnect.app.str

import android.content.Context
import android.util.Log
import com.stayconnect.app.AppLog
import com.stayconnect.app.Graph
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.File
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

/**
 * Узел Yggdrasil (yggdrasil-lite tcp_node) как дочерний процесс.
 * Исходящие соединения — через локальный connect API узла, входящие с оверлейного порта 7700 — на StorageServer.
 * Узел работает, пока он кому-то нужен (acquire/release) или включён постоянный режим.
 */
object YggNode {
    const val STORE_PORT = 7700
    const val CONNECT_API_PORT = 17711
    private const val TAG = "YggNode"
    private const val PEERS_URL = "https://publicpeers.neilalexander.dev/publicnodes.json"

    /** [transit] — режим узла: null — неизвестно, false — лист (только подключение). */
    data class Status(
        val running: Boolean = false,
        val address: String? = null,
        val peersUp: Int = 0,
        val bestPeerRttMs: Int? = null,
        val globalRoot: String? = null,
        val rootRttMs: Int? = null,
        val globalPeers: Int = 0,
        val foreignPeers: Int = 0,
        val unknownPeers: Int = 0,
        val error: String? = null,
        val transit: Boolean? = null,
    )

    private val _status = MutableStateFlow(Status())
    val status: StateFlow<Status> = _status

    // Обработчик на всякий случай: сбой фоновой задачи узла не должен ронять приложение.
    private val scope = CoroutineScope(
        SupervisorJob() + Dispatchers.IO + kotlinx.coroutines.CoroutineExceptionHandler { _, e -> Log.w(TAG, "node task failed", e) }
    )
    private val lock = Mutex()
    private var process: Process? = null
    private var users = 0
    private var stopJob: Job? = null
    private var lastPeerSummary: String? = null
    private var lastQualitySummary: String? = null
    private val lastLoggedPeerRtt = ConcurrentHashMap<String, String>()
    private var readyLogged = false
    private var lastReadinessFailureLog = 0L
    @Volatile var persistent = false
    @Volatile var notary = false

    val address: String? get() = _status.value.address
    val log = ArrayDeque<String>()

    suspend fun acquire(context: Context): Boolean {
        lock.withLock {
            users++
            stopJob?.cancel()
            try {
                if (process?.isAlive != true) start(context.applicationContext)
            } catch (e: Exception) {
                users = (users - 1).coerceAtLeast(0)
                throw e
            }
        }
        // Проверка локального connect API использует сокет: только не в главном потоке.
        return withContext(Dispatchers.IO) { awaitReady() }
    }

    suspend fun release() = lock.withLock {
        users = (users - 1).coerceAtLeast(0)
        if (users == 0 && !persistent) {
            stopJob?.cancel()
            stopJob = scope.launch {
                delay(30_000)
                lock.withLock { if (users == 0 && !persistent) stopLocked() }
            }
        }
    }

    suspend fun <T> use(context: Context, block: suspend () -> T): T {
        if (!acquire(context)) {
            release()
            throw IllegalStateException(status.value.error ?: str(R.string.s_68490bde))
        }
        try {
            return block()
        } finally {
            release()
        }
    }

    suspend fun setPersistent(context: Context, on: Boolean): Boolean {
        persistent = on
        return if (on) {
            acquire(context).also { release() }
        } else {
            lock.withLock { if (users == 0) stopLocked() }
            true
        }
    }

    suspend fun restart(context: Context): Boolean {
        val restarted = lock.withLock {
            val oldProcess = process
            if (oldProcess?.isAlive != true) return@withLock false
            stopLocked()
            start(context.applicationContext)
            true
        }
        return !restarted || awaitReady()
    }

    private suspend fun start(context: Context) = withContext(Dispatchers.IO) {
        val exe = File(context.applicationInfo.nativeLibraryDir, "libyggnode.so")
        if (!exe.canExecute()) {
            _status.value = Status(error = str(R.string.s_75097640))
            AppLog.e(TAG, "tcp_node executable is missing or not executable: ${exe.absolutePath}")
            return@withContext
        }
        val settings = Graph.settings
        val publicPeers = if (settings.yggUsePublicPeers) ensurePeers(context) else null
        val customPeers = parseYggPeerUris(settings.yggManualPeers)
        val peers = buildPeerFile(context, publicPeers, customPeers)
        AppLog.i(
            "ygg",
            "starting node: publicPeers=${settings.yggUsePublicPeers}, manualPeers=${customPeers.size}, target=${settings.yggTargetPeers}",
        )
        val key = File(context.filesDir, "ygg.key")
        val cmd = mutableListOf(
            exe.absolutePath, "--key", key.absolutePath,
            "--connect-api", "127.0.0.1:$CONNECT_API_PORT", "--forward", "$STORE_PORT", "--open", "$STORE_PORT",
            "--target", settings.yggTargetPeers.toString(),
            "--peer-timeout", settings.yggPeerTimeoutSeconds.toString(),
            "--quality-interval", settings.yggQualityIntervalSeconds.toString(),
        )
        if (!settings.yggUsePublicPeers) cmd += "--no-public"
        if (settings.yggRespondToPings) cmd += "--ping-replies"
        if (peers != null) cmd += listOf("--peers", peers.absolutePath)
        StorageServer.start(context)
        val p = try {
            ProcessBuilder(cmd).directory(context.filesDir).redirectErrorStream(true).start()
        } catch (e: java.io.IOException) {
            StorageServer.stop()
            _status.value = Status(error = e.message ?: "tcp_node failed to start")
            AppLog.e(TAG, "tcp_node failed to start: ${e.message}")
            throw e
        }
        process = p
        _status.value = Status(running = true)
        lastPeerSummary = null
        lastQualitySummary = null
        lastLoggedPeerRtt.clear()
        readyLogged = false
        lastReadinessFailureLog = 0L
        AppLog.i(TAG, "tcp_node started; connect API=$CONNECT_API_PORT, storage=$STORE_PORT")
        scope.launch { readOutput(p) }
    }

    private val peersLine = Regex("""^peers: (\d+)\s+sockets:\s*(\d+)\s+candidates:\s*(\d+)""")
    private val qualityLine = Regex("""^quality: global root ([^|]+) \| global (\d+) \| other root (\d+) \| unknown (\d+) \| root rtt (.+)$""")
    private val outboundPeerLine = Regex("""^\s*out \S+\s+key=([0-9a-f]+)\.\. addr=(\S+) rtt=(\?|\d+ ms) up=\d+s$""")

    private fun readOutput(p: Process) {
        // При остановке узла поток вывода закрывается и чтение бросает IOException — это штатно,
        // но непойманное исключение в корутине роняет всё приложение.
        try {
            readLines(p)
        } catch (e: java.io.IOException) {
            Log.i(TAG, "tcp_node output closed: ${e.message}")
            AppLog.d(TAG, "tcp_node output closed: ${e.message}")
        }
        val code = runCatching { p.waitFor() }.getOrDefault(-1)
        Log.i(TAG, "tcp_node exited with $code")
        AppLog.i(TAG, "tcp_node exited with code $code")
        if (process === p) {
            process = null
            _status.value = Status(error = if (code == 0) null else str(R.string.s_9a08b7c6, code))
        }
    }

    private fun readLines(p: Process) {
        p.inputStream.bufferedReader().forEachLine { line ->
            synchronized(log) {
                log.addLast(line)
                while (log.size > 200) log.removeFirst()
            }
            if (line.startsWith("device address:")) {
                val address = line.substringAfter(':').trim()
                if (_status.value.address != address) {
                    _status.value = _status.value.copy(address = address)
                    AppLog.i(TAG, "overlay address ready: $address")
                }
            }
            if (line == "connect API: invalid dynamic connect request") {
                AppLog.d(TAG, "connect API rejected the non-Ygg health-check destination as expected")
            } else if (line.startsWith("connect API:")) {
                AppLog.i(TAG, line)
            }
            // Режим узла: транзит выключен — узел только подключается и отдаёт своё.
            if (line.startsWith("transit:")) {
                val on = line.substringAfter(':').trim().startsWith("on")
                if (_status.value.transit != on) {
                    _status.value = _status.value.copy(transit = on)
                    AppLog.i(TAG, if (on) "transit forwarding enabled" else "transit forwarding disabled")
                }
            }
            // Периодическая сводка tcp_node: «peers: N  sockets: M  candidates: K».
            peersLine.find(line)?.let {
                val summary = "peers=${it.groupValues[1]}, sockets=${it.groupValues[2]}, candidates=${it.groupValues[3]}"
                _status.value = _status.value.copy(
                    peersUp = it.groupValues[1].toInt(),
                    bestPeerRttMs = if (it.groupValues[1] == "0") null else _status.value.bestPeerRttMs,
                )
                if (lastPeerSummary != summary) {
                    lastPeerSummary = summary
                    AppLog.i(TAG, "network status: $summary")
                }
            }
            qualityLine.find(line)?.let {
                val root = it.groupValues[1].trim().takeUnless { value -> value == "none" }
                val rootRtt = it.groupValues[5].removeSuffix(" ms").toIntOrNull()
                _status.value = _status.value.copy(
                    globalRoot = root,
                    rootRttMs = rootRtt,
                    globalPeers = it.groupValues[2].toInt(),
                    foreignPeers = it.groupValues[3].toInt(),
                    unknownPeers = it.groupValues[4].toInt(),
                )
                if (lastQualitySummary != line) {
                    lastQualitySummary = line
                    AppLog.i(TAG, line)
                }
            }
            outboundPeerLine.find(line)?.let {
                val peer = "${it.groupValues[1]}@${it.groupValues[2]}"
                val rttText = it.groupValues[3]
                val rtt = rttText.removeSuffix(" ms").toIntOrNull()
                if (rtt != null) {
                    val best = _status.value.bestPeerRttMs
                    _status.value = _status.value.copy(bestPeerRttMs = best?.coerceAtMost(rtt) ?: rtt)
                }
                if (lastLoggedPeerRtt[peer] != rttText) {
                    lastLoggedPeerRtt[peer] = rttText
                    AppLog.i(TAG, "peer $peer RTT: $rttText")
                }
            }
            if (line.contains("error", ignoreCase = true) || line.contains("failed", ignoreCase = true)) {
                AppLog.w(TAG, line.take(240))
            }
        }
    }

    /** Готов, когда известен overlay-адрес и отвечает локальный connect API. */
    private suspend fun awaitReady(): Boolean {
        val ready = withTimeoutOrNull(30_000) {
            while (true) {
                if (process?.isAlive != true) return@withTimeoutOrNull false
                if (address != null && connectApiFailure() == null) return@withTimeoutOrNull true
                delay(300)
            }
            @Suppress("UNREACHABLE_CODE") false
        } ?: false
        if (ready && !readyLogged) {
            readyLogged = true
            AppLog.i(
                TAG,
                "local connect API ready; StorageServer=127.0.0.1:$STORE_PORT; peers currently=${status.value.peersUp}",
            )
        } else if (!ready && System.currentTimeMillis() - lastReadinessFailureLog >= 30_000) {
            lastReadinessFailureLog = System.currentTimeMillis()
            val apiFailure = if (address == null) "Ygg address is not ready" else connectApiFailure() ?: "unexpected probe response"
            AppLog.w(
                TAG,
                "node readiness timed out: running=${status.value.running}, address=${status.value.address}, connectAPI=$apiFailure",
            )
        }
        return ready
    }

    /**
     * Verify the local API protocol without dialing this device's own overlay address. The latter
     * depends on Ygg route-to-self behavior and is not a valid test of whether the API is ready.
     */
    private fun connectApiFailure(): String? = try {
        Socket().use { socket ->
            socket.soTimeout = 1_500
            socket.connect(InetSocketAddress("127.0.0.1", CONNECT_API_PORT), 300)
            val output = socket.getOutputStream()
            val loopback = InetAddress.getByName("::1").address
            output.write(byteArrayOf(0x59, 0x47, 0x43, 0x31) + loopback +
                byteArrayOf((STORE_PORT shr 8).toByte(), STORE_PORT.toByte()))
            output.flush()
            when (val response = socket.getInputStream().read()) {
                1 -> null
                -1 -> "connect API closed without a protocol response"
                else -> "unexpected connect API response: $response"
            }
        }
    } catch (e: java.io.IOException) {
        "${e.javaClass.simpleName}: ${e.message}"
    }

    private suspend fun stopLocked() {
        val oldProcess = process
        if (oldProcess?.isAlive == true) AppLog.i(TAG, "stopping tcp_node")
        process = null
        try {
            oldProcess?.destroy()
            if (oldProcess != null) {
                withContext(Dispatchers.IO) {
                    if (!oldProcess.waitFor(5, TimeUnit.SECONDS)) {
                        oldProcess.destroyForcibly()
                        if (!oldProcess.waitFor(5, TimeUnit.SECONDS)) {
                            error("Timed out stopping the Yggdrasil process")
                        }
                    }
                }
            }
        } finally {
            StorageServer.stop()
            _status.value = Status()
            lastPeerSummary = null
            lastQualitySummary = null
            lastLoggedPeerRtt.clear()
            readyLogged = false
        }
    }

    /** Список публичных пиров Yggdrasil; на Android нет curl, поэтому качаем сами раз в сутки. */
    private fun ensurePeers(context: Context): File? {
        val file = File(context.filesDir, "peers.json")
        if (file.isFile && System.currentTimeMillis() - file.lastModified() < 24 * 3600_000L) {
            AppLog.d(TAG, "using cached public peer list")
            return file
        }
        return runCatching {
            val client = OkHttpClient.Builder().callTimeout(20, TimeUnit.SECONDS).build()
            client.newCall(Request.Builder().url(PEERS_URL).build()).execute().use { r ->
                if (!r.isSuccessful) error("HTTP ${r.code}")
                file.writeBytes(r.body!!.bytes())
            }
            AppLog.i(TAG, "updated public peer list")
            file
        }.getOrElse {
            Log.w(TAG, "peers list download failed", it)
            AppLog.w(TAG, "public peer list download failed: ${it.message}")
            file.takeIf { it.isFile }
        }
    }

    private fun buildPeerFile(context: Context, publicPeers: File?, customPeers: List<String>): File? {
        if (customPeers.isEmpty()) return publicPeers
        val publicList = publicPeers?.let { file ->
            val parsed = Json.parseToJsonElement(file.readText()) as? JsonObject
                ?: error("Public peer list must be a JSON object")
            parsed
        }
        val customList = buildJsonObject {
            customPeers.forEach { uri ->
                put(uri, buildJsonObject { put("up", true) })
            }
        }
        val combined = buildJsonObject {
            publicList?.forEach { (key, value) -> put(key, value) }
            put("stayConnect-manual-peers", customList)
        }
        return File(context.filesDir, "peers-active.json").apply {
            writeText(combined.toString())
        }
    }

    fun logText(): String = synchronized(log) { log.joinToString("\n") }

    @Suppress("unused")
    private val graph get() = Graph
}
