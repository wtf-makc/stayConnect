package com.stayconnect.app.p2p

import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import java.net.URI

internal fun parseYggPeerUris(text: String): List<String> {
    val peers = LinkedHashSet<String>()
    text.lineSequence().forEachIndexed { index, line ->
        val value = line.trim()
        if (value.isEmpty()) return@forEachIndexed

        val uri = try {
            URI(value)
        } catch (e: Exception) {
            throw IllegalArgumentException("Invalid peer URI on line ${index + 1}", e)
        }
        require(uri.scheme?.equals("tcp", ignoreCase = true) == true) {
            "Peer on line ${index + 1} must use tcp://"
        }
        require(!uri.host.isNullOrBlank() && uri.port in 1..65535) {
            "Peer on line ${index + 1} must include a host and port"
        }
        require(uri.userInfo == null && (uri.rawPath.isNullOrEmpty()) && uri.rawQuery == null && uri.rawFragment == null) {
            "Peer on line ${index + 1} must be a plain tcp://host:port address"
        }
        peers += value
    }
    return peers.toList()
}

internal fun peerEndpointMatches(endpoint: String, node: NodeRecord): Boolean {
    val url = endpoint.toHttpUrlOrNull() ?: return false
    if (!P2pClient.isYggUrl(endpoint) || url.encodedPath != "/" || url.query != null || url.port != node.port) {
        return false
    }
    val endpointAddress = runCatching { yggBytes(url.host) }.getOrNull() ?: return false
    return endpointAddress.contentEquals(node.ygg)
}
