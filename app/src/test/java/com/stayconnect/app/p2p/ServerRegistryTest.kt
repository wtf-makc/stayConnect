package com.stayconnect.app.p2p

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.IOException

class ServerRegistryTest {
    @Test
    fun normalizesAddresses() {
        assertEquals("http://[200:1::1]:8080", ServerRegistry.normalizeUrl("200:1::1"))
        assertEquals("http://[200:1::1]:9000", ServerRegistry.normalizeUrl("[200:1::1]:9000"))
        assertEquals("http://[201:ab::2]:8080", ServerRegistry.normalizeUrl(" http://[201:ab::2]:8080/ "))
    }

    @Test
    fun rejectsServerAddressesOutsideYggdrasilOverlay() {
        assertThrows(IllegalArgumentException::class.java) {
            ServerRegistry.normalizeUrl("https://wifi.example.com/")
        }
        assertThrows(IllegalArgumentException::class.java) {
            ServerRegistry.normalizeUrl("192.168.1.20:8080")
        }
        assertThrows(IllegalArgumentException::class.java) {
            ServerRegistry.normalizeUrl("http://[200:1::1]:8080/admin")
        }
    }

    @Test
    fun endpointLabelsExcludePathsAndHandleIpv6() {
        assertEquals("[200:1::1]:8080", endpointLabel("http://[200:1::1]:8080/n/v1/info"))
        assertEquals("wifi.example.com:443", endpointLabel("https://wifi.example.com/api"))
    }

    @Test
    fun bootstrapIsYggdrasil() {
        assertTrue(ServerRegistry.BOOTSTRAP.all { P2pClient.isYggUrl(it) })
    }

    @Test
    fun remoteP2pRequiresYggdrasilAndOnlyLocalNotaryCanUseLoopback() {
        assertTrue(P2pClient.isYggUrl("http://[200:1::1]:8080"))
        assertFalse(P2pClient.isYggUrl("https://[200:1::1]:8080"))
        assertFalse(P2pClient.isYggUrl("http://192.168.1.20:8080"))
        assertFalse(P2pClient.isYggUrl("http://server.example:8080"))

        val client = P2pClient()
        assertThrows(IOException::class.java) {
            client.clientFor("http://192.168.1.20:8080")
        }
        client.clientFor("http://127.0.0.1:7700")
    }

    @Test
    fun notaryPoolIncludesOnlyYggServersForTheSelectedLedger() {
        val servers = listOf(
            ServerEntity("http://[200:1::1]:8080", "key-a", ServerRegistry.SOURCE_MANUAL),
            ServerEntity("http://[201:2::2]:8080", "key-b", ServerRegistry.SOURCE_CLUSTER),
            ServerEntity("http://192.168.1.10:8080", "key-c", ServerRegistry.SOURCE_MANUAL),
        )

        assertEquals(listOf(servers[0]), ServerRegistry.unifiedServerCandidates(servers, "key-a"))
        assertEquals(servers.take(2), ServerRegistry.unifiedServerCandidates(servers))
    }
}
