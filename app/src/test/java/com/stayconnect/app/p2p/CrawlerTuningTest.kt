package com.stayconnect.app.p2p

import org.junit.Assert.assertEquals
import org.junit.Test

class CrawlerTuningTest {
    @Test
    fun yggPeerHealthLimitsCrawlConcurrency() {
        assertEquals(1, crawlConcurrency(peersUp = 0, bestPeerRttMs = null))
        assertEquals(1, crawlConcurrency(peersUp = 3, bestPeerRttMs = 300))
        assertEquals(2, crawlConcurrency(peersUp = 2, bestPeerRttMs = 50))
        assertEquals(4, crawlConcurrency(peersUp = 3, bestPeerRttMs = 80))
    }

    @Test
    fun failedPeersReceiveExponentialRetryDelay() {
        assertEquals(30_000L, peerRetryDelayMs(1))
        assertEquals(60_000L, peerRetryDelayMs(2))
        assertEquals(3_840_000L, peerRetryDelayMs(99))
    }

    @Test
    fun pendingBlocksCanRetryFromAnotherPeerThatAdvertisesTheSameVersion() {
        val item = IndexItem(ByteArray(16) { 1 }, ByteArray(32) { 2 }, 3)
        val pending = PendingBlockEntity(item.cid.toHex(), item.id.toHex(), item.version, "http://[200::1]:7700", 99, 4)

        val retry = pendingBlockFromAlternate(pending, item, "http://[201::2]:7700")

        assertEquals("http://[201::2]:7700", retry?.base)
        assertEquals(0L, retry?.lastAttemptAt)
        assertEquals(4, retry?.failures)
        assertEquals(null, pendingBlockFromAlternate(pending, item, pending.base))
        assertEquals(null, pendingBlockFromAlternate(pending, item.copy(version = 4), "http://[201::2]:7700"))
    }
}
