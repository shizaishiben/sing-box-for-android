package io.nekohasekai.sfa.utils

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class StreamSubscriptionTest {
    @Test
    fun discardRejectsStaleTokenWithoutClosingActiveSession() {
        val firstClosedLatch = CountDownLatch(1)
        val sentinelClosedLatch = CountDownLatch(1)
        val closed = CopyOnWriteArrayList<String>()
        val subscription =
            StreamSubscription<String> {
                closed.add(it)
                if (it == "first") firstClosedLatch.countDown()
                if (it == "sentinel") sentinelClosedLatch.countDown()
            }

        val firstToken = subscription.open()
        subscription.store(firstToken, "first")
        assertTrue(subscription.isCurrent(firstToken))

        val secondToken = subscription.open()
        assertTrue("first session must be closed on reopen", firstClosedLatch.await(5, TimeUnit.SECONDS))
        assertEquals(listOf("first"), closed.toList())

        subscription.store(secondToken, "second")
        assertFalse(subscription.isCurrent(firstToken))
        assertTrue(subscription.isCurrent(secondToken))

        assertFalse(subscription.discard(firstToken))
        assertTrue(subscription.isCurrent(secondToken))

        assertTrue(subscription.discard(secondToken))
        assertFalse(subscription.discard(secondToken))
        assertFalse(subscription.isCurrent(secondToken))

        // Open and close a sentinel session to ensure any unexpected close of "second" would have been observed.
        val sentinelToken = subscription.open()
        subscription.store(sentinelToken, "sentinel")
        subscription.close()
        assertTrue("sentinel session must be closed", sentinelClosedLatch.await(5, TimeUnit.SECONDS))
        assertEquals(listOf("first", "sentinel"), closed.toList())
    }

    @Test
    fun lateStoreAfterDiscardClosesSessionImmediately() {
        val latch = CountDownLatch(1)
        val closed = CopyOnWriteArrayList<String>()
        val subscription =
            StreamSubscription<String> {
                closed.add(it)
                latch.countDown()
            }

        val token = subscription.open()
        assertTrue(subscription.discard(token))

        subscription.store(token, "stale")
        assertTrue("late session must be closed asynchronously", latch.await(5, TimeUnit.SECONDS))
        assertEquals(listOf("stale"), closed.toList())
    }

    @Test
    fun openAndCloseDropActiveSessionViaCloseCallback() {
        val firstClosedLatch = CountDownLatch(1)
        val secondClosedLatch = CountDownLatch(1)
        val closed = CopyOnWriteArrayList<String>()
        val subscription =
            StreamSubscription<String> {
                closed.add(it)
                if (it == "first") firstClosedLatch.countDown()
                if (it == "second") secondClosedLatch.countDown()
            }

        val firstToken = subscription.open()
        subscription.store(firstToken, "first")

        val secondToken = subscription.open()
        assertTrue("first session must be closed on reopen", firstClosedLatch.await(5, TimeUnit.SECONDS))
        subscription.store(secondToken, "second")
        subscription.close()

        assertTrue("second session must be closed on close", secondClosedLatch.await(5, TimeUnit.SECONDS))
        assertEquals(listOf("first", "second"), closed.toList())
    }

    @Test
    fun lateStoreFromPreviousGenerationDoesNotOverwriteActiveSession() {
        val staleClosedLatch = CountDownLatch(1)
        val activeClosedLatch = CountDownLatch(1)
        val closed = CopyOnWriteArrayList<String>()
        val subscription =
            StreamSubscription<String> {
                closed.add(it)
                if (it == "stale-A") staleClosedLatch.countDown()
                if (it == "active-B") activeClosedLatch.countDown()
            }

        val tokenA = subscription.open()
        val tokenB = subscription.open()
        subscription.store(tokenB, "active-B")

        // Stale A arrives after B is already installed; A must be closed immediately
        // without clobbering B's stored reference.
        subscription.store(tokenA, "stale-A")
        assertTrue(staleClosedLatch.await(5, TimeUnit.SECONDS))
        assertTrue(subscription.isCurrent(tokenB))
        assertEquals(listOf("stale-A"), closed.toList())

        // Subsequent close() must still find and close B exactly once, after A.
        subscription.close()
        assertTrue(activeClosedLatch.await(5, TimeUnit.SECONDS))
        assertEquals(listOf("stale-A", "active-B"), closed.toList())
    }
}
