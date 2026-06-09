package io.nekohasekai.sfa.utils

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class StreamSubscriptionTest {
    private class FakeSession : AutoCloseable {
        val autoCloseCount = AtomicInteger(0)
        val goCloseCount = AtomicInteger(0)
        val autoClosed = CountDownLatch(1)
        val goClosed = CountDownLatch(1)

        override fun close() {
            autoCloseCount.incrementAndGet()
            autoClosed.countDown()
        }

        fun goClose() {
            goCloseCount.incrementAndGet()
            goClosed.countDown()
        }
    }

    @Test
    fun discardRejectsStaleTokenWithoutClosingActiveSession() {
        val subscription = StreamSubscription<FakeSession> { it.goClose() }
        val firstToken = subscription.open()
        val secondToken = subscription.open()
        val secondSession = FakeSession()
        subscription.store(secondToken, secondSession)

        assertFalse(subscription.isCurrent(firstToken))
        assertFalse(subscription.discard(firstToken))
        assertTrue(subscription.isCurrent(secondToken))
        assertEquals(0, secondSession.autoCloseCount.get())
        assertEquals(0, secondSession.goCloseCount.get())

        assertTrue(subscription.discard(secondToken))
        assertFalse(subscription.isCurrent(secondToken))
        assertFalse(subscription.discard(secondToken))
        assertTrue(secondSession.autoClosed.await(2, TimeUnit.SECONDS))
        assertEquals(1, secondSession.autoCloseCount.get())
        assertEquals(0, secondSession.goCloseCount.get())
    }

    @Test
    fun lateStoreAfterDiscardClosesSessionImmediately() {
        val subscription = StreamSubscription<FakeSession> { it.goClose() }
        val token = subscription.open()
        assertTrue(subscription.discard(token))

        val lateSession = FakeSession()
        subscription.store(token, lateSession)
        assertTrue(lateSession.goClosed.await(2, TimeUnit.SECONDS))
        assertEquals(1, lateSession.goCloseCount.get())
    }

    @Test
    fun openAndCloseDropActiveSessionViaCloseCallback() {
        val subscription = StreamSubscription<FakeSession> { it.goClose() }
        val firstToken = subscription.open()
        val firstSession = FakeSession()
        subscription.store(firstToken, firstSession)

        val secondToken = subscription.open()
        assertTrue(firstSession.goClosed.await(2, TimeUnit.SECONDS))
        assertFalse(subscription.isCurrent(firstToken))
        assertTrue(subscription.isCurrent(secondToken))

        val secondSession = FakeSession()
        subscription.store(secondToken, secondSession)
        subscription.close()
        assertTrue(secondSession.goClosed.await(2, TimeUnit.SECONDS))
        assertFalse(subscription.isCurrent(secondToken))
    }
}
