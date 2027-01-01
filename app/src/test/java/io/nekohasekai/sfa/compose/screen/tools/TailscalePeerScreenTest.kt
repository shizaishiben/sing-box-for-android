package io.nekohasekai.sfa.compose.screen.tools

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class TailscalePeerScreenTest {
    @Test
    fun peerScreenSendFilesClosesOpenedFilesAndRethrowsOnCancellationDuringOpen() = runBlocking {
        val openStarted = CountDownLatch(1)
        val allowOpenFinish = CountDownLatch(1)
        val firstFileClosed = AtomicInteger(0)
        val secondFileClosed = AtomicInteger(0)
        val permissionsReleased = AtomicInteger(0)
        var sendCalled = false
        var onSentCalled = false
        var errorReported: String? = null

        val job = launch(Dispatchers.Default) {
            openAndSendTaildropFiles(
                openFiles = {
                    openStarted.countDown()
                    assertTrue(allowOpenFinish.await(5, TimeUnit.SECONDS))
                    listOf(firstFileClosed, secondFileClosed)
                },
                closeFile = { it.incrementAndGet() },
                releasePermissions = { permissionsReleased.incrementAndGet() },
                sendFiles = { sendCalled = true },
                onSent = { onSentCalled = true },
                onError = { errorReported = it },
                ioDispatcher = Dispatchers.IO,
            )
        }

        assertTrue("openFiles should start on IO", openStarted.await(5, TimeUnit.SECONDS))
        job.cancel()
        allowOpenFinish.countDown()
        job.join()

        assertTrue(job.isCancelled)
        assertEquals(1, permissionsReleased.get())
        assertFalse(sendCalled)
        assertFalse(onSentCalled)
        assertNull(errorReported)
        assertEquals(1, firstFileClosed.get())
        assertEquals(1, secondFileClosed.get())
    }

    @Test
    fun peerScreenSendFilesTransfersOwnershipAndReportsSendFailureWithoutDoubleClose() = runBlocking {
        val fileClosed = AtomicInteger(0)
        val permissionsReleased = AtomicInteger(0)
        var onSentCalled = false
        var errorReported: String? = null

        openAndSendTaildropFiles(
            openFiles = { listOf(fileClosed) },
            closeFile = { it.incrementAndGet() },
            releasePermissions = { permissionsReleased.incrementAndGet() },
            sendFiles = { files ->
                files.forEach { it.incrementAndGet() }
                throw SecurityException("start denied")
            },
            onSent = { onSentCalled = true },
            onError = { errorReported = it },
            ioDispatcher = Dispatchers.IO,
        )

        assertEquals(1, permissionsReleased.get())
        assertEquals(1, fileClosed.get())
        assertFalse(onSentCalled)
        assertEquals("start denied", errorReported)
    }
}
