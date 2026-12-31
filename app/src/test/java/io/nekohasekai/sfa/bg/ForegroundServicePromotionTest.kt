package io.nekohasekai.sfa.bg

import android.app.Service
import io.nekohasekai.libbox.USBDeviceDescriptor
import io.nekohasekai.libbox.USBProviderHandler
import io.nekohasekai.libbox.USBURBRequest
import io.nekohasekai.libbox.USBURBResponse
import io.nekohasekai.sfa.compose.ShareActivity
import io.nekohasekai.sfa.compose.screen.tools.TaildropSendFile
import io.nekohasekai.sfa.compose.screen.tools.TaildropSendManager
import io.nekohasekai.sfa.usbip.ProvidedDevice
import io.nekohasekai.sfa.usbip.ProvidedDeviceState
import io.nekohasekai.sfa.usbip.USBIPManager
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class ForegroundServicePromotionTest {
    @Test
    fun startOrAbortRunsSuccessPathWhenPromotionSucceeds() {
        var promoted = false
        var failed = false
        var stopped = false
        var succeeded = false

        val result =
            ForegroundServicePromotion.startOrAbort(
                promote = { promoted = true },
                onFailure = { failed = true },
                stopSelf = { stopped = true },
            ) {
                succeeded = true
                Service.START_STICKY
            }

        assertEquals(Service.START_STICKY, result)
        assertTrue(promoted)
        assertFalse(failed)
        assertFalse(stopped)
        assertTrue(succeeded)
    }

    @Test
    fun startOrAbortCleansUpAndStopsOnSecurityException() {
        val failure = SecurityException("missing foreground service permission")
        var reported: Exception? = null
        var stopCalls = 0
        var succeeded = false

        val result =
            ForegroundServicePromotion.startOrAbort(
                promote = { throw failure },
                onFailure = { reported = it },
                stopSelf = { stopCalls++ },
            ) {
                succeeded = true
                Service.START_STICKY
            }

        assertEquals(Service.START_NOT_STICKY, result)
        assertSame(failure, reported)
        assertEquals(1, stopCalls)
        assertFalse(succeeded)
    }

    @Test
    fun startOrAbortCleansUpAndStopsOnForegroundNotAllowedIllegalStateException() {
        val failure = IllegalStateException("background foreground service start not allowed")
        var reported: Exception? = null
        var stopCalls = 0
        var succeeded = false

        val result =
            ForegroundServicePromotion.startOrAbort(
                promote = { throw failure },
                onFailure = { reported = it },
                stopSelf = { stopCalls++ },
            ) {
                succeeded = true
                Service.START_NOT_STICKY
            }

        assertEquals(Service.START_NOT_STICKY, result)
        assertSame(failure, reported)
        assertEquals(1, stopCalls)
        assertFalse(succeeded)
    }

    @Test
    fun taildropSendManagerFailActiveCancelsJobsClosesFilesAndMarksError() {
        val closedLatch = CountDownLatch(1)
        val closeCount = AtomicInteger(0)
        val started = CompletableDeferred<Unit>()
        val file =
            TaildropSendFile("demo.bin", 3L) {
                closeCount.incrementAndGet()
                closedLatch.countDown()
            }

        val id =
            TaildropSendManager.sendInternal(
                endpointTag = "ts",
                peerStableID = "peer-1",
                peerName = "peer",
                files = listOf(file),
                startForegroundService = {},
                runTask = { _, _ ->
                    started.complete(Unit)
                    awaitCancellation()
                },
            )
        try {
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
            while (!started.isCompleted && System.nanoTime() < deadline) {
                Thread.sleep(5)
            }
            assertTrue("taildrop task should have started", started.isCompleted)

            TaildropSendManager.failActive("foreground start denied")

            assertTrue("file should close after cancellation", closedLatch.await(2, TimeUnit.SECONDS))
            assertEquals(1, closeCount.get())

            val state = TaildropSendManager.sessions.value.first { it.id == id }
            assertTrue(state.finished)
            assertEquals("foreground start denied", state.errorMessage)
        } finally {
            TaildropSendManager.dismiss(id)
        }
    }

    @Test
    fun taildropSendManagerFailActiveClosesFilesForUnstartedLazyJob() {
        val closedLatch = CountDownLatch(1)
        val closeCount = AtomicInteger(0)
        val file =
            TaildropSendFile("lazy.bin", 4L) {
                closeCount.incrementAndGet()
                closedLatch.countDown()
            }

        val id =
            TaildropSendManager.sendInternal(
                endpointTag = "ts",
                peerStableID = "peer-lazy",
                peerName = "peer-lazy",
                files = listOf(file),
                startForegroundService = {},
                runTask = { _, _ -> awaitCancellation() },
                startJob = false,
            )
        try {
            TaildropSendManager.failActive("lazy promotion denied")

            assertTrue("file should close for cancelled lazy job", closedLatch.await(2, TimeUnit.SECONDS))
            assertEquals(1, closeCount.get())

            val state = TaildropSendManager.sessions.value.first { it.id == id }
            assertTrue(state.finished)
            assertEquals("lazy promotion denied", state.errorMessage)
        } finally {
            TaildropSendManager.dismiss(id)
        }
    }

    @Test
    fun taildropSendManagerLateCompletionDoesNotOverwritePromotionError() {
        val started = CompletableDeferred<Unit>()
        val file = TaildropSendFile("race.bin", 2L) {}

        val id =
            TaildropSendManager.sendInternal(
                endpointTag = "ts",
                peerStableID = "peer-race",
                peerName = "peer-race",
                files = listOf(file),
                startForegroundService = {},
                runTask = { _, _ ->
                    started.complete(Unit)
                    awaitCancellation()
                },
            )
        try {
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
            while (!started.isCompleted && System.nanoTime() < deadline) {
                Thread.sleep(5)
            }
            assertTrue(started.isCompleted)

            TaildropSendManager.failActive("promotion failed")
            TaildropSendManager.markSessionFinished(id, null)
            TaildropSendManager.markSessionFinished(id, "late transport error")

            val state = TaildropSendManager.sessions.value.first { it.id == id }
            assertTrue(state.finished)
            assertEquals("promotion failed", state.errorMessage)
        } finally {
            TaildropSendManager.dismiss(id)
        }
    }

    @Test
    fun taildropSendManagerFailActiveLeavesAlreadyFinishedSessionUntouched() {
        val done = CompletableDeferred<Unit>()
        val file = TaildropSendFile("done.bin", 2L) {}

        val id =
            TaildropSendManager.sendInternal(
                endpointTag = "ts",
                peerStableID = "peer-done",
                peerName = "peer-done",
                files = listOf(file),
                startForegroundService = {},
                runTask = { sessionId, _ ->
                    TaildropSendManager.markSessionFinished(sessionId, null)
                    done.complete(Unit)
                },
            )
        try {
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2)
            while (!done.isCompleted && System.nanoTime() < deadline) {
                Thread.sleep(5)
            }
            assertTrue(done.isCompleted)

            TaildropSendManager.failActive("later promotion failure")

            val state = TaildropSendManager.sessions.value.first { it.id == id }
            assertTrue(state.finished)
            assertNull(state.errorMessage)
        } finally {
            TaildropSendManager.dismiss(id)
        }
    }

    @Test
    fun taildropSendManagerClosesFilesWhenStartForegroundServiceThrows() {
        val closedLatch = CountDownLatch(1)
        val closeCount = AtomicInteger(0)
        val file =
            TaildropSendFile("fail.bin", 2L) {
                closeCount.incrementAndGet()
                closedLatch.countDown()
            }

        var thrown: SecurityException? = null
        try {
            TaildropSendManager.sendInternal(
                endpointTag = "ts",
                peerStableID = "peer-2",
                peerName = "peer",
                files = listOf(file),
                startForegroundService = { throw SecurityException("denied") },
                runTask = { _, _ -> awaitCancellation() },
            )
        } catch (e: SecurityException) {
            thrown = e
        }

        assertEquals("denied", thrown?.message)
        assertTrue("file should close when startForegroundService fails", closedLatch.await(2, TimeUnit.SECONDS))
        assertEquals(1, closeCount.get())
        assertNull(TaildropSendManager.sessions.value.firstOrNull { it.peerName == "peer" && it.files.any { f -> f.name == "fail.bin" } })
    }

    @Test
    fun shareActivityStartTaildropSendReportsErrorAndClosesFilesOnce() {
        val closedLatch = CountDownLatch(1)
        val closeCount = AtomicInteger(0)
        var sharedFiles =
            listOf(
                TaildropSendFile("share.bin", 2L) {
                    closeCount.incrementAndGet()
                    closedLatch.countDown()
                },
            )
        var sendId = -1L
        var errorMessage: String? = null

        ShareActivity.startTaildropSend(
            files = sharedFiles,
            clearFiles = { sharedFiles = emptyList() },
            send = { files ->
                TaildropSendManager.sendInternal(
                    endpointTag = "ts",
                    peerStableID = "peer-share",
                    peerName = "peer-share",
                    files = files,
                    startForegroundService = { throw SecurityException("share fg denied") },
                    runTask = { _, _ -> awaitCancellation() },
                )
            },
            onSent = { sendId = it },
            onError = { errorMessage = it },
        )

        // Simulate Activity.onDestroy() closing any remaining sharedFiles.
        sharedFiles.forEach { it.close() }

        assertTrue(sharedFiles.isEmpty())
        assertEquals(-1L, sendId)
        assertEquals("share fg denied", errorMessage)
        assertTrue("file should close once on send failure", closedLatch.await(2, TimeUnit.SECONDS))
        assertEquals(1, closeCount.get())
        assertNull(TaildropSendManager.sessions.value.firstOrNull { it.peerName == "peer-share" })
    }

    @Test
    fun usbipAttachRollsBackProviderSessionWhenStartForegroundServiceThrows() {
        USBIPManager.resetForTest()
        try {
            val firstSession = FakeProviderSession()
            val secondSession = FakeProviderSession()
            val secondBridge = FakeDeviceBridge()
            var secondHandler: USBProviderHandler? = null
            var openBridgeCalls = 0

            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                openProviderSession = { firstSession },
                startForegroundService = { throw SecurityException("usbip fg denied") },
                openBridge = { _, _ ->
                    openBridgeCalls++
                    secondBridge to null
                },
            )

            assertTrue("first provider session should close on rollback", firstSession.closedLatch.await(2, TimeUnit.SECONDS))
            assertEquals(1, firstSession.closeCount.get())
            assertEquals(0, openBridgeCalls)
            assertFalse(USBIPManager.isServiceStartedForTest())
            assertTrue(USBIPManager.state.value.devices.isEmpty())
            assertEquals("usbip fg denied", USBIPManager.state.value.endErrors["usb-srv"])

            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                openProviderSession = { handler ->
                    secondHandler = handler
                    secondSession
                },
                startForegroundService = {},
                openBridge = { _, _ -> secondBridge to null },
            )
            val attachedId = secondSession.attachedDeviceIds.single()
            secondHandler!!.onReady(attachedId, "1-1")

            assertEquals(0, secondSession.closeCount.get())
            assertEquals(0, secondBridge.closeCount.get())
            assertTrue(USBIPManager.isServiceStartedForTest())
            assertEquals(1, USBIPManager.state.value.devices.size)
            assertEquals(ProvidedDeviceState.READY, USBIPManager.state.value.devices.single().state)
            assertNull(USBIPManager.state.value.endErrors["usb-srv"])
        } finally {
            USBIPManager.resetForTest()
        }
    }

    @Test
    fun usbipAttachRollbackPreservesExistingDevicesWhenSessionNotEmpty() {
        USBIPManager.resetForTest()
        try {
            val providerSession = FakeProviderSession()
            val firstBridge = FakeDeviceBridge()
            val secondBridge = FakeDeviceBridge()
            var handlerRef: USBProviderHandler? = null

            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                openProviderSession = { handler ->
                    handlerRef = handler
                    providerSession
                },
                startForegroundService = {},
                openBridge = { _, _ -> firstBridge to null },
            )
            val firstId = providerSession.attachedDeviceIds.single()
            handlerRef!!.onReady(firstId, "1-1")

            // Simulate the service stopping while a session with device 1 is still active.
            USBIPManager.onServiceDestroyed()

            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/002") },
                openProviderSession = { error("should reuse existing provider session") },
                startForegroundService = { throw SecurityException("restart denied") },
                openBridge = { _, _ -> secondBridge to null },
            )

            assertEquals(0, providerSession.closeCount.get())
            assertEquals(0, firstBridge.closeCount.get())
            assertEquals(1, USBIPManager.state.value.devices.size)
            assertEquals(firstId, USBIPManager.state.value.devices.single().deviceId)
            assertEquals(ProvidedDeviceState.READY, USBIPManager.state.value.devices.single().state)
            assertEquals("restart denied", USBIPManager.state.value.endErrors["usb-srv"])

            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/002") },
                openProviderSession = { error("should reuse existing provider session") },
                startForegroundService = {},
                openBridge = { _, _ -> secondBridge to null },
            )
            val secondId = providerSession.attachedDeviceIds.last()
            handlerRef.onReady(secondId, "1-2")

            assertEquals(2, USBIPManager.state.value.devices.size)
            assertTrue(USBIPManager.state.value.devices.all { it.state == ProvidedDeviceState.READY })
            assertNull(USBIPManager.state.value.endErrors["usb-srv"])
        } finally {
            USBIPManager.resetForTest()
        }
    }

    @Test
    fun usbipForegroundStartFailedClearsStaleEndErrorOnRetry() {
        USBIPManager.resetForTest()
        try {
            val firstSession = FakeProviderSession()
            val firstBridge = FakeDeviceBridge()
            var firstHandler: USBProviderHandler? = null

            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                openProviderSession = { handler ->
                    firstHandler = handler
                    firstSession
                },
                startForegroundService = {},
                openBridge = { _, _ -> firstBridge to null },
            )
            firstHandler!!.onReady(firstSession.attachedDeviceIds.single(), "1-1")

            USBIPManager.onForegroundStartFailed("promotion rejected")
            USBIPManager.onForegroundStartFailed("duplicate rejection")

            assertTrue("first bridge should close", firstBridge.closedLatch.await(2, TimeUnit.SECONDS))
            assertTrue("first provider session should close", firstSession.closedLatch.await(2, TimeUnit.SECONDS))
            assertEquals(1, firstBridge.closeCount.get())
            assertEquals(1, firstSession.closeCount.get())
            assertFalse(USBIPManager.isServiceStartedForTest())
            assertTrue(USBIPManager.state.value.devices.isEmpty())
            assertEquals("promotion rejected", USBIPManager.state.value.endErrors["usb-srv"])

            val secondSession = FakeProviderSession()
            val secondBridge = FakeDeviceBridge()
            var secondHandler: USBProviderHandler? = null
            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                openProviderSession = { handler ->
                    secondHandler = handler
                    secondSession
                },
                startForegroundService = {},
                openBridge = { _, _ -> secondBridge to null },
            )
            secondHandler!!.onReady(secondSession.attachedDeviceIds.single(), "1-1")

            assertEquals(0, secondSession.closeCount.get())
            assertEquals(0, secondBridge.closeCount.get())
            assertTrue(USBIPManager.isServiceStartedForTest())
            assertEquals(1, USBIPManager.state.value.devices.size)
            assertEquals(ProvidedDeviceState.READY, USBIPManager.state.value.devices.single().state)
            assertNull(USBIPManager.state.value.endErrors["usb-srv"])
        } finally {
            USBIPManager.resetForTest()
        }
    }

    @Test
    fun usbipForegroundStartFailedDoesNotWipeConcurrentRetrySession() {
        USBIPManager.resetForTest()
        val closeStarted = CountDownLatch(1)
        val releaseClose = CountDownLatch(1)
        try {
            val firstSession =
                FakeProviderSession(
                    onClose = {
                        closeStarted.countDown()
                        releaseClose.await(2, TimeUnit.SECONDS)
                    },
                )
            val firstBridge = FakeDeviceBridge()
            var firstHandler: USBProviderHandler? = null

            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                openProviderSession = { handler ->
                    firstHandler = handler
                    firstSession
                },
                startForegroundService = {},
                openBridge = { _, _ -> firstBridge to null },
            )
            firstHandler!!.onReady(firstSession.attachedDeviceIds.single(), "1-1")

            USBIPManager.onForegroundStartFailed("initial failure")
            assertTrue("old session cleanup should begin asynchronously", closeStarted.await(2, TimeUnit.SECONDS))

            val secondSession = FakeProviderSession()
            val secondBridge = FakeDeviceBridge()
            var secondHandler: USBProviderHandler? = null
            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/002") },
                openProviderSession = { handler ->
                    secondHandler = handler
                    secondSession
                },
                startForegroundService = {},
                openBridge = { _, _ -> secondBridge to null },
            )
            val secondId = secondSession.attachedDeviceIds.single()
            secondHandler!!.onReady(secondId, "1-2")

            releaseClose.countDown()
            assertTrue("old session cleanup should finish", firstSession.closedLatch.await(2, TimeUnit.SECONDS))

            assertEquals(1, firstBridge.closeCount.get())
            assertEquals(1, firstSession.closeCount.get())
            assertEquals(0, secondBridge.closeCount.get())
            assertEquals(0, secondSession.closeCount.get())
            assertTrue(USBIPManager.isServiceStartedForTest())
            assertEquals(1, USBIPManager.state.value.devices.size)
            assertEquals(secondId, USBIPManager.state.value.devices.single().deviceId)
            assertEquals(ProvidedDeviceState.READY, USBIPManager.state.value.devices.single().state)
            assertTrue(USBIPManager.state.value.endErrors.isEmpty())
        } finally {
            releaseClose.countDown()
            USBIPManager.resetForTest()
        }
    }

    @Test
    fun usbipLateProviderErrorFromClosedSessionDoesNotCloseRetrySession() {
        USBIPManager.resetForTest()
        val closeStarted = CountDownLatch(1)
        val releaseClose = CountDownLatch(1)
        try {
            var firstHandler: USBProviderHandler? = null
            val firstSession =
                FakeProviderSession(
                    onClose = {
                        closeStarted.countDown()
                        releaseClose.await(2, TimeUnit.SECONDS)
                        firstHandler?.onError("", "stale provider closed")
                    },
                )
            val firstBridge = FakeDeviceBridge()

            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                openProviderSession = { handler ->
                    firstHandler = handler
                    firstSession
                },
                startForegroundService = {},
                openBridge = { _, _ -> firstBridge to null },
            )
            firstHandler!!.onReady(firstSession.attachedDeviceIds.single(), "1-1")

            USBIPManager.onForegroundStartFailed("initial failure")
            assertTrue("old session cleanup should begin asynchronously", closeStarted.await(2, TimeUnit.SECONDS))

            val secondSession = FakeProviderSession()
            val secondBridge = FakeDeviceBridge()
            var secondHandler: USBProviderHandler? = null
            USBIPManager.attachInternal(
                serverTag = "usb-srv",
                createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/002") },
                openProviderSession = { handler ->
                    secondHandler = handler
                    secondSession
                },
                startForegroundService = {},
                openBridge = { _, _ -> secondBridge to null },
            )
            val secondId = secondSession.attachedDeviceIds.single()
            secondHandler!!.onReady(secondId, "1-2")

            releaseClose.countDown()
            assertTrue("old session cleanup should finish", firstSession.closedLatch.await(2, TimeUnit.SECONDS))

            // Also simulate a late per-device error callback from the closed session's handler.
            firstHandler!!.onError(secondId, "stale device error")

            assertEquals(1, firstBridge.closeCount.get())
            assertEquals(1, firstSession.closeCount.get())
            assertEquals(0, secondBridge.closeCount.get())
            assertEquals(0, secondSession.closeCount.get())
            assertTrue(USBIPManager.isServiceStartedForTest())
            assertEquals(1, USBIPManager.state.value.devices.size)
            assertEquals(secondId, USBIPManager.state.value.devices.single().deviceId)
            assertEquals(ProvidedDeviceState.READY, USBIPManager.state.value.devices.single().state)
            assertTrue(USBIPManager.state.value.endErrors.isEmpty())
        } finally {
            releaseClose.countDown()
            USBIPManager.resetForTest()
        }
    }

    @Test
    fun usbipConcurrentFirstAttachSerializesStartFailureAndRollsBackSecondDevice() {
        USBIPManager.resetForTest()
        val firstStartEntered = CountDownLatch(1)
        val allowFirstStartFinish = CountDownLatch(1)
        val startAttempts = AtomicInteger(0)
        val bridgesOpened = AtomicInteger(0)
        val providerSession = FakeProviderSession()
        val workerError = AtomicReference<Throwable?>(null)
        try {
            val threadA =
                Thread {
                    try {
                        USBIPManager.attachInternal(
                            serverTag = "usb-srv",
                            createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                            openProviderSession = { providerSession },
                            startForegroundService = {
                                startAttempts.incrementAndGet()
                                firstStartEntered.countDown()
                                assertTrue(allowFirstStartFinish.await(5, TimeUnit.SECONDS))
                                throw SecurityException("first start denied")
                            },
                            openBridge = { _, _ ->
                                bridgesOpened.incrementAndGet()
                                FakeDeviceBridge() to null
                            },
                        )
                    } catch (t: Throwable) {
                        workerError.compareAndSet(null, t)
                    }
                }
            val threadB =
                Thread {
                    try {
                        USBIPManager.attachInternal(
                            serverTag = "usb-srv",
                            createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/002") },
                            openProviderSession = { error("should reuse provider session") },
                            startForegroundService = {
                                startAttempts.incrementAndGet()
                                throw SecurityException("second start denied")
                            },
                            openBridge = { _, _ ->
                                bridgesOpened.incrementAndGet()
                                FakeDeviceBridge() to null
                            },
                        )
                    } catch (t: Throwable) {
                        workerError.compareAndSet(null, t)
                    }
                }

            threadA.start()
            assertTrue("first attach should enter startForegroundService", firstStartEntered.await(5, TimeUnit.SECONDS))
            threadB.start()

            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
            while (
                System.nanoTime() < deadline &&
                (USBIPManager.state.value.devices.size < 2 || threadB.state != Thread.State.BLOCKED)
            ) {
                Thread.yield()
            }
            assertEquals(2, USBIPManager.state.value.devices.size)
            assertEquals(Thread.State.BLOCKED, threadB.state)

            allowFirstStartFinish.countDown()
            threadA.join(5000)
            threadB.join(5000)
            assertNull(workerError.get())

            assertEquals(2, startAttempts.get())
            assertEquals(0, bridgesOpened.get())
            assertTrue(providerSession.attachedDeviceIds.isEmpty())
            assertTrue("provider session should close after both devices roll back", providerSession.closedLatch.await(2, TimeUnit.SECONDS))
            assertEquals(1, providerSession.closeCount.get())
            assertFalse(USBIPManager.isServiceStartedForTest())
            assertTrue(USBIPManager.state.value.devices.isEmpty())
            assertTrue(
                USBIPManager.state.value.endErrors["usb-srv"] in setOf("first start denied", "second start denied"),
            )
        } finally {
            allowFirstStartFinish.countDown()
            USBIPManager.resetForTest()
        }
    }

    @Test
    fun usbipConcurrentFirstAttachRetriesStartForSecondDeviceWhenSecondSucceeds() {
        USBIPManager.resetForTest()
        val firstStartEntered = CountDownLatch(1)
        val allowFirstStartFinish = CountDownLatch(1)
        val startAttempts = AtomicInteger(0)
        val providerSession = FakeProviderSession()
        val secondBridge = FakeDeviceBridge()
        var handlerRef: USBProviderHandler? = null
        val workerError = AtomicReference<Throwable?>(null)
        try {
            val threadA =
                Thread {
                    try {
                        USBIPManager.attachInternal(
                            serverTag = "usb-srv",
                            createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/001") },
                            openProviderSession = { handler ->
                                handlerRef = handler
                                providerSession
                            },
                            startForegroundService = {
                                startAttempts.incrementAndGet()
                                firstStartEntered.countDown()
                                assertTrue(allowFirstStartFinish.await(5, TimeUnit.SECONDS))
                                throw SecurityException("first start denied")
                            },
                            openBridge = { _, _ -> error("failed device should not open bridge") },
                        )
                    } catch (t: Throwable) {
                        workerError.compareAndSet(null, t)
                    }
                }
            val threadB =
                Thread {
                    try {
                        USBIPManager.attachInternal(
                            serverTag = "usb-srv",
                            createDevice = { id -> fakeProvidedDevice(id, "usb-srv", "/dev/bus/usb/001/002") },
                            openProviderSession = { error("should reuse provider session") },
                            startForegroundService = {
                                startAttempts.incrementAndGet()
                            },
                            openBridge = { _, _ -> secondBridge to null },
                        )
                    } catch (t: Throwable) {
                        workerError.compareAndSet(null, t)
                    }
                }

            threadA.start()
            assertTrue("first attach should enter startForegroundService", firstStartEntered.await(5, TimeUnit.SECONDS))
            threadB.start()

            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
            while (
                System.nanoTime() < deadline &&
                (USBIPManager.state.value.devices.size < 2 || threadB.state != Thread.State.BLOCKED)
            ) {
                Thread.yield()
            }
            assertEquals(2, USBIPManager.state.value.devices.size)
            assertEquals(Thread.State.BLOCKED, threadB.state)

            allowFirstStartFinish.countDown()
            threadA.join(5000)
            threadB.join(5000)
            assertNull(workerError.get())

            assertEquals(2, startAttempts.get())
            assertEquals(0, providerSession.closeCount.get())
            assertEquals(0, secondBridge.closeCount.get())
            assertTrue(USBIPManager.isServiceStartedForTest())
            val attachedId = providerSession.attachedDeviceIds.single()
            assertEquals(1, USBIPManager.state.value.devices.size)
            assertEquals(attachedId, USBIPManager.state.value.devices.single().deviceId)

            handlerRef!!.onReady(attachedId, "1-2")
            assertEquals(ProvidedDeviceState.READY, USBIPManager.state.value.devices.single().state)
            assertNull(USBIPManager.state.value.endErrors["usb-srv"])
        } finally {
            allowFirstStartFinish.countDown()
            USBIPManager.resetForTest()
        }
    }

    private fun fakeProvidedDevice(deviceId: String, serverTag: String, deviceName: String) = ProvidedDevice(
        deviceId = deviceId,
        serverTag = serverTag,
        label = "Test USB",
        vendorId = 0x1234,
        productId = 0x5678,
        state = ProvidedDeviceState.ATTACHING,
        usbDeviceName = deviceName,
    )

    private class FakeProviderSession(private val onClose: () -> Unit = {}) : USBIPManager.ProviderSessionHandle {
        val attachedDeviceIds = mutableListOf<String>()
        val closeCount = AtomicInteger(0)
        val closedLatch = CountDownLatch(1)

        override fun attachDevice(deviceId: String, descriptor: USBDeviceDescriptor?) {
            attachedDeviceIds.add(deviceId)
        }

        override fun detachDevice(deviceId: String) {}

        override fun sendURBResponse(response: USBURBResponse) {}

        override fun close() {
            onClose()
            closeCount.incrementAndGet()
            closedLatch.countDown()
        }
    }

    private class FakeDeviceBridge : USBIPManager.DeviceBridgeHandle {
        val closeCount = AtomicInteger(0)
        val closedLatch = CountDownLatch(1)

        override fun submit(request: USBURBRequest) {}

        override fun close() {
            closeCount.incrementAndGet()
            closedLatch.countDown()
        }
    }
}
