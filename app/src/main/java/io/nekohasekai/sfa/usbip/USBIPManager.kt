package io.nekohasekai.sfa.usbip

import android.content.Context
import android.content.Intent
import android.hardware.usb.UsbDevice
import android.hardware.usb.UsbManager
import androidx.core.content.ContextCompat
import io.nekohasekai.libbox.USBDeviceDescriptor
import io.nekohasekai.libbox.USBProviderHandler
import io.nekohasekai.libbox.USBProviderSession
import io.nekohasekai.libbox.USBURBRequest
import io.nekohasekai.libbox.USBURBResponse
import io.nekohasekai.sfa.bg.USBIPService
import io.nekohasekai.sfa.utils.CommandTarget
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

object USBIPManager {
    private val access = Any()
    private val serviceStartLock = Any()
    private val sessions = HashMap<String, ServerSession>()
    private val endErrors = HashMap<String, String>()
    private val counter = AtomicInteger(0)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private var serviceStarted = false
    private var serviceGeneration = 0L

    private val _state = MutableStateFlow(USBIPProviderState())
    val state: StateFlow<USBIPProviderState> = _state.asStateFlow()

    internal interface ProviderSessionHandle {
        fun attachDevice(deviceId: String, descriptor: USBDeviceDescriptor?)

        fun detachDevice(deviceId: String)

        fun sendURBResponse(response: USBURBResponse)

        fun close()
    }

    internal interface DeviceBridgeHandle {
        fun submit(request: USBURBRequest)

        fun close()
    }

    private class LibboxProviderSessionHandle(private val delegate: USBProviderSession) : ProviderSessionHandle {
        override fun attachDevice(deviceId: String, descriptor: USBDeviceDescriptor?) = delegate.attachDevice(requireNotNull(descriptor))

        override fun detachDevice(deviceId: String) = delegate.detachDevice(deviceId)

        override fun sendURBResponse(response: USBURBResponse) = delegate.sendURBResponse(response)

        override fun close() = delegate.close()
    }

    private class UsbDeviceBridgeHandle(private val delegate: UsbDeviceBridge) : DeviceBridgeHandle {
        override fun submit(request: USBURBRequest) = delegate.submit(request)

        override fun close() = delegate.close()
    }

    private class ServerSession(val serverTag: String, val session: ProviderSessionHandle) {
        val bridges = HashMap<String, DeviceBridgeHandle>()
        val devices = HashMap<String, ProvidedDevice>()

        @Volatile
        var closed = false
    }

    fun attach(context: Context, serverTag: String, device: UsbDevice) {
        val appContext = context.applicationContext
        scope.launch { attachInternal(appContext, serverTag, device) }
    }

    fun detach(deviceId: String) {
        scope.launch { detachInternal(deviceId) }
    }

    fun detachByDevice(device: UsbDevice) {
        val deviceId =
            synchronized(access) {
                sessions.values.flatMap { it.devices.values }.firstOrNull { it.usbDeviceName == device.deviceName }?.deviceId
            } ?: return
        detach(deviceId)
    }

    fun shutdown() {
        scope.launch {
            val current = synchronized(access) { sessions.values.toList().also { sessions.clear() } }
            for (session in current) {
                session.closed = true
                for (bridge in session.bridges.values) bridge.close()
                closeProviderSession(session.session)
            }
            synchronized(access) { endErrors.clear() }
            publish()
        }
    }

    fun onServiceDestroyed() {
        synchronized(access) {
            serviceStarted = false
            serviceGeneration++
        }
    }

    fun onForegroundStartFailed(message: String) {
        val closedSessions =
            synchronized(access) {
                serviceStarted = false
                serviceGeneration++
                val list =
                    sessions.values.map { session ->
                        session.closed = true
                        endErrors[session.serverTag] = message
                        val bridges = session.bridges.values.toList()
                        session.bridges.clear()
                        session.devices.clear()
                        session.session to bridges
                    }
                sessions.clear()
                list
            }
        publish()
        if (closedSessions.isNotEmpty()) {
            scope.launch {
                for ((providerSession, bridges) in closedSessions) {
                    for (bridge in bridges) bridge.close()
                    runCatching { providerSession.close() }
                }
            }
        }
    }

    internal fun isServiceStartedForTest(): Boolean = synchronized(access) { serviceStarted }

    internal fun resetForTest() {
        synchronized(access) {
            sessions.values.forEach { it.closed = true }
            sessions.clear()
            endErrors.clear()
            serviceStarted = false
            serviceGeneration++
        }
        publish()
    }

    private fun attachInternal(context: Context, serverTag: String, device: UsbDevice) {
        attachInternal(
            serverTag = serverTag,
            createDevice = { deviceId -> providedDevice(deviceId, serverTag, device) },
            openProviderSession = { handler ->
                LibboxProviderSessionHandle(
                    CommandTarget.standaloneClient().provideUSBDevices(handler),
                )
            },
            startForegroundService = {
                ContextCompat.startForegroundService(context, Intent(context, USBIPService::class.java))
            },
            openBridge = { deviceId, sendResponse ->
                val manager = context.getSystemService(Context.USB_SERVICE) as UsbManager
                val (bridge, descriptor) =
                    UsbDeviceBridge.open(deviceId, serverTag, manager, device, sendResponse)
                UsbDeviceBridgeHandle(bridge) to descriptor
            },
        )
    }

    internal fun attachInternal(
        serverTag: String,
        createDevice: (String) -> ProvidedDevice,
        openProviderSession: (USBProviderHandler) -> ProviderSessionHandle,
        startForegroundService: () -> Unit,
        openBridge: (String, (USBURBResponse) -> Unit) -> Pair<DeviceBridgeHandle, USBDeviceDescriptor?>,
    ) {
        val deviceId = "dev-${counter.incrementAndGet()}"
        var session: ServerSession? = null
        var bridgeToClose: DeviceBridgeHandle? = null
        try {
            val currentSession = acquireSessionAndRegisterDevice(serverTag, deviceId, createDevice(deviceId), openProviderSession)
            session = currentSession
            publish()
            val shouldContinue =
                try {
                    startServiceIfNeeded(currentSession, deviceId, startForegroundService)
                } catch (e: Throwable) {
                    rollbackFailedServiceStart(currentSession, deviceId, e.message ?: e.toString())
                    return
                }
            if (!shouldContinue) {
                return
            }
            val (bridge, descriptor) = openBridge(deviceId) { response -> sendResponse(currentSession, response) }
            bridgeToClose = bridge
            val kept =
                synchronized(access) {
                    if (!currentSession.closed && currentSession.devices.containsKey(deviceId)) {
                        currentSession.bridges[deviceId] = bridge
                        true
                    } else {
                        false
                    }
                }
            if (!kept) {
                bridge.close()
                return
            }
            currentSession.session.attachDevice(deviceId, descriptor)
            bridgeToClose = null
        } catch (e: Throwable) {
            val openedBridge = bridgeToClose
            if (openedBridge != null) {
                synchronized(access) {
                    session?.bridges?.remove(deviceId)
                }
                openedBridge.close()
            }
            markError(session, serverTag, deviceId, e.message ?: "attach failed")
        }
    }

    private fun acquireSessionAndRegisterDevice(
        serverTag: String,
        deviceId: String,
        device: ProvidedDevice,
        openProviderSession: (USBProviderHandler) -> ProviderSessionHandle,
    ): ServerSession {
        while (true) {
            val candidate = ensureSession(serverTag, openProviderSession)
            val registered =
                synchronized(access) {
                    if (!candidate.closed && sessions[serverTag] === candidate) {
                        candidate.devices[deviceId] = device
                        true
                    } else {
                        false
                    }
                }
            if (registered) {
                return candidate
            }
        }
    }

    private fun rollbackFailedServiceStart(session: ServerSession, deviceId: String, message: String) {
        val sessionToClose =
            synchronized(access) {
                session.devices.remove(deviceId)
                endErrors[session.serverTag] = message
                if (!session.closed && session.devices.isEmpty()) {
                    session.closed = true
                    if (sessions[session.serverTag] === session) {
                        sessions.remove(session.serverTag)
                    }
                    if (sessions.isEmpty()) {
                        serviceStarted = false
                        serviceGeneration++
                    }
                    session.session
                } else {
                    null
                }
            }
        if (sessionToClose != null) {
            closeProviderSession(sessionToClose)
        }
        publish()
    }

    private fun detachInternal(deviceId: String) {
        val session = synchronized(access) { sessions.values.firstOrNull { it.devices.containsKey(deviceId) } } ?: return
        val bridge = synchronized(access) {
            session.devices.remove(deviceId)
            session.bridges.remove(deviceId)
        }
        runCatching { session.session.detachDevice(deviceId) }
        bridge?.close()
        publish()
        closeSessionIfEmpty(session)
    }

    // The libbox session is opened outside the lock: provideUSBDevices dials the daemon
    // and would otherwise block URB dispatch for already-open sessions.
    private fun ensureSession(
        serverTag: String,
        openProviderSession: (USBProviderHandler) -> ProviderSessionHandle,
    ): ServerSession {
        synchronized(access) { sessions[serverTag]?.let { return it } }
        val sessionRef = AtomicReference<ServerSession?>(null)
        val providerSession = openProviderSession(handler(serverTag, sessionRef))
        synchronized(access) {
            sessions[serverTag]?.let {
                closeProviderSession(providerSession)
                return it
            }
            val session = ServerSession(serverTag, providerSession)
            sessionRef.set(session)
            sessions[serverTag] = session
            endErrors.remove(serverTag)
            return session
        }
    }

    private fun providedDevice(deviceId: String, serverTag: String, device: UsbDevice) = ProvidedDevice(
        deviceId = deviceId,
        serverTag = serverTag,
        label = device.productName ?: formatVidPid(device.vendorId, device.productId),
        vendorId = device.vendorId,
        productId = device.productId,
        state = ProvidedDeviceState.ATTACHING,
        usbDeviceName = device.deviceName,
    )

    private fun handler(
        serverTag: String,
        sessionRef: AtomicReference<ServerSession?>,
    ): USBProviderHandler = object : USBProviderHandler {
        override fun onReady(deviceID: String, busID: String) = onDeviceReady(serverTag, sessionRef, deviceID, busID)

        override fun onURBRequest(request: USBURBRequest) = dispatchUrb(serverTag, sessionRef, request)

        override fun onAbort(deviceID: String, endpoint: Int) {}

        override fun onError(deviceID: String, message: String) = onProviderError(serverTag, sessionRef, deviceID, message)
    }

    private fun currentActiveSessionLocked(
        serverTag: String,
        sessionRef: AtomicReference<ServerSession?>,
    ): ServerSession? {
        val expected = sessionRef.get() ?: return null
        val current = sessions[serverTag]
        if (current !== expected || current.closed) {
            return null
        }
        return current
    }

    private fun sendResponse(session: ServerSession, response: USBURBResponse) {
        if (session.closed) return
        runCatching { session.session.sendURBResponse(response) }
    }

    private fun dispatchUrb(
        serverTag: String,
        sessionRef: AtomicReference<ServerSession?>,
        request: USBURBRequest,
    ) {
        val bridge =
            synchronized(access) {
                currentActiveSessionLocked(serverTag, sessionRef)?.bridges?.get(request.deviceID)
            } ?: return
        bridge.submit(request)
    }

    private fun onDeviceReady(
        serverTag: String,
        sessionRef: AtomicReference<ServerSession?>,
        deviceId: String,
        busId: String,
    ) {
        val updated =
            synchronized(access) {
                val session = currentActiveSessionLocked(serverTag, sessionRef) ?: return@synchronized false
                val device = session.devices[deviceId] ?: return@synchronized false
                session.devices[deviceId] = device.copy(state = ProvidedDeviceState.READY, busId = busId, error = null)
                endErrors.remove(serverTag)
                true
            }
        if (updated) {
            publish()
        }
    }

    private fun onProviderError(
        serverTag: String,
        sessionRef: AtomicReference<ServerSession?>,
        deviceId: String,
        message: String,
    ) {
        if (deviceId.isNotEmpty()) {
            var handled = false
            val bridge =
                synchronized(access) {
                    val session = currentActiveSessionLocked(serverTag, sessionRef) ?: return@synchronized null
                    handled = true
                    val device = session.devices[deviceId]
                    if (device != null) {
                        session.devices[deviceId] = device.copy(state = ProvidedDeviceState.ERROR, error = message)
                    } else {
                        endErrors[serverTag] = message
                    }
                    session.bridges.remove(deviceId)
                }
            if (!handled) return
            bridge?.close()
            publish()
            return
        }
        val detached =
            synchronized(access) {
                val session = currentActiveSessionLocked(serverTag, sessionRef) ?: return@synchronized null
                session.closed = true
                sessions.remove(serverTag)
                endErrors[serverTag] = message
                session.devices.keys.forEach { id ->
                    val device = session.devices.getValue(id)
                    if (device.state != ProvidedDeviceState.ERROR) {
                        session.devices[id] = device.copy(state = ProvidedDeviceState.ERROR, error = message)
                    }
                }
                val bridges = session.bridges.values.toList()
                session.bridges.clear()
                session.session to bridges
            } ?: return
        for (bridge in detached.second) bridge.close()
        closeProviderSession(detached.first)
        publish()
        stopServiceIfIdle()
    }

    private fun markError(session: ServerSession?, serverTag: String, deviceId: String, message: String) {
        val updated =
            synchronized(access) {
                if (session != null && (session.closed || sessions[serverTag] !== session)) {
                    return@synchronized false
                }
                val current = sessions[serverTag]
                val device = current?.devices?.get(deviceId)
                if (current != null && device != null) {
                    current.devices[deviceId] = device.copy(state = ProvidedDeviceState.ERROR, error = message)
                } else {
                    endErrors[serverTag] = message
                }
                true
            }
        if (updated) {
            publish()
        }
    }

    private fun closeSessionIfEmpty(session: ServerSession) {
        val empty =
            synchronized(access) {
                if (!session.closed && session.devices.isEmpty()) {
                    session.closed = true
                    if (sessions[session.serverTag] === session) {
                        sessions.remove(session.serverTag)
                        endErrors.remove(session.serverTag)
                    }
                    true
                } else {
                    false
                }
            }
        if (empty) {
            closeProviderSession(session.session)
            publish()
            stopServiceIfIdle()
        }
    }

    private fun closeProviderSession(session: ProviderSessionHandle) {
        scope.launch {
            runCatching {
                session.close()
            }
        }
    }

    private fun publish() {
        val snapshot =
            synchronized(access) {
                USBIPProviderState(
                    devices = sessions.values.flatMap { it.devices.values }.sortedBy { it.deviceId },
                    endErrors = HashMap(endErrors),
                )
            }
        _state.value = snapshot
    }

    private fun startServiceIfNeeded(
        session: ServerSession,
        deviceId: String,
        startForegroundService: () -> Unit,
    ): Boolean {
        synchronized(serviceStartLock) {
            val startGen =
                synchronized(access) {
                    if (session.closed || !session.devices.containsKey(deviceId)) {
                        return false
                    }
                    if (serviceStarted) {
                        return true
                    }
                    serviceGeneration
                }
            startForegroundService()
            synchronized(access) {
                if (serviceGeneration == startGen && !session.closed && session.devices.containsKey(deviceId)) {
                    serviceStarted = true
                }
                return !session.closed && session.devices.containsKey(deviceId)
            }
        }
    }

    private fun stopServiceIfIdle() {
        synchronized(access) {
            if (sessions.isEmpty()) {
                serviceStarted = false
                serviceGeneration++
            }
        }
    }
}
