package com.noma4i.dblayer

import android.app.Service
import android.net.ConnectivityManager
import org.robolectric.annotation.Implementation
import org.robolectric.annotation.Implements
import org.robolectric.shadows.ShadowConnectivityManager
import org.robolectric.shadows.ShadowService

internal val networkRegistrations = java.util.concurrent.atomic.AtomicInteger()

/** The OS side of "the core registered its network callback": the shadow of the system service pulses the tests after it recorded the registration. */
@Implements(ConnectivityManager::class)
class PulsingConnectivityManager : ShadowConnectivityManager() {
    @Implementation
    override fun registerDefaultNetworkCallback(callback: ConnectivityManager.NetworkCallback) {
        super.registerDefaultNetworkCallback(callback)
        val manager = org.robolectric.RuntimeEnvironment.getApplication().getSystemService(ConnectivityManager::class.java)
        manager.activeNetwork?.let { network ->
            callback.onAvailable(network)
            manager.getNetworkCapabilities(network)?.let { callback.onCapabilitiesChanged(network, it) }
            callback.onBlockedStatusChanged(network, false)
        }
        networkRegistrations.incrementAndGet()
        TestPulse.pulse()
    }
}

/** The OS side of "the service stopped itself": the shadow pulses the tests after it recorded `stopSelf`. */
@Implements(Service::class)
class PulsingService : ShadowService() {
    @Implementation
    override fun stopSelf() {
        super.stopSelf()
        TestPulse.pulse()
    }
}

/** The OS value of the network: it goes through the one callback the status of the process registered. */
internal suspend fun osNetwork(online: Boolean, transport: Int? = null, network: android.net.Network? = null) {
    val manager = org.robolectric.RuntimeEnvironment.getApplication().getSystemService(android.content.Context.CONNECTIVITY_SERVICE) as ConnectivityManager
    val network = network ?: manager.activeNetwork!!
    val capabilities = org.robolectric.shadows.ShadowNetworkCapabilities.newInstance()
    if (transport != null) org.robolectric.Shadows.shadowOf(capabilities).addTransportType(transport)
    if (online) org.robolectric.Shadows.shadowOf(capabilities).addCapability(android.net.NetworkCapabilities.NET_CAPABILITY_VALIDATED)
    val shadow = org.robolectric.Shadows.shadowOf(manager)
    shadow.setNetworkCapabilities(network, capabilities)
    eventually("the core started the network observer") { shadow.networkCallbacks.size == 1 }
    val callback = shadow.networkCallbacks.single()
    callback.onAvailable(network)
    callback.onCapabilitiesChanged(network, capabilities)
    callback.onBlockedStatusChanged(network, false)
}
