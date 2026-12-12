package com.noma4i.dblayer

import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import org.junit.Assert.assertEquals
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config
import org.robolectric.shadows.ShadowNetwork
import org.robolectric.shadows.ShadowNetworkCapabilities

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [35])
class DefaultNetworkAccessTest {
    @Test fun blockedWifiCannotResumeUntilItsOwnUnblock() {
        val context = RuntimeEnvironment.getApplication()
        val manager = context.getSystemService(ConnectivityManager::class.java)
        val states = mutableListOf<Pair<Boolean, Boolean>>()
        val stop = Reachability.observe(context) { path, allowed -> states.add(path.online to allowed) }
        try {
            val callback = shadowOf(manager).networkCallbacks.single()
            val old = ShadowNetwork.newInstance(42)
            val next = ShadowNetwork.newInstance(43)
            val wifi = ShadowNetworkCapabilities.newInstance()
            shadowOf(wifi).addCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED)
            callback.onAvailable(old)
            callback.onBlockedStatusChanged(old, false)
            callback.onCapabilitiesChanged(old, wifi)
            callback.onAvailable(next)
            assertEquals(true to false, states.last())
            callback.onBlockedStatusChanged(next, true)
            callback.onCapabilitiesChanged(next, wifi)
            callback.onBlockedStatusChanged(old, false)
            callback.onLost(old)
            callback.onBlockedStatusChanged(next, false)
            callback.onLost(next)
            assertEquals(true to false, states[states.lastIndex - 2])
            assertEquals(true to true, states[states.lastIndex - 1])
            assertEquals(false to false, states.last())
        } finally {
            stop()
        }
    }
}
