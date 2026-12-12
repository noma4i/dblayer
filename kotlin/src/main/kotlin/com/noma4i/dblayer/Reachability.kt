package com.noma4i.dblayer

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities

internal object Reachability {
    /** Reports the physical path with ordinary access as one pair at once and on every change until the returned stop runs. A new default `Network` handle keeps the last physical path with access denied until its own capabilities arrive; the network number then grows with them. Ordinary access needs a validated path and an explicit unblock of the current handle. */
    fun observe(context: Context, changed: (NetworkPath, Boolean) -> Unit): () -> Unit {
        val service = context.applicationContext.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
        var current: Network? = null
        var awaitingCapabilities = false
        var unblocked = false
        var number = 0UL
        var path = NetworkPath(false, NetworkKind.NONE, number)
        fun publish() {
            changed(path, path.online && !awaitingCapabilities && unblocked)
        }
        fun observed(capabilities: NetworkCapabilities?) {
            val online = validated(capabilities)
            path = NetworkPath(online, if (online) kind(capabilities) else NetworkKind.NONE, number)
        }
        val active = service.activeNetwork
        if (active != null) {
            current = active
            number = 1UL
            observed(service.getNetworkCapabilities(active))
        }
        publish()
        val callback = object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) {
                if (network == current) return
                current = network
                awaitingCapabilities = true
                unblocked = false
                publish()
            }

            override fun onBlockedStatusChanged(network: Network, blocked: Boolean) {
                if (network != current || unblocked == !blocked) return
                unblocked = !blocked
                publish()
            }

            override fun onCapabilitiesChanged(network: Network, capabilities: NetworkCapabilities) {
                if (network != current) return
                if (awaitingCapabilities) {
                    awaitingCapabilities = false
                    number += 1UL
                }
                observed(capabilities)
                publish()
            }

            override fun onLost(network: Network) {
                if (network != current) return
                current = null
                awaitingCapabilities = false
                unblocked = false
                observed(null)
                publish()
            }
        }
        service.registerDefaultNetworkCallback(callback)
        return { service.unregisterNetworkCallback(callback) }
    }

    private fun validated(capabilities: NetworkCapabilities?): Boolean = capabilities?.hasCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED) == true

    private fun kind(capabilities: NetworkCapabilities?): NetworkKind = when {
        capabilities?.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) == true -> NetworkKind.WIFI
        capabilities?.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) == true -> NetworkKind.CELLULAR
        else -> NetworkKind.OTHER
    }
}

/** The OS observers the core starts after `open` and stops in `Closing`: each OS value goes to the sink as it comes. */
internal class SystemObservers(private val context: Context) : PlatformObserver {
    private var stops: List<() -> Unit> = emptyList()

    override fun start(sink: OnlineSink) {
        val registration = sink.registerForeground()
        stops = listOf(
            ForegroundEvents.observe(background = { sink.enterBackground(registration) }) { sink.enterForeground(registration) },
            PowerSaving.observe(context) { sink.setPowerSaving(it) },
        )
    }

    override fun stop() {
        stops.forEach { it() }
        stops = emptyList()
    }
}

/** The observer of `NetworkStatus`: the core starts it once per process and never stops it. */
internal class StatusObserver(private val context: Context) : PlatformObserver {
    override fun start(sink: OnlineSink) {
        Reachability.observe(context) { path, access -> sink.setAccessPath(path, access) }
    }

    override fun stop() {}
}
