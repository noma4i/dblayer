package com.noma4i.dblayer

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.os.Build
import java.util.concurrent.atomic.AtomicInteger

internal object Reachability {
    /** Reports the physical path with ordinary access as one pair at once and on every change until the returned stop runs. From API 29 a new default `Network` handle keeps the last physical path with access denied until its own capabilities arrive; the network number then grows with them. Ordinary access needs a validated path and, from API 29, an explicit unblock of the current handle. */
    fun observe(context: Context, changed: (NetworkPath, Boolean) -> Unit): () -> Unit {
        val service = context.applicationContext.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) return observeConnectivity(context.applicationContext, service, changed)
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

    /** Below API 29 there is no blocked status: every connectivity change samples the active network. The first caller of `sample` reads and reports for the callers that arrive while it runs, so an older sample never follows a newer one. */
    @Suppress("DEPRECATION")
    private fun observeConnectivity(app: Context, service: ConnectivityManager, changed: (NetworkPath, Boolean) -> Unit): () -> Unit {
        var current: Network? = null
        var number = 0UL
        var reported: NetworkPath? = null
        val pending = AtomicInteger()
        fun sample() {
            if (pending.getAndIncrement() != 0) return
            do {
                val active = service.activeNetwork
                if (active != null && active != current) number += 1UL
                current = active
                val capabilities = active?.let(service::getNetworkCapabilities)
                val online = validated(capabilities)
                val path = NetworkPath(online, if (online) kind(capabilities) else NetworkKind.NONE, number)
                if (path != reported) {
                    reported = path
                    changed(path, online)
                }
            } while (pending.decrementAndGet() != 0)
        }
        val receiver = object : BroadcastReceiver() {
            override fun onReceive(context: Context, intent: Intent) = sample()
        }
        app.registerReceiver(receiver, IntentFilter(ConnectivityManager.CONNECTIVITY_ACTION))
        sample()
        return { app.unregisterReceiver(receiver) }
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
