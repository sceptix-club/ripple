package com.example.ripple.playground

import android.Manifest.permission.*
import android.app.Activity
import android.content.pm.PackageManager.PERMISSION_GRANTED
import android.os.Build
import android.os.Bundle
import android.widget.*
import com.google.android.gms.nearby.Nearby
import com.google.android.gms.nearby.connection.*
import java.security.MessageDigest
import java.security.SecureRandom

/** Visible, manually paired F13 trial. Only synthetic PING/PONG traffic is allowed. */
class DesktopTrialActivity : Activity() {
    private val client by lazy { Nearby.getConnectionsClient(this) }
    private val service = "com.ripple.mesh"
    private lateinit var status: TextView
    private lateinit var action: Button
    private var generation = 0

    override fun onCreate(state: Bundle?) {
        super.onCreate(state)
        status = TextView(this).apply { textSize = 20f }
        action = Button(this)
        setContentView(LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(48, 100, 48, 48)
            addView(status)
            addView(action)
            addView(Button(context).apply {
                text = "Stop or reject"
                setOnClickListener { reset("Stopped") }
            })
        })
        reset("Start the desktop helper first.")
    }

    private fun reset(reason: String) {
        generation++
        client.stopDiscovery()
        client.stopAllEndpoints()
        status.text = reason
        action.text = "Find desktop"
        action.isEnabled = true
        action.setOnClickListener {
            val permissions = buildList {
                if (Build.VERSION.SDK_INT < 33) addAll(listOf(ACCESS_COARSE_LOCATION, ACCESS_FINE_LOCATION))
                if (Build.VERSION.SDK_INT >= 31) addAll(listOf(BLUETOOTH_SCAN, BLUETOOTH_CONNECT, BLUETOOTH_ADVERTISE))
                if (Build.VERSION.SDK_INT >= 33) add(NEARBY_WIFI_DEVICES)
                if (Build.VERSION.SDK_INT >= 37) add(ACCESS_LOCAL_NETWORK)
            }.filter { checkSelfPermission(it) != PERMISSION_GRANTED }
            if (permissions.isEmpty()) discover()
            else requestPermissions(permissions.toTypedArray(), 13)
        }
    }

    override fun onRequestPermissionsResult(code: Int, permissions: Array<out String>, results: IntArray) {
        super.onRequestPermissionsResult(code, permissions, results)
        if (code == 13) status.text = if (results.isNotEmpty() && results.all { it == PERMISSION_GRANTED })
            "Permissions granted. Tap Find desktop." else "Nearby permissions required."
    }

    override fun onStop() {
        reset("Trial stopped. Pair again to reconnect.")
        super.onStop()
    }

    private fun discover() {
        val session = ++generation
        action.isEnabled = false
        status.text = "Searching for the desktop…"
        var selected = false
        fun fail(reason: String) { if (generation == session) reset(reason) }
        status.postDelayed({ fail("Trial timed out. Check radios and try again.") }, 60000)
        val ping = byteArrayOf(0, 0, 0, 6, 1, 3) + SecureRandom().generateSeed(4)
        val pong = ping.copyOf().also { it[5] = 4 }
        var outgoing: Payload? = null
        var received = false
        var written = false
        fun checkResult() {
            if (received && written) fail("Passed. PING sent and matching PONG received.")
        }
        val payloads = object : PayloadCallback() {
            override fun onPayloadReceived(endpoint: String, payload: Payload) {
                if (generation != session || outgoing == null) return
                if (payload.type != Payload.Type.BYTES || !pong.contentEquals(payload.asBytes())) {
                    fail("Unexpected reply")
                    return
                }
                received = true
                checkResult()
            }
            override fun onPayloadTransferUpdate(endpoint: String, update: PayloadTransferUpdate) {
                if (generation != session || update.payloadId != outgoing?.id) return
                when (update.status) {
                    PayloadTransferUpdate.Status.SUCCESS -> { written = true; checkResult() }
                    PayloadTransferUpdate.Status.FAILURE, PayloadTransferUpdate.Status.CANCELED -> fail("Write failed")
                }
            }
        }
        val lifecycle = object : ConnectionLifecycleCallback() {
            override fun onConnectionInitiated(endpoint: String, info: ConnectionInfo) {
                if (generation != session) return
                val token: ByteArray? = info.rawAuthenticationToken
                if (token == null || token.isEmpty()) return fail("Missing authentication token")
                val code = MessageDigest.getInstance("SHA-256").digest(token).take(4)
                    .joinToString("") { "%02x".format(it) }
                status.text = "Compare $code with the PC. Reject if different."
                action.text = "Codes match"
                action.isEnabled = true
                action.setOnClickListener {
                    if (generation == session) {
                        action.isEnabled = false
                        client.acceptConnection(endpoint, payloads).addOnFailureListener { fail("Acceptance failed") }
                    }
                }
            }
            override fun onConnectionResult(endpoint: String, result: ConnectionResolution) {
                if (generation != session) return
                if (!result.status.isSuccess) return fail("Connection failed or rejected")
                status.text = "Waiting for matching PONG…"
                val payload = Payload.fromBytes(ping)
                outgoing = payload
                client.sendPayload(endpoint, payload).addOnFailureListener { fail("Send failed") }
            }
            override fun onDisconnected(endpoint: String) = fail("Disconnected. Pair again.")
        }
        val discovery = object : EndpointDiscoveryCallback() {
            override fun onEndpointFound(endpoint: String, info: DiscoveredEndpointInfo) {
                if (generation != session || selected || info.endpointName != "Ripple-F13") return
                selected = true
                client.stopDiscovery()
                client.requestConnection("Ripple-Trial", endpoint, lifecycle)
                    .addOnFailureListener { fail("Connection request failed") }
            }
            override fun onEndpointLost(endpoint: String) = Unit
        }
        client.startDiscovery(service, discovery, DiscoveryOptions.Builder().setStrategy(Strategy.P2P_CLUSTER).build())
            .addOnFailureListener { fail("Discovery failed. Check Play services, permissions and radios.") }
    }
}
