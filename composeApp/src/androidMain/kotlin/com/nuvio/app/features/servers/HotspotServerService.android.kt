package com.nuvio.app.features.servers

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import android.os.IBinder
import android.os.PowerManager

internal class HotspotServerService : Service() {
    private var wakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP) {
            HotspotStreamServer.activeInstance?.stop()
            releaseLocks()
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
            return START_NOT_STICKY
        }
        val server = HotspotStreamServer.getOrCreate(applicationContext)
        server.start()
        acquireLocks()
        val notif = buildNotification(server.manifestUrl() ?: "Ready on port ${HotspotStreamServer.DEFAULT_PORT}")
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                startForeground(NOTIF_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_MEDIA_PLAYBACK)
            } else startForeground(NOTIF_ID, notif)
        } catch (_: Throwable) {}
        return START_STICKY
    }

    override fun onDestroy() {
        HotspotStreamServer.activeInstance?.stop()
        releaseLocks()
        super.onDestroy()
    }

    private fun acquireLocks() {
        if (wakeLock?.isHeld != true) {
            val pm = getSystemService(Context.POWER_SERVICE) as? PowerManager
            wakeLock = pm?.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "Nuvio::HotspotServerWake")?.apply {
                setReferenceCounted(false); acquire(12 * 60 * 60 * 1000L)
            }
        }
        if (wifiLock?.isHeld != true) {
            val wm = applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
            @Suppress("DEPRECATION")
            val mode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) WifiManager.WIFI_MODE_FULL_LOW_LATENCY
            else WifiManager.WIFI_MODE_FULL_HIGH_PERF
            wifiLock = wm?.createWifiLock(mode, "Nuvio::HotspotServerWifi")?.apply {
                setReferenceCounted(false); acquire()
            }
        }
    }

    private fun releaseLocks() {
        try { if (wakeLock?.isHeld == true) wakeLock?.release() } catch (_: Throwable) {}
        wakeLock = null
        try { if (wifiLock?.isHeld == true) wifiLock?.release() } catch (_: Throwable) {}
        wifiLock = null
    }

    private fun buildNotification(text: String): Notification {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            nm.createNotificationChannel(
                NotificationChannel(CHANNEL_ID, "S26U Local Downloads Server", NotificationManager.IMPORTANCE_LOW)
                    .apply { description = "Serves downloaded Nuvio videos over local Wi-Fi or hotspot." }
            )
        }
        val stopIntent = Intent(this, HotspotServerService::class.java).apply { action = ACTION_STOP }
        val flags = PendingIntent.FLAG_UPDATE_CURRENT or
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) PendingIntent.FLAG_IMMUTABLE else 0
        val stopPending = PendingIntent.getService(this, 1001, stopIntent, flags)
        @Suppress("DEPRECATION")
        val builder = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) Notification.Builder(this, CHANNEL_ID)
        else Notification.Builder(this)
        return builder
            .setSmallIcon(android.R.drawable.stat_sys_upload_done)
            .setContentTitle("S26U Local Server Running")
            .setContentText(text)
            .setOngoing(true)
            .addAction(Notification.Action.Builder(android.R.drawable.ic_menu_close_clear_cancel, "Stop", stopPending).build())
            .build()
    }

    companion object {
        private const val CHANNEL_ID = "nuvio_hotspot_server"
        private const val NOTIF_ID = 8765
        const val ACTION_STOP = "com.nuvio.app.action.STOP_HOTSPOT_SERVER"
        fun start(context: Context) {
            val appCtx = context.applicationContext
            val intent = Intent(appCtx, HotspotServerService::class.java)
            try {
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) appCtx.startForegroundService(intent)
                else appCtx.startService(intent)
            } catch (_: Throwable) { HotspotStreamServer.getOrCreate(appCtx).start() }
        }
        fun stop(context: Context) {
            val appCtx = context.applicationContext
            try { appCtx.stopService(Intent(appCtx, HotspotServerService::class.java)) } catch (_: Throwable) {}
            HotspotStreamServer.activeInstance?.stop()
        }
    }
}
