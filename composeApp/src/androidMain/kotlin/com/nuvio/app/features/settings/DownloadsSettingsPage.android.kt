package com.nuvio.app.features.settings

import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import com.nuvio.app.features.servers.HotspotServerService
import kotlinx.coroutines.delay

import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.widget.Toast
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.remember
import androidx.compose.ui.platform.LocalContext
import com.nuvio.app.features.servers.HotspotStreamServer

@Composable
internal actual fun DownloadLocationPicker(
    onLocationSelected: (uri: String) -> Unit,
    onDismiss: () -> Unit,
) {
    val context = LocalContext.current
    val launcher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.OpenDocumentTree()
    ) { uri ->
        if (uri != null) {
            val persisted = runCatching {
                context.contentResolver.takePersistableUriPermission(
                    uri,
                    Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION
                )
            }.isSuccess
            if (persisted) onLocationSelected(uri.toString())
        }
        onDismiss()
    }

    LaunchedEffect(Unit) {
        launcher.launch(null)
    }
}

internal actual fun formatUriForDisplay(uri: String): String {
    val androidUri = android.net.Uri.parse(uri)
    return androidUri.path?.substringAfterLast(':') ?: uri
}

@Composable
internal actual fun LocalAddonServerRow(isTablet: Boolean) {
    val context = LocalContext.current
    var running by remember { mutableStateOf(HotspotStreamServer.activeInstance?.isRunning() == true) }
    var count by remember { mutableStateOf(HotspotStreamServer.activeInstance?.downloadCount() ?: 0) }
    var manifestUrl by remember { mutableStateOf(HotspotStreamServer.activeInstance?.manifestUrl()) }
    var portalUrl by remember { mutableStateOf(HotspotStreamServer.activeInstance?.portalUrl()) }

    LaunchedEffect(Unit) {
        while (true) {
            val srv = HotspotStreamServer.activeInstance
            running = srv?.isRunning() == true
            count = srv?.downloadCount() ?: 0
            manifestUrl = srv?.manifestUrl()
            portalUrl = srv?.portalUrl()
            delay(2000L)
        }
    }

    SettingsClickableRow(
        title = if (running) "S26U Server: ON ($count ready) — Tap to Stop" else "S26U Server: OFF — Tap to Start",
        isTablet = isTablet,
        onClick = {
            if (running) {
                HotspotServerService.stop(context); running = false
                Toast.makeText(context, "S26U server stopped", Toast.LENGTH_SHORT).show()
            } else {
                HotspotServerService.start(context)
                val srv = HotspotStreamServer.getOrCreate(context)
                running = srv.isRunning(); manifestUrl = srv.manifestUrl()
                portalUrl = srv.portalUrl(); count = srv.downloadCount()
                Toast.makeText(context, "S26U server started", Toast.LENGTH_SHORT).show()
            }
        },
    )
    SettingsGroupDivider(isTablet = isTablet)
    SettingsClickableRow(
        title = if (manifestUrl != null) "Copy Addon URL: $manifestUrl" else "Copy Addon URL (turn on Wi-Fi or Hotspot)",
        isTablet = isTablet,
        onClick = {
            val url = HotspotStreamServer.getOrCreate(context).manifestUrl()
            if (url != null) {
                (context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager)
                    ?.setPrimaryClip(ClipData.newPlainText("Nuvio Local Addon URL", url))
                Toast.makeText(context, "Copied: $url", Toast.LENGTH_SHORT).show()
            } else Toast.makeText(context, "No Wi-Fi or hotspot IP detected", Toast.LENGTH_SHORT).show()
        },
    )
    SettingsGroupDivider(isTablet = isTablet)
    SettingsClickableRow(
        title = if (portalUrl != null) "Copy Browser/Infuse/VLC Portal: $portalUrl" else "Copy Portal URL (port ${HotspotStreamServer.DEFAULT_PORT})",
        isTablet = isTablet,
        onClick = {
            val url = HotspotStreamServer.getOrCreate(context).portalUrl()
            if (url != null) {
                (context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager)
                    ?.setPrimaryClip(ClipData.newPlainText("Nuvio Local Portal URL", url))
                Toast.makeText(context, "Copied: $url", Toast.LENGTH_SHORT).show()
            } else Toast.makeText(context, "No Wi-Fi or hotspot IP detected", Toast.LENGTH_SHORT).show()
        },
    )
}

