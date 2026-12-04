package com.nuvio.app.features.settings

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
    val server = remember { HotspotStreamServer.activeInstance }
    val manifestUrl = remember(server) { server?.manifestUrl() }
    val description = manifestUrl
        ?: "Connect to Wi-Fi or hotspot to get local addon URL (port ${HotspotStreamServer.DEFAULT_PORT})"

    SettingsClickableRow(
        title = if (manifestUrl != null) "Local LAN Stremio Addon ($manifestUrl)" else "Local LAN Stremio Addon",
        isTablet = isTablet,
        onClick = {
            if (manifestUrl != null) {
                val clipboard = context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager
                clipboard?.setPrimaryClip(ClipData.newPlainText("Nuvio Local Addon URL", manifestUrl))
                Toast.makeText(context, "Copied: $manifestUrl", Toast.LENGTH_SHORT).show()
            } else {
                Toast.makeText(context, "No local Wi-Fi or hotspot IP detected", Toast.LENGTH_SHORT).show()
            }
        },
    )
}
