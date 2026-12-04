package com.nuvio.app.features.servers

import android.content.Context
import android.net.Uri
import android.webkit.MimeTypeMap
import com.nuvio.app.features.downloads.DownloadItem
import com.nuvio.app.features.downloads.DownloadStatus
import com.nuvio.app.features.downloads.DownloadsCodec
import com.nuvio.app.features.downloads.DownloadsPlatformDownloader
import com.nuvio.app.features.downloads.DownloadsStorage
import java.io.BufferedOutputStream
import java.io.BufferedReader
import java.io.File
import java.io.InputStream
import java.io.InputStreamReader
import java.net.Inet4Address
import java.net.InetAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.net.Socket
import java.net.URLDecoder
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json

internal class HotspotStreamServer(
    private val appContext: Context,
    private val port: Int = DEFAULT_PORT,
) {
    private val running = AtomicBoolean(false)
    private val executor = Executors.newCachedThreadPool()
    private val mediaEntries = ConcurrentHashMap<String, MediaEntry>()
    private var serverSocket: ServerSocket? = null

    init {
        activeInstance = this
    }

    data class MediaEntry(
        val id: String,
        val uriString: String,
        val displayName: String,
    )

    @Serializable
    private data class StremioStream(
        val name: String,
        val title: String,
        val url: String,
    )

    @Serializable
    private data class StremioStreamsResponse(
        val streams: List<StremioStream>,
    )

    fun registerMedia(entries: List<MediaEntry>) {
        mediaEntries.clear()
        entries.forEach { mediaEntries[it.id] = it }
    }

    fun hotspotIpAddress(): String? {
        val interfaces = NetworkInterface.getNetworkInterfaces() ?: return null
        val hotspotIps = mutableListOf<String>()
        val lanIps = mutableListOf<String>()
        val fallbackIps = mutableListOf<String>()
        for (intf in interfaces) {
            if (!intf.isUp || intf.isLoopback) continue
            val name = intf.name.lowercase()
            if (name.startsWith("tun") || name.startsWith("ppp") || name.startsWith("rmnet") || name.startsWith("ccmni")) continue
            val addresses = intf.inetAddresses
            while (addresses.hasMoreElements()) {
                val addr: InetAddress = addresses.nextElement()
                if (addr is Inet4Address && !addr.isLoopbackAddress && !addr.isLinkLocalAddress) {
                    val ip = addr.hostAddress ?: continue
                    when {
                        name.contains("swlan") || name.contains("ap") || name.contains("softap") || ip.startsWith("192.168.43.") || ip.startsWith("172.20.10.") -> hotspotIps.add(ip)
                        name.contains("wlan") || name.contains("eth") || name.contains("rndis") -> lanIps.add(ip)
                        else -> fallbackIps.add(ip)
                    }
                }
            }
        }
        return hotspotIps.firstOrNull() ?: lanIps.firstOrNull() ?: fallbackIps.firstOrNull()
    }

    fun baseUrl(): String? {
        val ip = hotspotIpAddress() ?: return null
        return "http://$ip:$port"
    }

    fun manifestUrl(): String? {
        val base = baseUrl() ?: return null
        return "$base/manifest.json"
    }

    fun streamUrl(mediaId: String): String? {
        val base = baseUrl() ?: return null
        return "$base/media/$mediaId"
    }

    fun start(): Boolean {
        if (running.get()) return true
        val socket = try {
            ServerSocket(port, 16, InetAddress.getByName("0.0.0.0")).apply {
                reuseAddress = true
            }
        } catch (_: Exception) {
            return false
        }
        serverSocket = socket
        running.set(true)

        executor.execute {
            while (running.get()) {
                try {
                    val client = socket.accept()
                    executor.execute { handleClient(client) }
                } catch (_: Exception) {
                    if (!running.get()) break
                }
            }
        }
        return true
    }

    fun stop() {
        running.set(false)
        try {
            serverSocket?.close()
        } catch (_: Exception) {
        }
        serverSocket = null
    }

    private fun handleClient(socket: Socket) {
        socket.use { client ->
            client.soTimeout = 30_000
            val reader = BufferedReader(InputStreamReader(client.getInputStream(), Charsets.ISO_8859_1))
            val requestLine = reader.readLine() ?: return
            val parts = requestLine.split(" ")
            if (parts.size < 2) return
            val method = parts[0].uppercase()
            val rawPath = URLDecoder.decode(parts[1].substringBefore("?"), "UTF-8")

            var rangeHeader: String? = null
            var hostHeader: String? = null
            while (true) {
                val line = reader.readLine() ?: break
                if (line.isEmpty()) break
                when {
                    line.startsWith("Range:", ignoreCase = true) -> {
                        rangeHeader = line.substringAfter(":").trim()
                    }
                    line.startsWith("Host:", ignoreCase = true) -> {
                        hostHeader = line.substringAfter(":").trim()
                    }
                }
            }

            if (method == "OPTIONS") {
                writeJsonResponse(client, 200, "OK", "{}", headOnly = true)
                return
            }

            if (method != "GET" && method != "HEAD") {
                writeSimpleResponse(client, 405, "Method Not Allowed", "Method Not Allowed", method == "HEAD")
                return
            }

            if (rawPath == "/health") {
                writeJsonResponse(client, 200, "OK", """{"status":"ok"}""", method == "HEAD")
                return
            }

            if (rawPath == "/manifest.json") {
                writeJsonResponse(client, 200, "OK", buildManifestJson(), method == "HEAD")
                return
            }

            val resolvedBase = resolveRequestBaseUrl(hostHeader)

            if (rawPath.startsWith("/stream/movie/") && rawPath.endsWith(".json")) {
                val movieId = java.net.URLDecoder.decode(rawPath.removePrefix("/stream/movie/").removeSuffix(".json"), "UTF-8")
                val payload = json.encodeToString(StremioStreamsResponse(findMovieStreams(movieId, resolvedBase)))
                writeJsonResponse(client, 200, "OK", payload, method == "HEAD")
                return
            }

            if (rawPath.startsWith("/stream/series/") && rawPath.endsWith(".json")) {
                val seriesId = java.net.URLDecoder.decode(rawPath.removePrefix("/stream/series/").removeSuffix(".json"), "UTF-8")
                val payload = json.encodeToString(StremioStreamsResponse(findSeriesStreams(seriesId, resolvedBase)))
                writeJsonResponse(client, 200, "OK", payload, method == "HEAD")
                return
            }

            val mediaId = rawPath.removePrefix("/media/").takeIf { rawPath.startsWith("/media/") && it.isNotBlank() }
            val entry = mediaId?.let { resolveMediaEntry(it) }
            if (entry == null) {
                writeSimpleResponse(client, 404, "Not Found", "Media not found", method == "HEAD")
                return
            }

            serveMedia(client, entry, rangeHeader, headOnly = method == "HEAD")
        }
    }

    private fun resolveRequestBaseUrl(hostHeader: String?): String {
        if (!hostHeader.isNullOrBlank()) {
            val host = hostHeader.substringBefore(':')
            if (host != "127.0.0.1" && host != "localhost") {
                return "http://$hostHeader"
            }
        }
        return baseUrl() ?: "http://127.0.0.1:$port"
    }

    private fun loadCompletedDownloads(): List<DownloadItem> {
        val payload = DownloadsStorage.loadPayload() ?: return emptyList()
        return runCatching {
            DownloadsCodec.decodePayload(payload).items.filter { item ->
                item.status == DownloadStatus.Completed &&
                    DownloadsPlatformDownloader.resolveLocalFileUri(item.localFileUri, item.fileName) != null
            }
        }.getOrDefault(emptyList())
    }

    private fun resolveMediaEntry(mediaId: String): MediaEntry? {
        mediaEntries[mediaId]?.let { return it }
        val item = loadCompletedDownloads().firstOrNull { it.id == mediaId } ?: return null
        val resolvedUri = DownloadsPlatformDownloader.resolveLocalFileUri(item.localFileUri, item.fileName)
            ?: return null
        return MediaEntry(
            id = item.id,
            uriString = resolvedUri,
            displayName = item.fileName,
        ).also { mediaEntries[item.id] = it }
    }

    private fun buildManifestJson(): String {
        val count = loadCompletedDownloads().size
        return """
            {
              "id": "org.nuvio.s26u.hotspot.downloads",
              "version": "1.0.0",
              "name": "S26U Local Downloads",
              "description": "Play downloaded movies and episodes from S26 Ultra over local Wi-Fi/hotspot ($count ready).",
              "types": ["movie", "series"],
              "idPrefixes": ["tt", "tmdb:", "kitsu:"],
              "resources": ["stream"],
              "catalogs": []
            }
        """.trimIndent()
    }

    private fun findMovieStreams(movieId: String, base: String): List<StremioStream> {
        val target = movieId.trim().lowercase()
        return loadCompletedDownloads()
            .filter { !it.isEpisode }
            .filter { item ->
                val keys = setOf(
                    item.parentMetaId.trim().lowercase(),
                    item.videoId.trim().lowercase(),
                    item.id.trim().lowercase(),
                )
                target in keys
            }
            .map { item ->
                StremioStream(
                    name = "S26U LAN\n0 Data",
                    title = formatStreamTitle(item),
                    url = "$base/media/${item.id}",
                )
            }
    }

    private fun findSeriesStreams(seriesRequestId: String, base: String): List<StremioStream> {
        val parts = seriesRequestId.split(":")
        if (parts.size < 3) return emptyList()
        val episode = parts.last().toIntOrNull() ?: return emptyList()
        val season = parts[parts.size - 2].toIntOrNull() ?: return emptyList()
        val seriesId = parts.dropLast(2).joinToString(":").trim().lowercase()

        return loadCompletedDownloads()
            .filter { it.isEpisode && it.seasonNumber == season && it.episodeNumber == episode }
            .filter { item ->
                val keys = setOf(
                    item.parentMetaId.trim().lowercase(),
                    item.videoId.substringBefore(':').trim().lowercase(),
                    item.id.substringBefore(':').trim().lowercase(),
                    item.id.trim().lowercase(),
                )
                seriesId in keys
            }
            .map { item ->
                StremioStream(
                    name = "S26U LAN\n0 Data",
                    title = formatStreamTitle(item),
                    url = "$base/media/${item.id}",
                )
            }
    }

    private fun formatStreamTitle(item: DownloadItem): String {
        val sizeText = item.totalBytes?.takeIf { it > 0L }?.let { bytes ->
            val mb = bytes / (1024.0 * 1024.0)
            if (mb >= 1024.0) String.format("%.2f GB", mb / 1024.0) else String.format("%.0f MB", mb)
        }
        return listOfNotNull(
            item.streamTitle.takeIf { it.isNotBlank() },
            item.streamSubtitle?.takeIf { it.isNotBlank() },
            sizeText,
            "Local Wi-Fi/Hotspot",
        ).joinToString(" • ")
    }

    private fun serveMedia(
        client: Socket,
        entry: MediaEntry,
        rangeHeader: String?,
        headOnly: Boolean,
    ) {
        val totalLength = resolveContentLength(entry.uriString)
        val mimeType = guessMimeType(entry.displayName, entry.uriString)

        var startByte = 0L
        var endByte = if (totalLength > 0L) totalLength - 1L else -1L
        var isPartial = false

        if (rangeHeader != null && rangeHeader.startsWith("bytes=") && totalLength > 0L) {
            val spec = rangeHeader.removePrefix("bytes=").substringBefore(",").trim()
            val dashIdx = spec.indexOf('-')
            if (dashIdx >= 0) {
                val startPart = spec.substring(0, dashIdx).trim()
                val endPart = spec.substring(dashIdx + 1).trim()
                if (startPart.isEmpty() && endPart.isNotEmpty()) {
                    val suffixLen = endPart.toLongOrNull() ?: 0L
                    if (suffixLen > 0L) {
                        startByte = (totalLength - suffixLen).coerceAtLeast(0L)
                        endByte = totalLength - 1L
                        isPartial = true
                    }
                } else if (startPart.isNotEmpty()) {
                    startByte = startPart.toLongOrNull() ?: 0L
                    endByte = if (endPart.isNotEmpty()) {
                        (endPart.toLongOrNull() ?: (totalLength - 1L)).coerceAtMost(totalLength - 1L)
                    } else {
                        totalLength - 1L
                    }
                    if (startByte > endByte || startByte < 0L) {
                        writeSimpleResponse(client, 416, "Range Not Satisfiable", "Invalid range", headOnly)
                        return
                    }
                    isPartial = true
                }
            }
        }

        val contentLength = if (totalLength > 0L && endByte >= startByte) {
            endByte - startByte + 1L
        } else {
            -1L
        }

        val out = BufferedOutputStream(client.getOutputStream(), 64 * 1024)
        val statusLine = if (isPartial) {
            "HTTP/1.1 206 Partial Content"
        } else {
            "HTTP/1.1 200 OK"
        }

        val headers = buildString {
            append(statusLine).append("\r\n")
            append("Content-Type: ").append(mimeType).append("\r\n")
            append("Accept-Ranges: bytes\r\n")
            append("Access-Control-Allow-Origin: *\r\n")
            append("Connection: close\r\n")
            if (isPartial && totalLength > 0L) {
                append("Content-Range: bytes ").append(startByte).append("-").append(endByte)
                    .append("/").append(totalLength).append("\r\n")
            }
            if (contentLength >= 0L) {
                append("Content-Length: ").append(contentLength).append("\r\n")
            }
            append("\r\n")
        }
        out.write(headers.toByteArray(Charsets.ISO_8859_1))
        if (headOnly) {
            out.flush()
            return
        }

        openStreamAt(entry.uriString, startByte)?.use { input ->
            val buffer = ByteArray(64 * 1024)
            var remaining = contentLength
            while (true) {
                val toRead = if (remaining >= 0L) {
                    if (remaining == 0L) break
                    minOf(buffer.size.toLong(), remaining).toInt()
                } else {
                    buffer.size
                }
                val read = input.read(buffer, 0, toRead)
                if (read <= 0) break
                out.write(buffer, 0, read)
                if (remaining >= 0L) remaining -= read.toLong()
            }
            out.flush()
        }
    }

    private fun resolveContentLength(uriString: String): Long {
        if (uriString.startsWith("file://") || uriString.startsWith("/")) {
            val path = uriString.removePrefix("file://")
            val file = File(path)
            if (file.exists() && file.isFile) return file.length()
        }
        return try {
            val uri = Uri.parse(uriString)
            appContext.contentResolver.openAssetFileDescriptor(uri, "r")?.use { afd ->
                afd.length.takeIf { it > 0L } ?: -1L
            } ?: -1L
        } catch (_: Exception) {
            -1L
        }
    }

    private fun openStreamAt(uriString: String, offset: Long): InputStream? {
        val stream: InputStream? = if (uriString.startsWith("file://") || uriString.startsWith("/")) {
            val path = uriString.removePrefix("file://")
            val file = File(path)
            if (file.exists() && file.isFile) file.inputStream() else null
        } else {
            try {
                appContext.contentResolver.openInputStream(Uri.parse(uriString))
            } catch (_: Exception) {
                null
            }
        } ?: return null

        val nonNullStream = stream ?: return null
        var toSkip = offset
        while (toSkip > 0L) {
            val skipped = nonNullStream.skip(toSkip)
            if (skipped <= 0L) {
                if (nonNullStream.read() == -1) break
                toSkip -= 1L
            } else {
                toSkip -= skipped
            }
        }
        return stream
    }

    private fun guessMimeType(displayName: String, uriString: String): String {
        val ext = displayName.substringAfterLast('.', "").lowercase()
            .ifBlank { uriString.substringAfterLast('.', "").lowercase() }
        return when (ext) {
            "mp4", "m4v" -> "video/mp4"
            "mkv" -> "video/x-matroska"
            "webm" -> "video/webm"
            "avi" -> "video/x-msvideo"
            "mov" -> "video/quicktime"
            "ts", "m2ts" -> "video/mp2t"
            else -> MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext) ?: "application/octet-stream"
        }
    }

    private fun writeJsonResponse(
        client: Socket,
        code: Int,
        status: String,
        body: String,
        headOnly: Boolean,
    ) {
        val bytes = body.toByteArray(Charsets.UTF_8)
        val header = "HTTP/1.1 $code $status\r\n" +
            "Content-Type: application/json; charset=utf-8\r\n" +
            "Access-Control-Allow-Origin: *\r\n" +
            "Content-Length: ${bytes.size}\r\n" +
            "Connection: close\r\n\r\n"
        val out = BufferedOutputStream(client.getOutputStream())
        out.write(header.toByteArray(Charsets.ISO_8859_1))
        if (!headOnly) out.write(bytes)
        out.flush()
    }

    private fun writeSimpleResponse(
        client: Socket,
        code: Int,
        status: String,
        body: String,
        headOnly: Boolean,
    ) {
        val bytes = body.toByteArray(Charsets.UTF_8)
        val header = "HTTP/1.1 $code $status\r\n" +
            "Content-Type: text/plain; charset=utf-8\r\n" +
            "Access-Control-Allow-Origin: *\r\n" +
            "Content-Length: ${bytes.size}\r\n" +
            "Connection: close\r\n\r\n"
        val out = BufferedOutputStream(client.getOutputStream())
        out.write(header.toByteArray(Charsets.ISO_8859_1))
        if (!headOnly) out.write(bytes)
        out.flush()
    }

    companion object {
        const val DEFAULT_PORT = 8765
        private val json = Json { encodeDefaults = true }
        @Volatile
        var activeInstance: HotspotStreamServer? = null
            private set
    }
}
