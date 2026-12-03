package com.nuvio.app.features.servers

import android.content.Context
import android.net.Uri
import android.webkit.MimeTypeMap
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
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean

internal class HotspotStreamServer(
    private val appContext: Context,
    private val port: Int = 8765,
) {
    private val running = AtomicBoolean(false)
    private val executor = Executors.newCachedThreadPool()
    private val mediaEntries = ConcurrentHashMap<String, MediaEntry>()
    private var serverSocket: ServerSocket? = null

    data class MediaEntry(
        val id: String,
        val uriString: String,
        val displayName: String,
    )

    fun registerMedia(entries: List<MediaEntry>) {
        mediaEntries.clear()
        entries.forEach { mediaEntries[it.id] = it }
    }

    fun hotspotIpAddress(): String? {
        val interfaces = NetworkInterface.getNetworkInterfaces() ?: return null
        for (intf in interfaces) {
            if (!intf.isUp || intf.isLoopback) continue
            val name = intf.name.lowercase()
            val isHotspotOrLan = name.contains("wlan") ||
                name.contains("ap") ||
                name.contains("rndis") ||
                name.contains("swlan") ||
                name.contains("eth")
            if (!isHotspotOrLan) continue

            val addresses = intf.inetAddresses
            while (addresses.hasMoreElements()) {
                val addr: InetAddress = addresses.nextElement()
                if (addr is Inet4Address && !addr.isLoopbackAddress && !addr.isLinkLocalAddress) {
                    return addr.hostAddress
                }
            }
        }
        return null
    }

    fun baseUrl(): String? {
        val ip = hotspotIpAddress() ?: return null
        return "http://$ip:$port"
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
            client.soTimeout = 15_000
            val reader = BufferedReader(InputStreamReader(client.getInputStream(), Charsets.ISO_8859_1))
            val requestLine = reader.readLine() ?: return
            val parts = requestLine.split(" ")
            if (parts.size < 2) return
            val method = parts[0].uppercase()
            val rawPath = parts[1].substringBefore("?")

            var rangeHeader: String? = null
            while (true) {
                val line = reader.readLine() ?: break
                if (line.isEmpty()) break
                if (line.startsWith("Range:", ignoreCase = true)) {
                    rangeHeader = line.substringAfter(":").trim()
                }
            }

            if (method != "GET" && method != "HEAD") {
                writeSimpleResponse(client, 405, "Method Not Allowed", "Method Not Allowed", method == "HEAD")
                return
            }

            if (rawPath == "/health") {
                writeSimpleResponse(client, 200, "OK", """{"status":"ok"}""", method == "HEAD")
                return
            }

            val mediaId = rawPath.removePrefix("/media/").takeIf { rawPath.startsWith("/media/") && it.isNotBlank() }
            val entry = mediaId?.let { mediaEntries[it] }
            if (entry == null) {
                writeSimpleResponse(client, 404, "Not Found", "Media not found", method == "HEAD")
                return
            }

            serveMedia(client, entry, rangeHeader, headOnly = method == "HEAD")
        }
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

        var toSkip = offset
        while (toSkip > 0L) {
            val skipped = stream?.skip(toSkip) ?: 0L
            if (skipped <= 0L) {
                if ((stream?.read() ?: -1) == -1) break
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
            "Content-Length: ${bytes.size}\r\n" +
            "Connection: close\r\n\r\n"
        val out = BufferedOutputStream(client.getOutputStream())
        out.write(header.toByteArray(Charsets.ISO_8859_1))
        if (!headOnly) out.write(bytes)
        out.flush()
    }
}
