package com.nuvio.app.features.servers

import android.content.Context
import java.util.concurrent.TimeUnit
import android.net.wifi.WifiManager
import android.net.NetworkRequest
import android.net.Network
import android.net.ConnectivityManager
import android.net.Uri
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.os.ParcelFileDescriptor
import android.webkit.MimeTypeMap
import com.nuvio.app.features.downloads.DownloadItem
import com.nuvio.app.features.downloads.DownloadStatus
import com.nuvio.app.features.downloads.DownloadsCodec
import com.nuvio.app.features.downloads.DownloadsPlatformDownloader
import com.nuvio.app.features.downloads.DownloadsStorage
import java.io.BufferedOutputStream
import java.io.BufferedReader
import java.io.File
import java.io.FileInputStream
import java.io.IOException
import java.io.InputStreamReader
import java.io.RandomAccessFile
import java.net.Inet4Address
import java.net.InetAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.net.Socket
import java.net.URLDecoder
import java.net.URLEncoder
import java.util.Collections
import java.util.Locale
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json

internal class HotspotStreamServer private constructor(
    private val appContext: Context,
    private val port: Int = DEFAULT_PORT,
) {
    private val running = AtomicBoolean(false)
    private val executor = Executors.newCachedThreadPool()
    @Volatile private var serverSocket: ServerSocket? = null
    private var nsdManager: NsdManager? = null
    private var nsdListener: NsdManager.RegistrationListener? = null
    private val mdnsScheduler = Executors.newSingleThreadScheduledExecutor()
    private var netCallback: ConnectivityManager.NetworkCallback? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    @Volatile private var mdnsRefreshPending = false

    init { activeInstance = this }

    @Serializable private data class ManifestCatalog(val type: String, val id: String, val name: String)
    @Serializable private data class ManifestResponse(
        val id: String, val version: String, val name: String, val description: String,
        val types: List<String>, val idPrefixes: List<String>,
        val resources: List<String>, val catalogs: List<ManifestCatalog>,
    )
    @Serializable private data class CatalogMeta(
        val id: String, val type: String, val name: String,
        val poster: String? = null, val background: String? = null,
        val logo: String? = null, val description: String? = null,
    )
    @Serializable private data class CatalogResponse(val metas: List<CatalogMeta>)
    @Serializable private data class MetaVideo(val id: String, val title: String, val season: Int, val episode: Int)
    @Serializable private data class MetaDetail(
        val id: String, val type: String, val name: String,
        val poster: String? = null, val background: String? = null,
        val logo: String? = null, val description: String? = null,
        val videos: List<MetaVideo>? = null,
    )
    @Serializable private data class MetaResponse(val meta: MetaDetail)
    @Serializable private data class StreamSubtitle(val id: String, val url: String, val lang: String)
    @Serializable private data class BehaviorHints(
        val notWebReady: Boolean = false, val filename: String? = null, val videoSize: Long? = null,
    )
    @Serializable private data class StremioStream(
        val name: String, val title: String, val url: String,
        val subtitles: List<StreamSubtitle> = emptyList(),
        val behaviorHints: BehaviorHints? = null,
    )
    @Serializable private data class StreamsResponse(val streams: List<StremioStream>)
    @Serializable private data class SubtitlesResponse(val subtitles: List<StreamSubtitle>)
    @Serializable private data class HealthResponse(
        val status: String, val ip: String?, val port: Int, val readyCount: Int, val version: String,
    )

    fun isRunning(): Boolean = running.get()
    fun downloadCount(): Int = loadCompletedDownloads().size
    fun baseUrl(): String? = hotspotIpAddress()?.let { "http://$it:$port" }
    fun manifestUrl(): String? = baseUrl()?.let { "$it/manifest.json" }
    fun portalUrl(): String? = baseUrl()?.let { "$it/" }
    fun streamUrl(mediaId: String): String? = baseUrl()?.let { "$it/media/${encodeSegment(mediaId)}" }

    fun hotspotIpAddress(): String? {
        val raw = try { NetworkInterface.getNetworkInterfaces() } catch (_: Exception) { null } ?: return null
        val hotspotIps = mutableListOf<String>()
        val lanIps = mutableListOf<String>()
        val fallbackIps = mutableListOf<String>()
        for (intf in Collections.list(raw)) {
            if (!intf.isUp || intf.isLoopback) continue
            val name = intf.name.lowercase(Locale.ROOT)
            if (name.startsWith("tun") || name.startsWith("ppp") || name.startsWith("rmnet") ||
                name.startsWith("ccmni") || name.startsWith("v4-") || name.startsWith("dummy")) continue
            for (addr in Collections.list(intf.inetAddresses)) {
                if (addr is Inet4Address && !addr.isLoopbackAddress && !addr.isLinkLocalAddress) {
                    val ip = addr.hostAddress ?: continue
                    when {
                        name.startsWith("swlan") || name.startsWith("ap") || name.startsWith("softap") ||
                            name == "wlan1" || ip.startsWith("192.168.43.") || ip.startsWith("172.20.10.") ->
                            hotspotIps.add(ip)
                        name.startsWith("wlan") || name.startsWith("eth") || name.startsWith("rndis") ->
                            lanIps.add(ip)
                        else -> fallbackIps.add(ip)
                    }
                }
            }
        }
        return hotspotIps.firstOrNull() ?: lanIps.firstOrNull() ?: fallbackIps.firstOrNull()
    }

    @Synchronized
    fun start(): Boolean {
        if (running.get() && serverSocket?.isClosed == false) return true
        val socket = try {
            ServerSocket(port, 32, InetAddress.getByName("0.0.0.0")).apply { reuseAddress = true }
        } catch (_: Exception) { return false }
        serverSocket = socket
        running.set(true)
        acquireMulticastLock()
        registerMdns()
        registerNetCallback()
        executor.execute {
            while (running.get()) {
                try {
                    val client = socket.accept()
                    executor.execute { try { handleClient(client) } catch (_: Exception) {} }
                } catch (_: Exception) { if (!running.get()) break }
            }
        }
        return true
    }

    @Synchronized
    fun stop() {
        running.set(false)
        unregisterNetCallback()
        unregisterMdns()
        releaseMulticastLock()
        try { serverSocket?.close() } catch (_: Exception) {}
        serverSocket = null
    }

    private fun registerMdns() {
        try {
            if (nsdListener != null) return
            val mgr = appContext.getSystemService(Context.NSD_SERVICE) as? NsdManager ?: return
            val info = NsdServiceInfo().apply {
                serviceName = "NuvioS26U"; serviceType = "_nuvio-lan._tcp."; setPort(port)
            }
            val listener = object : NsdManager.RegistrationListener {
                override fun onServiceRegistered(serviceInfo: NsdServiceInfo) {}
                override fun onRegistrationFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {}
                override fun onServiceUnregistered(serviceInfo: NsdServiceInfo) {}
                override fun onUnregistrationFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {}
            }
            mgr.registerService(info, NsdManager.PROTOCOL_DNS_SD, listener)
            nsdManager = mgr; nsdListener = listener
        } catch (_: Throwable) {}
    }

    private fun unregisterMdns() {
        try {
            val mgr = nsdManager; val listener = nsdListener
            if (mgr != null && listener != null) mgr.unregisterService(listener)
        } catch (_: Throwable) {} finally { nsdListener = null }
    }

    private fun acquireMulticastLock() {
        try {
            if (multicastLock?.isHeld == true) return
            val wm = appContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager ?: return
            multicastLock = wm.createMulticastLock("Nuvio::MdnsLock").apply {
                setReferenceCounted(false)
                acquire()
            }
        } catch (_: Throwable) {}
    }

    private fun releaseMulticastLock() {
        try { if (multicastLock?.isHeld == true) multicastLock?.release() } catch (_: Throwable) {}
        multicastLock = null
    }

    private fun registerNetCallback() {
        try {
            if (netCallback != null) return
            val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return
            val cb = object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) { scheduleMdnsRefresh() }
                override fun onLost(network: Network) { scheduleMdnsRefresh() }
                override fun onLinkPropertiesChanged(network: Network, linkProperties: android.net.LinkProperties) {
                    scheduleMdnsRefresh()
                }
            }
            cm.registerNetworkCallback(NetworkRequest.Builder().build(), cb)
            netCallback = cb
        } catch (_: Throwable) {}
    }

    private fun unregisterNetCallback() {
        try {
            val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
            val cb = netCallback
            if (cm != null && cb != null) cm.unregisterNetworkCallback(cb)
        } catch (_: Throwable) {} finally { netCallback = null }
    }

    private fun scheduleMdnsRefresh() {
        if (!running.get() || mdnsRefreshPending) return
        mdnsRefreshPending = true
        mdnsScheduler.schedule({
            mdnsRefreshPending = false
            if (running.get()) { unregisterMdns(); registerMdns() }
        }, 1500, TimeUnit.MILLISECONDS)
    }

    private fun handleClient(socket: Socket) {
        socket.use { client ->
            client.soTimeout = 30_000
            client.tcpNoDelay = true
            val reader = BufferedReader(InputStreamReader(client.getInputStream(), Charsets.ISO_8859_1))
            val parts = (reader.readLine() ?: return).split(" ")
            if (parts.size < 2) return
            val method = parts[0].uppercase(Locale.ROOT)
            val encodedPath = parts[1].substringBefore("?")
            val headOnly = method == "HEAD"

            var rangeHeader: String? = null
            var hostHeader: String? = null
            while (true) {
                val line = reader.readLine() ?: break
                if (line.isEmpty()) break
                when {
                    line.startsWith("Range:", ignoreCase = true) -> rangeHeader = line.substringAfter(":").trim()
                    line.startsWith("Host:", ignoreCase = true) -> hostHeader = line.substringAfter(":").trim()
                }
            }
            if (method == "OPTIONS") {
                writeResponse(client, 204, "No Content", "text/plain", ByteArray(0), true); return
            }
            if (method != "GET" && method != "HEAD") {
                writeText(client, 405, "Method Not Allowed", "Method Not Allowed", headOnly); return
            }
            val base = resolveRequestBaseUrl(hostHeader)
            when {
                encodedPath == "/" || encodedPath == "/index.html" ->
                    writeHtml(client, 200, "OK", buildPortalHtml(base), headOnly)
                encodedPath == "/health" ->
                    writeJson(client, 200, "OK", json.encodeToString(
                        HealthResponse("ok", hotspotIpAddress(), port, loadCompletedDownloads().size, VERSION)
                    ), headOnly)
                encodedPath == "/manifest.json" ->
                    writeJson(client, 200, "OK", json.encodeToString(buildManifest()), headOnly)
                encodedPath.startsWith("/catalog/movie/") && encodedPath.endsWith(".json") ->
                    writeJson(client, 200, "OK", json.encodeToString(CatalogResponse(buildMovieCatalog())), headOnly)
                encodedPath.startsWith("/catalog/series/") && encodedPath.endsWith(".json") ->
                    writeJson(client, 200, "OK", json.encodeToString(CatalogResponse(buildSeriesCatalog())), headOnly)
                encodedPath.startsWith("/meta/movie/") && encodedPath.endsWith(".json") -> {
                    val d = buildMovieMeta(decodeOnce(encodedPath.removePrefix("/meta/movie/").removeSuffix(".json")))
                    if (d == null) writeJson(client, 404, "Not Found", """{"meta":null}""", headOnly)
                    else writeJson(client, 200, "OK", json.encodeToString(MetaResponse(d)), headOnly)
                }
                encodedPath.startsWith("/meta/series/") && encodedPath.endsWith(".json") -> {
                    val d = buildSeriesMeta(decodeOnce(encodedPath.removePrefix("/meta/series/").removeSuffix(".json")))
                    if (d == null) writeJson(client, 404, "Not Found", """{"meta":null}""", headOnly)
                    else writeJson(client, 200, "OK", json.encodeToString(MetaResponse(d)), headOnly)
                }
                encodedPath.startsWith("/stream/movie/") && encodedPath.endsWith(".json") -> {
                    val id = decodeOnce(encodedPath.removePrefix("/stream/movie/").removeSuffix(".json"))
                    writeJson(client, 200, "OK", json.encodeToString(StreamsResponse(findMovieStreams(id, base))), headOnly)
                }
                encodedPath.startsWith("/stream/series/") && encodedPath.endsWith(".json") -> {
                    val id = decodeOnce(encodedPath.removePrefix("/stream/series/").removeSuffix(".json"))
                    writeJson(client, 200, "OK", json.encodeToString(StreamsResponse(findSeriesStreams(id, base))), headOnly)
                }
                encodedPath.startsWith("/subtitles/movie/") && encodedPath.endsWith(".json") -> {
                    val id = decodeOnce(encodedPath.removePrefix("/subtitles/movie/").removeSuffix(".json"))
                    val subs = findMovieItems(id).flatMap { findSidecarSubtitles(it, base) }
                    writeJson(client, 200, "OK", json.encodeToString(SubtitlesResponse(subs)), headOnly)
                }
                encodedPath.startsWith("/subtitles/series/") && encodedPath.endsWith(".json") -> {
                    val id = decodeOnce(encodedPath.removePrefix("/subtitles/series/").removeSuffix(".json"))
                    val subs = findSeriesItems(id).flatMap { findSidecarSubtitles(it, base) }
                    writeJson(client, 200, "OK", json.encodeToString(SubtitlesResponse(subs)), headOnly)
                }
                encodedPath.startsWith("/subs/") ->
                    serveSidecarSubtitle(client, encodedPath.removePrefix("/subs/"), headOnly)
                encodedPath.startsWith("/media/") -> {
                    val entry = resolveMediaEntry(decodeOnce(encodedPath.removePrefix("/media/")))
                    if (entry == null) writeText(client, 404, "Not Found", "Media not found", headOnly)
                    else serveMedia(client, entry.first, entry.second, rangeHeader, headOnly)
                }
                else -> writeText(client, 404, "Not Found", "Not found", headOnly)
            }
        }
    }

    private fun resolveRequestBaseUrl(hostHeader: String?): String {
        if (!hostHeader.isNullOrBlank()) {
            val host = hostHeader.substringBefore(':')
            if (host != "127.0.0.1" && host != "localhost" && host != "0.0.0.0") return "http://$hostHeader"
        }
        return baseUrl() ?: "http://127.0.0.1:$port"
    }

    private fun loadCompletedDownloads(): List<Pair<DownloadItem, String>> {
        val payload = DownloadsStorage.loadPayload() ?: return emptyList()
        return runCatching {
            DownloadsCodec.decodePayload(payload).items.mapNotNull { item ->
                if (item.status != DownloadStatus.Completed) return@mapNotNull null
                val resolved = DownloadsPlatformDownloader.resolveLocalFileUri(item.localFileUri, item.fileName)
                    ?: return@mapNotNull null
                item to resolved
            }
        }.getOrDefault(emptyList())
    }

    private fun resolveMediaEntry(mediaId: String): Pair<DownloadItem, String>? =
        loadCompletedDownloads().firstOrNull { it.first.id == mediaId }

    private fun seriesGroupKey(item: DownloadItem): String =
        item.parentMetaId.trim().ifBlank { item.videoId.substringBefore(':').trim() }.ifBlank { item.id.substringBefore(':').trim() }

    private fun buildManifest(): ManifestResponse = ManifestResponse(
        id = "org.nuvio.s26u.hotspot.downloads", version = VERSION, name = "S26U Local Downloads",
        description = "Zero-data local playback from S26 Ultra over Wi-Fi/hotspot (${loadCompletedDownloads().size} ready).",
        types = listOf("movie", "series"),
        idPrefixes = listOf("tt", "tmdb:", "kitsu:", "mal:", "nuvio-local:"),
        resources = listOf("catalog", "meta", "stream", "subtitles"),
        catalogs = listOf(
            ManifestCatalog("movie", "s26u_movies", "S26U Downloaded Movies"),
            ManifestCatalog("series", "s26u_series", "S26U Downloaded Series"),
        ),
    )

    private fun buildMovieCatalog(): List<CatalogMeta> =
        loadCompletedDownloads().map { it.first }.filter { !it.isEpisode }.map { item ->
            CatalogMeta(item.parentMetaId.ifBlank { item.id }, "movie", item.title.ifBlank { item.fileName },
                item.poster, item.background, item.logo, formatStreamTitle(item))
        }

    private fun buildSeriesCatalog(): List<CatalogMeta> =
        loadCompletedDownloads().map { it.first }.filter { it.isEpisode }
            .groupBy { seriesGroupKey(it).lowercase(Locale.ROOT) }.values.mapNotNull { group ->
                val s = group.firstOrNull() ?: return@mapNotNull null
                val key = seriesGroupKey(s)
                CatalogMeta(key, "series", s.title.ifBlank { key }, s.poster, s.background, s.logo,
                    "${group.size} episode(s) ready on S26U")
            }

    private fun buildMovieMeta(id: String): MetaDetail? {
        val item = findMovieItems(id).firstOrNull()?.first ?: return null
        return MetaDetail(item.parentMetaId.ifBlank { item.id }, "movie", item.title.ifBlank { item.fileName },
            item.poster, item.background, item.logo, formatStreamTitle(item))
    }

    private fun buildSeriesMeta(id: String): MetaDetail? {
        val target = id.trim().lowercase(Locale.ROOT)
        val group = loadCompletedDownloads().map { it.first }.filter { it.isEpisode }.filter { item ->
            target in setOf(seriesGroupKey(item), item.parentMetaId, item.id.substringBefore(':'), item.id)
                .map { it.trim().lowercase(Locale.ROOT) }
        }
        val sample = group.firstOrNull() ?: return null
        val key = seriesGroupKey(sample)
        val videos = group.sortedWith(compareBy({ it.seasonNumber ?: 0 }, { it.episodeNumber ?: 0 })).map { ep ->
            val s = ep.seasonNumber ?: 1; val e = ep.episodeNumber ?: 1
            MetaVideo("$key:$s:$e", ep.episodeTitle?.takeIf { it.isNotBlank() } ?: "Episode $e", s, e)
        }
        return MetaDetail(key, "series", sample.title.ifBlank { key }, sample.poster, sample.background,
            sample.logo, "${group.size} episode(s) ready on S26U", videos)
    }

    private fun findMovieItems(movieId: String): List<Pair<DownloadItem, String>> {
        val target = movieId.trim().lowercase(Locale.ROOT)
        return loadCompletedDownloads().filter { (item, _) ->
            !item.isEpisode && target in setOf(item.parentMetaId, item.videoId, item.id)
                .map { it.trim().lowercase(Locale.ROOT) }
        }
    }

    private fun findSeriesItems(seriesRequestId: String): List<Pair<DownloadItem, String>> {
        val parts = seriesRequestId.split(":")
        if (parts.size < 3) return emptyList()
        val episode = parts.last().toIntOrNull() ?: return emptyList()
        val season = parts[parts.size - 2].toIntOrNull() ?: return emptyList()
        val seriesId = parts.dropLast(2).joinToString(":").trim().lowercase(Locale.ROOT)
        return loadCompletedDownloads().filter { (item, _) ->
            item.isEpisode && item.seasonNumber == season && item.episodeNumber == episode &&
                seriesId in setOf(seriesGroupKey(item), item.parentMetaId, item.videoId.substringBefore(':'),
                    item.id.substringBefore(':'), item.id).map { it.trim().lowercase(Locale.ROOT) }
        }
    }

    private fun findMovieStreams(movieId: String, base: String): List<StremioStream> =
        findMovieItems(movieId).map { toStremioStream(it, base) }

    private fun findSeriesStreams(seriesRequestId: String, base: String): List<StremioStream> =
        findSeriesItems(seriesRequestId).map { toStremioStream(it, base) }

    private fun toStremioStream(pair: Pair<DownloadItem, String>, base: String): StremioStream {
        val item = pair.first
        return StremioStream(
            name = "S26U LAN\n0 Data",
            title = formatStreamTitle(item),
            url = "$base/media/${encodeSegment(item.id)}",
            subtitles = findSidecarSubtitles(pair, base),
            behaviorHints = BehaviorHints(false, item.fileName, item.totalBytes?.takeIf { it > 0L }),
        )
    }

    private fun findSidecarSubtitles(pair: Pair<DownloadItem, String>, base: String): List<StreamSubtitle> {
        val (item, uriString) = pair
        val file = localFileFor(uriString) ?: return emptyList()
        val dir = file.parentFile ?: return emptyList()
        if (!dir.canRead()) return emptyList()
        val stem = file.nameWithoutExtension.lowercase(Locale.ROOT)
        val matches = dir.listFiles()?.filter { c ->
            if (!c.isFile) return@filter false
            val ext = c.extension.lowercase(Locale.ROOT)
            if (ext != "srt" && ext != "ass" && ext != "vtt") return@filter false
            val cs = c.nameWithoutExtension.lowercase(Locale.ROOT)
            cs == stem || cs.startsWith("$stem.")
        }.orEmpty()
        return matches.mapIndexed { idx, sub ->
            val lang = sub.nameWithoutExtension.substringAfterLast('.', "und")
                .takeIf { it.length in 2..3 && it.all(Char::isLetter) } ?: "und"
            StreamSubtitle("${item.id}_sub_$idx", "$base/subs/${encodeSegment(item.id)}/${encodeSegment(sub.name)}", lang)
        }
    }

    private fun serveSidecarSubtitle(client: Socket, restEncoded: String, headOnly: Boolean) {
        val slash = restEncoded.indexOf('/')
        if (slash <= 0 || slash >= restEncoded.lastIndex) {
            writeText(client, 404, "Not Found", "Subtitle not found", headOnly); return
        }
        val mediaId = decodeOnce(restEncoded.substring(0, slash))
        val fileName = decodeOnce(restEncoded.substring(slash + 1))
        if (fileName.contains("/") || fileName.contains("..")) {
            writeText(client, 403, "Forbidden", "Forbidden", headOnly); return
        }
        val subFile = resolveMediaEntry(mediaId)?.let { localFileFor(it.second) }?.parentFile?.let { File(it, fileName) }
        if (subFile == null || !subFile.exists() || !subFile.isFile) {
            writeText(client, 404, "Not Found", "Subtitle not found", headOnly); return
        }
        val mime = when (subFile.extension.lowercase(Locale.ROOT)) {
            "srt" -> "application/x-subrip; charset=utf-8"
            "vtt" -> "text/vtt; charset=utf-8"
            "ass", "ssa" -> "text/x-ssa; charset=utf-8"
            else -> "text/plain; charset=utf-8"
        }
        writeResponse(client, 200, "OK", mime, subFile.readBytes(), headOnly)
    }

    private fun formatStreamTitle(item: DownloadItem): String {
        val sizeText = item.totalBytes?.takeIf { it > 0L }?.let { bytes ->
            val mb = bytes / (1024.0 * 1024.0)
            if (mb >= 1024.0) String.format(Locale.US, "%.2f GB", mb / 1024.0)
            else String.format(Locale.US, "%.0f MB", mb)
        }
        return listOfNotNull(
            item.streamTitle.takeIf { it.isNotBlank() },
            item.streamSubtitle?.takeIf { it.isNotBlank() },
            sizeText, "Local Wi-Fi/Hotspot",
        ).joinToString(" • ")
    }

    private fun buildPortalHtml(base: String): String {
        val items = loadCompletedDownloads()
        val addonUrl = "$base/manifest.json"
        val rows = items.joinToString("\n") { (item, _) ->
            val mediaUrl = "$base/media/${encodeSegment(item.id)}"
            val label = buildString {
                append(escapeHtml(item.title.ifBlank { item.fileName }))
                if (item.isEpisode && item.seasonNumber != null && item.episodeNumber != null) {
                    append(String.format(Locale.US, " S%02dE%02d", item.seasonNumber, item.episodeNumber))
                }
            }
            val meta = escapeHtml(formatStreamTitle(item))
            val encMedia = encodeSegment(mediaUrl)
            """
            <div class="card"><div class="t">$label</div><div class="m">$meta</div>
            <div class="btns"><a href="$mediaUrl">Play</a>
            <a href="infuse://x-callback-url/play?url=$encMedia">Infuse</a>
            <a href="vlc-x-callback://x-callback-url/stream?url=$encMedia">VLC</a></div></div>
            """.trimIndent()
        }.ifBlank { """<div class="m">No completed downloads yet inside Nuvio Source.</div>""" }
        return """
        <!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
        <title>S26U Local Downloads</title><style>
        body{font-family:-apple-system,system-ui,sans-serif;background:#0d0f14;color:#eee;margin:0;padding:20px}
        .box,.card{background:#181c24;border-radius:12px;padding:14px;margin-bottom:12px}
        .t{font-weight:600;font-size:16px}.m{font-size:12px;color:#9aa3b2;margin:4px 0 8px}
        a,button{display:inline-block;background:#3b82f6;color:#fff;text-decoration:none;border:0;border-radius:8px;padding:8px 12px;margin-right:8px;font-size:13px}
        code{word-break:break-all;color:#93c5fd;font-size:12px}</style></head><body>
        <h2>S26U Local Downloads (${items.size})</h2>
        <div class="box"><div class="m">Nuvio / Stremio Addon URL:</div><code id="u">$addonUrl</code><br><br>
        <button onclick="navigator.clipboard.writeText(document.getElementById('u').textContent);this.textContent='Copied!'">Copy Addon URL</button></div>
        $rows</body></html>
        """.trimIndent()
    }

    private fun localFileFor(uriString: String): File? {
        if (!uriString.startsWith("file://") && !uriString.startsWith("/")) return null
        val f = File(uriString.removePrefix("file://"))
        return f.takeIf { it.exists() && it.isFile }
    }

    private fun resolveContentLength(uriString: String): Long {
        localFileFor(uriString)?.let { return it.length() }
        return try {
            appContext.contentResolver.openAssetFileDescriptor(Uri.parse(uriString), "r")?.use { afd ->
                afd.length.takeIf { it > 0L } ?: -1L
            } ?: -1L
        } catch (_: Exception) { -1L }
    }

    private fun serveMedia(client: Socket, item: DownloadItem, uriString: String, rangeHeader: String?, headOnly: Boolean) {
        val totalLength = resolveContentLength(uriString)
        val mimeType = guessMimeType(item.fileName, uriString)
        var startByte = 0L
        var endByte = if (totalLength > 0L) totalLength - 1L else -1L
        var isPartial = false

        if (rangeHeader != null && rangeHeader.startsWith("bytes=") && totalLength > 0L) {
            val spec = rangeHeader.removePrefix("bytes=").substringBefore(",").trim()
            val dash = spec.indexOf('-')
            if (dash >= 0) {
                val sp = spec.substring(0, dash).trim()
                val ep = spec.substring(dash + 1).trim()
                if (sp.isEmpty() && ep.isNotEmpty()) {
                    val suffix = ep.toLongOrNull() ?: 0L
                    if (suffix > 0L) {
                        startByte = (totalLength - suffix).coerceAtLeast(0L)
                        endByte = totalLength - 1L; isPartial = true
                    }
                } else if (sp.isNotEmpty()) {
                    startByte = sp.toLongOrNull() ?: 0L
                    endByte = if (ep.isNotEmpty()) (ep.toLongOrNull() ?: (totalLength - 1L)).coerceAtMost(totalLength - 1L)
                    else totalLength - 1L
                    if (startByte > endByte || startByte < 0L || startByte >= totalLength) {
                        val h = "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */$totalLength\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        BufferedOutputStream(client.getOutputStream()).apply { write(h.toByteArray(Charsets.ISO_8859_1)); flush() }
                        return
                    }
                    isPartial = true
                }
            }
        }

        val contentLength = if (totalLength > 0L && endByte >= startByte) endByte - startByte + 1L else -1L
        val out = BufferedOutputStream(client.getOutputStream(), 128 * 1024)
        val headers = buildString {
            append(if (isPartial) "HTTP/1.1 206 Partial Content" else "HTTP/1.1 200 OK").append("\r\n")
            append("Content-Type: ").append(mimeType).append("\r\n")
            append("Accept-Ranges: bytes\r\nAccess-Control-Allow-Origin: *\r\nConnection: close\r\n")
            if (isPartial && totalLength > 0L) append("Content-Range: bytes $startByte-$endByte/$totalLength\r\n")
            if (contentLength >= 0L) append("Content-Length: $contentLength\r\n")
            append("\r\n")
        }
        out.write(headers.toByteArray(Charsets.ISO_8859_1))
        if (headOnly) { out.flush(); return }

        val buffer = ByteArray(128 * 1024)
        var remaining = contentLength
        val file = localFileFor(uriString)
        try {
            if (file != null) {
                RandomAccessFile(file, "r").use { raf ->
                    raf.seek(startByte)
                    while (true) {
                        val toRead = if (remaining >= 0L) {
                            if (remaining == 0L) break
                            minOf(buffer.size.toLong(), remaining).toInt()
                        } else buffer.size
                        val read = raf.read(buffer, 0, toRead)
                        if (read <= 0) break
                        out.write(buffer, 0, read)
                        if (remaining >= 0L) remaining -= read.toLong()
                    }
                }
            } else {
                val pfd: ParcelFileDescriptor? = try { appContext.contentResolver.openFileDescriptor(Uri.parse(uriString), "r") } catch (_: Exception) { null }
                pfd?.use { d ->
                    FileInputStream(d.fileDescriptor).use { fis ->
                        try { fis.channel.position(startByte) } catch (_: IOException) {
                            var skipLeft = startByte
                            while (skipLeft > 0L) {
                                val s = fis.skip(skipLeft)
                                if (s <= 0L) { if (fis.read() == -1) break; skipLeft -= 1L } else skipLeft -= s
                            }
                        }
                        while (true) {
                            val toRead = if (remaining >= 0L) {
                                if (remaining == 0L) break
                                minOf(buffer.size.toLong(), remaining).toInt()
                            } else buffer.size
                            val read = fis.read(buffer, 0, toRead)
                            if (read <= 0) break
                            out.write(buffer, 0, read)
                            if (remaining >= 0L) remaining -= read.toLong()
                        }
                    }
                }
            }
            out.flush()
        } catch (_: IOException) {}
    }

    private fun guessMimeType(displayName: String, uriString: String): String {
        val ext = displayName.substringAfterLast('.', "").lowercase(Locale.ROOT)
            .ifBlank { uriString.substringAfterLast('.', "").lowercase(Locale.ROOT) }
        return when (ext) {
            "mp4", "m4v" -> "video/mp4"; "mkv" -> "video/x-matroska"; "webm" -> "video/webm"
            "avi" -> "video/x-msvideo"; "mov" -> "video/quicktime"; "ts", "m2ts" -> "video/mp2t"
            else -> MimeTypeMap.getSingleton().getMimeTypeFromExtension(ext) ?: "application/octet-stream"
        }
    }

    private fun writeJson(c: Socket, code: Int, st: String, b: String, h: Boolean) =
        writeResponse(c, code, st, "application/json; charset=utf-8", b.toByteArray(Charsets.UTF_8), h)
    private fun writeHtml(c: Socket, code: Int, st: String, b: String, h: Boolean) =
        writeResponse(c, code, st, "text/html; charset=utf-8", b.toByteArray(Charsets.UTF_8), h)
    private fun writeText(c: Socket, code: Int, st: String, b: String, h: Boolean) =
        writeResponse(c, code, st, "text/plain; charset=utf-8", b.toByteArray(Charsets.UTF_8), h)

    private fun writeResponse(c: Socket, code: Int, st: String, ct: String, bytes: ByteArray, headOnly: Boolean) {
        val h = "HTTP/1.1 $code $st\r\nContent-Type: $ct\r\nAccess-Control-Allow-Origin: *\r\n" +
            "Cache-Control: no-store\r\nContent-Length: ${bytes.size}\r\nConnection: close\r\n\r\n"
        val out = BufferedOutputStream(c.getOutputStream())
        out.write(h.toByteArray(Charsets.ISO_8859_1))
        if (!headOnly && bytes.isNotEmpty()) out.write(bytes)
        out.flush()
    }

    private fun encodeSegment(v: String): String = URLEncoder.encode(v, "UTF-8").replace("+", "%20")
    private fun decodeOnce(v: String): String = URLDecoder.decode(v, "UTF-8")
    private fun escapeHtml(raw: String): String =
        raw.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;")

    companion object {
        const val DEFAULT_PORT = 8765
        const val VERSION = "2.0.0"
        private val json = Json { encodeDefaults = true; ignoreUnknownKeys = true }
        @Volatile var activeInstance: HotspotStreamServer? = null; private set
        @Synchronized fun getOrCreate(context: Context): HotspotStreamServer =
            activeInstance ?: HotspotStreamServer(context.applicationContext).also { activeInstance = it }
    }
}
