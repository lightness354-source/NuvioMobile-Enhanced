package com.nuvio.app.features.servers.hotspot

import com.nuvio.app.features.details.MetaDetails
import com.nuvio.app.features.downloads.DownloadItem
import com.nuvio.app.features.downloads.DownloadsCodec
import com.nuvio.app.features.downloads.DownloadsStorage
import com.nuvio.app.features.home.MetaPreview
import com.nuvio.app.features.servers.ServerCandidate
import com.nuvio.app.features.servers.ServerCapability
import com.nuvio.app.features.servers.ServerItemDetails
import com.nuvio.app.features.servers.ServerItemRef
import com.nuvio.app.features.servers.ServerLibrary
import com.nuvio.app.features.servers.ServerMediaKind
import com.nuvio.app.features.servers.ServerPage
import com.nuvio.app.features.servers.ServerPlayMethod
import com.nuvio.app.features.servers.ServerPlaybackRequest
import com.nuvio.app.features.servers.ServerPlaybackSession
import com.nuvio.app.features.servers.ServerPlaybackTarget
import com.nuvio.app.features.servers.ServerProvider
import com.nuvio.app.features.servers.ServerSession
import com.nuvio.app.features.servers.ServerSignIn
import com.nuvio.app.features.servers.ServerTitle
import com.nuvio.app.features.tracking.TrackingExternalIds

internal class HotspotProvider : ServerProvider {
    override val id: String = ID
    override val displayName: String = "Phone Hotspot"
    override val minimumVersion: String = ""
    override val capabilities: Set<ServerCapability> = setOf(
        ServerCapability.USER_STATE_READ,
        ServerCapability.USER_STATE_WRITE,
    )

    override suspend fun signIn(address: String, username: String, password: String): ServerSignIn {
        val baseUrl = address.trim().trimEnd('/')
        return ServerSignIn(
            address = baseUrl,
            serverName = displayName,
            serverId = "hotspot-local",
            userId = "local-user",
            userName = username.ifBlank { "Hotspot" },
            token = "local",
        )
    }

    override suspend fun libraries(session: ServerSession): List<ServerLibrary> = listOf(
        ServerLibrary(id = "all", name = "Downloaded Media", kind = ServerMediaKind.MIXED),
    )

    override suspend fun libraryPage(
        session: ServerSession,
        library: ServerLibrary,
        start: Int,
        limit: Int,
    ): ServerPage<ServerTitle> {
        val playable = playableItems()
        val sliced = playable.drop(start).take(limit).map { it.toServerTitle() }
        return ServerPage(items = sliced, totalCount = playable.size)
    }

    override suspend fun details(session: ServerSession, itemId: String): ServerItemDetails {
        val item = playableItems().firstOrNull { it.id == itemId }
            ?: error("Downloaded item not found: $itemId")
        return ServerItemDetails(
            meta = MetaDetails(
                id = item.id,
                type = item.contentType,
                name = item.title,
                poster = item.poster,
                background = item.background,
                logo = item.logo,
                description = item.streamSubtitle ?: item.episodeTitle,
            ),
            externalIds = TrackingExternalIds(),
        )
    }

    override suspend fun candidates(session: ServerSession, itemId: String): List<ServerCandidate> {
        val item = playableItems().firstOrNull { it.id == itemId } ?: return emptyList()
        return listOf(
            ServerCandidate(
                target = ServerPlaybackTarget(
                    item = ServerItemRef(connectionId = session.connection.id, itemId = item.id),
                    mediaSourceId = item.id,
                ),
                title = item.streamTitle,
                description = item.episodeTitle ?: item.streamSubtitle,
                filename = item.fileName,
                sizeBytes = item.totalBytes ?: item.downloadedBytes,
            ),
        )
    }

    override suspend fun preparePlayback(
        session: ServerSession,
        request: ServerPlaybackRequest,
    ): ServerPlaybackSession {
        val itemId = request.target.mediaSourceId ?: request.target.item.itemId
        val item = playableItems().firstOrNull { it.id == itemId }
            ?: error("Downloaded item not found for playback: $itemId")
        val baseUrl = session.connection.address.trim().trimEnd('/')
        return ServerPlaybackSession(
            target = request.target,
            mediaSourceId = item.id,
            url = "$baseUrl/media/${item.id}",
            headers = emptyMap(),
            subtitles = item.sourceSubtitles,
            playSessionId = null,
            playMethod = ServerPlayMethod.DIRECT_STREAM,
        )
    }

    private fun playableItems(): List<DownloadItem> {
        val payload = DownloadsStorage.loadPayload() ?: return emptyList()
        return DownloadsCodec.decodePayload(payload).items.filter { it.isPlayable }
    }

    private fun DownloadItem.toServerTitle(): ServerTitle = ServerTitle(
        preview = MetaPreview(
            id = id,
            type = contentType,
            name = title,
            poster = poster,
            banner = background,
            logo = logo,
            description = episodeTitle ?: streamSubtitle,
        ),
    )

    companion object {
        const val ID = "hotspot_lan"
    }
}
