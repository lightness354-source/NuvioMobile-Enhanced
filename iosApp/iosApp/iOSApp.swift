import SwiftUI
import ComposeApp

@main
struct iOSApp: App {
    init() {
        S26UAutoProxy.shared.start()
    }

    @UIApplicationDelegateAdaptor(OrientationLockAppDelegate.self) private var appDelegate

    var body: some Scene {
        WindowGroup {
            ContentView()
                .preferredColorScheme(.dark)
                .onOpenURL { url in
                    AppUrlBridgeKt.handleAppUrl(url: url.absoluteString)
                }
        }
    }
}

// BEGIN_S26U_AUTO_PROXY
import Darwin
import Foundation
import Network
import UIKit

final class S26UAutoProxy: @unchecked Sendable {
    static let shared = S26UAutoProxy()
    static let port: UInt16 = 8765
    static let localBase = "http://127.0.0.1:8765"

    private let lock = NSLock()
    private let listenQueue = DispatchQueue(label: "nuvio.s26u.listen")
    private let workQueue = DispatchQueue(label: "nuvio.s26u.work", attributes: .concurrent)
    private let monitorQueue = DispatchQueue(label: "nuvio.s26u.monitor")

    private var listenerFd: Int32 = -1
    private var started = false
    private var monitor: NWPathMonitor?
    private var browser: NWBrowser?
    private var pendingConns: [String: NWConnection] = [:]
    private var cachedBaseUrl: String?
    private var lastVerified: Date = .distantPast
    private var lastGateways: [String] = []
    private var lastWifiIp: String?
    private var discoverGroup: DispatchGroup?

    private lazy var probeSession: URLSession = {
        let cfg = URLSessionConfiguration.ephemeral
        cfg.timeoutIntervalForRequest = 0.45
        cfg.timeoutIntervalForResource = 0.65
        cfg.httpMaximumConnectionsPerHost = 2
        cfg.waitsForConnectivity = false
        return URLSession(configuration: cfg)
    }()

    private lazy var proxySession: URLSession = {
        let cfg = URLSessionConfiguration.ephemeral
        cfg.timeoutIntervalForRequest = 5.0
        cfg.timeoutIntervalForResource = 7.0
        cfg.waitsForConnectivity = false
        return URLSession(configuration: cfg)
    }()

    func start() {
        signal(SIGPIPE, SIG_IGN)
        lock.lock()
        let firstRun = !started
        started = true
        lock.unlock()
        ensureListening()
        guard firstRun else {
            refreshInBackground(force: false)
            return
        }
        startPathMonitor()
        startBonjour()
        NotificationCenter.default.addObserver(
            forName: UIApplication.didBecomeActiveNotification,
            object: nil, queue: nil
        ) { [weak self] _ in
            self?.ensureListening()
            self?.refreshInBackground(force: false)
        }
        refreshInBackground(force: true)
    }

    private func ensureListening() {
        lock.lock()
        let alive = listenerFd >= 0
        lock.unlock()
        if alive { return }
        listenQueue.async { [weak self] in self?.runServer() }
    }

    private func runServer() {
        let fd = Darwin.socket(AF_INET, SOCK_STREAM, 0)
        guard fd >= 0 else { return }
        var yes: Int32 = 1
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, socklen_t(MemoryLayout<Int32>.size))
        var addr = sockaddr_in()
        addr.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        addr.sin_family = sa_family_t(AF_INET)
        addr.sin_port = Self.port.bigEndian
        addr.sin_addr = in_addr(s_addr: inet_addr("127.0.0.1"))
        let bindRes = withUnsafePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard bindRes == 0, Darwin.listen(fd, 32) == 0 else {
            Darwin.close(fd)
            return
        }
        lock.lock(); listenerFd = fd; lock.unlock()
        while true {
            var cli = sockaddr_in()
            var len = socklen_t(MemoryLayout<sockaddr_in>.size)
            let cfd = withUnsafeMutablePointer(to: &cli) {
                $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                    Darwin.accept(fd, $0, &len)
                }
            }
            if cfd < 0 { break }
            var noSig: Int32 = 1
            setsockopt(cfd, SOL_SOCKET, SO_NOSIGPIPE, &noSig, socklen_t(MemoryLayout<Int32>.size))
            var tv = timeval(tv_sec: 3, tv_usec: 0)
            setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, &tv, socklen_t(MemoryLayout<timeval>.size))
            workQueue.async { [weak self] in self?.handleClient(fd: cfd) }
        }
        lock.lock(); listenerFd = -1; lock.unlock()
        Darwin.close(fd)
    }

    private func handleClient(fd: Int32) {
        defer { Darwin.close(fd) }
        var data = Data()
        var buf = [UInt8](repeating: 0, count: 4096)
        let sep = Data("\r\n\r\n".utf8)
        while data.count < 16384 {
            let n = Darwin.recv(fd, &buf, buf.count, 0)
            if n <= 0 { break }
            data.append(buf, count: n)
            if data.range(of: sep) != nil { break }
        }
        guard let req = String(data: data, encoding: .isoLatin1),
              let firstLine = req.components(separatedBy: "\r\n").first else { return }
        let parts = firstLine.split(separator: " ")
        guard parts.count >= 2 else { return }
        let method = parts[0].uppercased()
        let path = String(parts[1])
        let headOnly = (method == "HEAD")

        if method == "OPTIONS" {
            sendResponse(fd: fd, code: 204, status: "No Content", contentType: "text/plain", body: Data(), headOnly: true)
            return
        }
        if path == "/proxy-status" {
            lock.lock()
            let cur = cachedBaseUrl ?? "none"
            let gws = lastGateways.joined(separator: ",")
            let wip = lastWifiIp ?? "none"
            lock.unlock()
            let j = "{\"cached\":\"\(cur)\",\"gateways\":\"\(gws)\",\"wifiIp\":\"\(wip)\"}"
            sendResponse(fd: fd, code: 200, status: "OK", contentType: "application/json; charset=utf-8", body: Data(j.utf8), headOnly: headOnly)
            return
        }
        let targetBase = resolveLiveBase()
        if path.hasPrefix("/media/") || path.hasPrefix("/subs/") {
            guard let base = targetBase else {
                sendResponse(fd: fd, code: 503, status: "Service Unavailable", contentType: "text/plain", body: Data("S26U offline".utf8), headOnly: headOnly)
                return
            }
            let hdr = "HTTP/1.1 302 Found\r\nLocation: \(base)\(path)\r\nAccess-Control-Allow-Origin: *\r\nCache-Control: no-store\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            sendAll(fd: fd, data: Data(hdr.utf8))
            return
        }
        if let base = targetBase, let upstream = fetchUpstream(urlString: base + path) {
            let ct = upstream.contentType ?? "application/json; charset=utf-8"
            var body = upstream.body
            if ct.contains("json"), let text = String(data: body, encoding: .utf8) {
                let esc = base.replacingOccurrences(of: "/", with: "\\/")
                let escLocal = Self.localBase.replacingOccurrences(of: "/", with: "\\/")
                let rewritten = text
                    .replacingOccurrences(of: base, with: Self.localBase)
                    .replacingOccurrences(of: esc, with: escLocal)
                body = Data(rewritten.utf8)
            }
            sendResponse(fd: fd, code: upstream.code, status: HTTPURLResponse.localizedString(forStatusCode: upstream.code), contentType: ct, body: body, headOnly: headOnly)
            return
        }
        let fallback = offlineFallback(for: path)
        sendResponse(fd: fd, code: fallback.code, status: fallback.code == 404 ? "Not Found" : "OK", contentType: "application/json; charset=utf-8", body: Data(fallback.body.utf8), headOnly: headOnly)
    }

    private func offlineFallback(for path: String) -> (code: Int, body: String) {
        if path == "/manifest.json" {
            return (200, "{\"id\":\"org.nuvio.s26u.hotspot.downloads\",\"version\":\"2.1.0\",\"name\":\"S26U Local Downloads\",\"description\":\"Auto-connects to S26 Ultra on shared Wi-Fi or hotspot.\",\"types\":[\"movie\",\"series\"],\"idPrefixes\":[\"tt\",\"tmdb:\",\"kitsu:\",\"mal:\",\"nuvio-local:\"],\"resources\":[\"catalog\",\"meta\",\"stream\",\"subtitles\"],\"catalogs\":[{\"type\":\"movie\",\"id\":\"s26u_movies\",\"name\":\"S26U Downloaded Movies\"},{\"type\":\"series\",\"id\":\"s26u_series\",\"name\":\"S26U Downloaded Series\"}]}")
        }
        if path.hasPrefix("/catalog/") { return (200, "{\"metas\":[]}") }
        if path.hasPrefix("/stream/") { return (200, "{\"streams\":[]}") }
        if path.hasPrefix("/subtitles/") { return (200, "{\"subtitles\":[]}") }
        if path.hasPrefix("/meta/") { return (404, "{\"meta\":null}") }
        if path == "/health" { return (200, "{\"status\":\"offline\",\"readyCount\":0}") }
        return (404, "{\"error\":\"S26U not reachable on current network\"}")
    }

    private func startPathMonitor() {
        let m = NWPathMonitor()
        m.pathUpdateHandler = { [weak self] path in
            guard let self else { return }
            var gws: [String] = []
            for gw in path.gateways {
                if case let .hostPort(host, _) = gw,
                   case let .ipv4(v4) = host,
                   let ip = Self.ipString(from: v4),
                   !ip.hasPrefix("127."), ip != "0.0.0.0" {
                    gws.append(ip)
                }
            }
            let wip = self.localWifiIps().first
            self.lock.lock()
            let changed = (gws != self.lastGateways) || (wip != self.lastWifiIp)
            self.lastGateways = gws
            self.lastWifiIp = wip
            if changed {
                self.cachedBaseUrl = nil
                self.lastVerified = .distantPast
            }
            self.lock.unlock()
            if changed {
                self.restartBonjour()
                self.refreshInBackground(force: true)
            }
        }
        m.start(queue: monitorQueue)
        monitor = m
    }

    private func startBonjour() {
        browser?.cancel()
        let b = NWBrowser(for: .bonjour(type: "_nuvio-lan._tcp", domain: nil), using: .tcp)
        b.browseResultsChangedHandler = { [weak self] results, _ in
            guard let self else { return }
            for res in results {
                let key = "\(res.endpoint)"
                self.lock.lock()
                let exists = self.pendingConns[key] != nil
                self.lock.unlock()
                if exists { continue }
                let conn = NWConnection(to: res.endpoint, using: .tcp)
                self.lock.lock(); self.pendingConns[key] = conn; self.lock.unlock()
                conn.stateUpdateHandler = { [weak self] st in
                    guard let self else { return }
                    switch st {
                    case .ready:
                        if case let .hostPort(host, port)? = conn.currentPath?.remoteEndpoint,
                           case let .ipv4(v4) = host,
                           let ip = Self.ipString(from: v4),
                           !ip.hasPrefix("127.") {
                            let base = "http://\(ip):\(port.rawValue)"
                            DispatchQueue.global(qos: .userInitiated).async {
                                if self.verifyHealth(base: base, timeout: 0.6) { self.setCached(base) }
                            }
                        }
                        conn.cancel()
                        self.lock.lock(); self.pendingConns.removeValue(forKey: key); self.lock.unlock()
                    case .failed, .cancelled:
                        self.lock.lock(); self.pendingConns.removeValue(forKey: key); self.lock.unlock()
                    default: break
                    }
                }
                conn.start(queue: self.monitorQueue)
            }
        }
        b.start(queue: monitorQueue)
        browser = b
    }

    private func restartBonjour() {
        monitorQueue.async { [weak self] in
            guard let self else { return }
            self.lock.lock()
            let conns = Array(self.pendingConns.values)
            self.pendingConns.removeAll()
            self.lock.unlock()
            conns.forEach { $0.cancel() }
            self.startBonjour()
        }
    }

    private func setCached(_ base: String) {
        lock.lock()
        cachedBaseUrl = base
        lastVerified = Date()
        lock.unlock()
    }

    private func refreshInBackground(force: Bool) {
        DispatchQueue.global(qos: .userInitiated).async { [weak self] in
            guard let self else { return }
            if force {
                self.lock.lock(); self.lastVerified = .distantPast; self.lock.unlock()
            }
            _ = self.resolveLiveBase()
        }
    }

    private func resolveLiveBase() -> String? {
        lock.lock()
        let cur = cachedBaseUrl
        let fresh = Date().timeIntervalSince(lastVerified) < 3.0
        lock.unlock()
        if let cur, fresh { return cur }
        if let cur, verifyHealth(base: cur, timeout: 0.45) {
            setCached(cur)
            return cur
        }
        return runDiscovery()
    }

    private func runDiscovery() -> String? {
        lock.lock()
        if let active = discoverGroup {
            lock.unlock()
            _ = active.wait(timeout: .now() + 2.5)
            lock.lock(); let res = cachedBaseUrl; lock.unlock()
            return res
        }
        let g = DispatchGroup()
        g.enter()
        discoverGroup = g
        let gws = lastGateways
        lock.unlock()

        defer {
            lock.lock(); discoverGroup = nil; lock.unlock()
            g.leave()
        }

        // 1. Instant Hotspot check: on S26U hotspot, gateway IS the S26 Ultra
        var priority: [String] = []
        for gw in gws where !priority.contains(gw) { priority.append(gw) }
        for ip in priority {
            let base = "http://\(ip):\(Self.port)"
            if verifyHealth(base: base, timeout: 0.45) {
                setCached(base)
                return base
            }
        }

        // 2. Parallel /24 Wi-Fi subnet scan (fallback when router blocks Bonjour)
        let locals = localWifiIps()
        var found: String?
        let foundLock = NSLock()
        let sem = DispatchSemaphore(value: 32)
        let scanGroup = DispatchGroup()
        var seen = Set(priority + locals)

        for lip in locals {
            let parts = lip.split(separator: ".")
            guard parts.count == 4 else { continue }
            let prefix = "\(parts[0]).\(parts[1]).\(parts[2])."
            for i in 1...254 {
                let candidate = "\(prefix)\(i)"
                if seen.contains(candidate) { continue }
                seen.insert(candidate)
                foundLock.lock(); let done = (found != nil); foundLock.unlock()
                if done { break }
                scanGroup.enter()
                sem.wait()
                DispatchQueue.global(qos: .userInitiated).async {
                    defer { sem.signal(); scanGroup.leave() }
                    foundLock.lock(); let already = (found != nil); foundLock.unlock()
                    if already { return }
                    let base = "http://\(candidate):\(Self.port)"
                    if self.verifyHealth(base: base, timeout: 0.4) {
                        foundLock.lock()
                        if found == nil { found = base }
                        foundLock.unlock()
                    }
                }
            }
        }
        _ = scanGroup.wait(timeout: .now() + 2.2)
        if let f = found { setCached(f); return f }
        lock.lock(); cachedBaseUrl = nil; lock.unlock()
        return nil
    }

    private func verifyHealth(base: String, timeout: TimeInterval) -> Bool {
        guard let url = URL(string: "\(base)/health") else { return false }
        var req = URLRequest(url: url, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: timeout)
        req.httpMethod = "GET"
        let sem = DispatchSemaphore(value: 0)
        var ok = false
        probeSession.dataTask(with: req) { data, resp, _ in
            defer { sem.signal() }
            if let h = resp as? HTTPURLResponse, h.statusCode == 200,
               let data, let s = String(data: data, encoding: .utf8),
               s.contains("\"readyCount\"") && s.contains("\"ok\"") {
                ok = true
            }
        }.resume()
        _ = sem.wait(timeout: .now() + timeout + 0.15)
        return ok
    }

    private func fetchUpstream(urlString: String) -> (code: Int, contentType: String?, body: Data)? {
        guard let url = URL(string: urlString) else { return nil }
        var req = URLRequest(url: url, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 4.5)
        req.httpMethod = "GET"
        let sem = DispatchSemaphore(value: 0)
        var out: (Int, String?, Data)?
        proxySession.dataTask(with: req) { data, resp, _ in
            defer { sem.signal() }
            if let h = resp as? HTTPURLResponse, let data {
                out = (h.statusCode, h.value(forHTTPHeaderField: "Content-Type"), data)
            }
        }.resume()
        _ = sem.wait(timeout: .now() + 5.2)
        return out
    }

    private func localWifiIps() -> [String] {
        var out: [String] = []
        var ifaddr: UnsafeMutablePointer<ifaddrs>?
        guard getifaddrs(&ifaddr) == 0, let first = ifaddr else { return out }
        defer { freeifaddrs(first) }
        var ptr: UnsafeMutablePointer<ifaddrs>? = first
        while let cur = ptr {
            let ifa = cur.pointee
            let name = String(cString: ifa.ifa_name)
            if let addr = ifa.ifa_addr, addr.pointee.sa_family == UInt8(AF_INET), name.hasPrefix("en") {
                var sin = addr.withMemoryRebound(to: sockaddr_in.self, capacity: 1) { $0.pointee }
                var buf = [CChar](repeating: 0, count: Int(INET_ADDRSTRLEN))
                if inet_ntop(AF_INET, &sin.sin_addr, &buf, socklen_t(INET_ADDRSTRLEN)) != nil {
                    let ip = String(cString: buf)
                    if !ip.hasPrefix("127.") && !ip.hasPrefix("169.254.") { out.append(ip) }
                }
            }
            ptr = ifa.ifa_next
        }
        return out
    }

    private static func ipString(from ipv4: IPv4Address) -> String? {
        let b = Array(ipv4.rawValue)
        guard b.count == 4 else { return nil }
        return "\(b[0]).\(b[1]).\(b[2]).\(b[3])"
    }

    private func sendResponse(fd: Int32, code: Int, status: String, contentType: String, body: Data, headOnly: BooleanLike) {
        let hdr = "HTTP/1.1 \(code) \(status)\r\nContent-Type: \(contentType)\r\nAccess-Control-Allow-Origin: *\r\nCache-Control: no-store\r\nContent-Length: \(body.count)\r\nConnection: close\r\n\r\n"
        var out = Data(hdr.utf8)
        if !headOnly && !body.isEmpty { out.append(body) }
        sendAll(fd: fd, data: out)
    }

    private typealias BooleanLike = Bool

    private func sendAll(fd: Int32, data: Data) {
        data.withUnsafeBytes { raw in
            guard let base = raw.baseAddress?.assumingMemoryBound(to: UInt8.self) else { return }
            var sent = 0
            while sent < data.count {
                let n = Darwin.send(fd, base.advanced(by: sent), data.count - sent, 0)
                if n <= 0 { break }
                sent += n
            }
        }
    }
}
// END_S26U_AUTO_PROXY
