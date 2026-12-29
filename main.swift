import AppKit
import SwiftUI
import ScreenCaptureKit
import Network
import CoreImage
import CoreMedia
import CoreVideo
import Darwin
import CommonCrypto
import ImageIO

// MARK: - HTTP / MJPEG server

final class StreamClient {
    let connection: NWConnection
    private var busy = false
    private let lock = NSLock()

    init(_ connection: NWConnection) { self.connection = connection }

    func sendFrame(_ jpeg: Data) {
        lock.lock()
        if busy { lock.unlock(); return }
        busy = true
        lock.unlock()

        var data = Data()
        data.append("--frame\r\nContent-Type: image/jpeg\r\nContent-Length: \(jpeg.count)\r\n\r\n".data(using: .utf8)!)
        data.append(jpeg)
        data.append("\r\n".data(using: .utf8)!)
        connection.send(content: data, completion: .contentProcessed { [weak self] _ in
            guard let self else { return }
            self.lock.lock(); self.busy = false; self.lock.unlock()
        })
    }
}

final class AudioClient {
    let connection: NWConnection
    private var pendingBytes = 0
    private let lock = NSLock()
    init(_ connection: NWConnection) { self.connection = connection }
    func sendPCM(_ pcm: Data) {
        lock.lock()
        if pendingBytes > 96_000 { lock.unlock(); return } // drop rather than build latency
        pendingBytes += pcm.count
        lock.unlock()
        var frame = Data()
        frame.append(0x82) // FIN + binary
        if pcm.count < 126 {
            frame.append(UInt8(pcm.count))
        } else if pcm.count <= 0xFFFF {
            frame.append(126)
            frame.append(UInt8((pcm.count >> 8) & 0xFF))
            frame.append(UInt8(pcm.count & 0xFF))
        } else {
            frame.append(127)
            var len = UInt64(pcm.count).bigEndian
            withUnsafeBytes(of: &len) { frame.append(contentsOf: $0) }
        }
        frame.append(pcm)
        connection.send(content: frame, completion: .contentProcessed { [weak self] _ in
            guard let self else { return }
            self.lock.lock(); self.pendingBytes -= pcm.count; self.lock.unlock()
        })
    }
}

final class FrameGate {
    private var busy = false
    private let lock = NSLock()
    func tryEnter() -> Bool {
        lock.lock(); defer { lock.unlock() }
        if busy { return false }
        busy = true; return true
    }
    func leave() { lock.lock(); busy = false; lock.unlock() }
}

final class MonitorServer {
    let port: UInt16 = 8765
    let token: String
    private var listener: NWListener?
    private var clients: [ObjectIdentifier: StreamClient] = [:]
    private var audioClients: [ObjectIdentifier: AudioClient] = [:]
    private let lock = NSLock()
    var latestFrame: Data?
    var onClientCountChanged: ((Int) -> Void)?

    init() {
        token = String((0..<6).map { _ in "abcdefghjkmnpqrstuvwxyz23456789".randomElement()! })
    }

    var clientCount: Int { lock.lock(); defer { lock.unlock() }; return clients.count }
    var hasAudioClients: Bool { lock.lock(); defer { lock.unlock() }; return !audioClients.isEmpty }
    func broadcastAudio(_ pcm: Data) {
        lock.lock(); let list = Array(audioClients.values); lock.unlock()
        for c in list { c.sendPCM(pcm) }
    }

    func start() {
        guard listener == nil else { return }
        do {
            let params = NWParameters.tcp
            params.allowLocalEndpointReuse = true
            if let tcp = params.defaultProtocolStack.transportProtocol as? NWProtocolTCP.Options {
                tcp.noDelay = true
            }
            let l = try NWListener(using: params, on: NWEndpoint.Port(rawValue: port)!)
            l.newConnectionHandler = { [weak self] conn in self?.handle(conn) }
            l.start(queue: .global(qos: .userInitiated))
            listener = l
        } catch {
            NSLog("MonitorServer start failed: \(error)")
        }
    }

    func broadcast(_ jpeg: Data) {
        lock.lock()
        latestFrame = jpeg
        let list = Array(clients.values)
        lock.unlock()
        for c in list { c.sendFrame(jpeg) }
    }

    private func notifyCount() {
        let n = clientCount
        DispatchQueue.main.async { [weak self] in self?.onClientCountChanged?(n) }
    }

    private func handle(_ conn: NWConnection) {
        conn.stateUpdateHandler = { [weak self] state in
            if case .failed = state { self?.remove(conn) }
            if case .cancelled = state { self?.remove(conn) }
        }
        conn.start(queue: .global(qos: .userInitiated))
        conn.receive(minimumIncompleteLength: 1, maximumLength: 16384) { [weak self] data, _, _, _ in
            guard let self, let data, let text = String(data: data, encoding: .utf8) else {
                conn.cancel(); return
            }
            let firstLine = text.components(separatedBy: "\r\n").first ?? ""
            let parts = firstLine.split(separator: " ")
            guard parts.count >= 2 else { conn.cancel(); return }
            let path = String(parts[1])
            guard path.contains("t=\(self.token)") else {
                self.respond(conn, status: "403 Forbidden", type: "text/plain", body: Data("forbidden".utf8))
                return
            }
            if path.hasPrefix("/audio") {
                // Minimal WebSocket handshake (server -> client binary PCM only)
                var key: String?
                for line in text.components(separatedBy: "\r\n") {
                    if line.lowercased().hasPrefix("sec-websocket-key:") {
                        key = line.split(separator: ":", maxSplits: 1).last?
                            .trimmingCharacters(in: .whitespaces)
                    }
                }
                guard let key else { conn.cancel(); return }
                let acceptSource = key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
                var digest = [UInt8](repeating: 0, count: Int(CC_SHA1_DIGEST_LENGTH))
                _ = acceptSource.withCString { CC_SHA1($0, CC_LONG(strlen($0)), &digest) }
                let accept = Data(digest).base64EncodedString()
                let resp = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: \(accept)\r\n\r\n"
                conn.send(content: resp.data(using: .utf8), completion: .contentProcessed { [weak self] _ in
                    guard let self else { return }
                    self.lock.lock()
                    self.audioClients[ObjectIdentifier(conn)] = AudioClient(conn)
                    self.lock.unlock()
                })
            } else if path.hasPrefix("/stream") {
                let header = "HTTP/1.1 200 OK\r\nContent-Type: multipart/x-mixed-replace; boundary=frame\r\nCache-Control: no-cache, no-store\r\nConnection: keep-alive\r\n\r\n"
                conn.send(content: header.data(using: .utf8), completion: .contentProcessed { [weak self] _ in
                    guard let self else { return }
                    let client = StreamClient(conn)
                    self.lock.lock()
                    self.clients[ObjectIdentifier(conn)] = client
                    let latest = self.latestFrame
                    self.lock.unlock()
                    self.notifyCount()
                    if let latest { client.sendFrame(latest) }
                })
            } else if path.hasPrefix("/snapshot") {
                self.lock.lock(); let frame = self.latestFrame; self.lock.unlock()
                if let frame {
                    self.respond(conn, status: "200 OK", type: "image/jpeg", body: frame)
                } else {
                    self.respond(conn, status: "503 Service Unavailable", type: "text/plain", body: Data("no frame yet".utf8))
                }
            } else {
                self.respond(conn, status: "200 OK", type: "text/html; charset=utf-8", body: Data(self.pageHTML().utf8))
            }
        }
    }

    private func remove(_ conn: NWConnection) {
        lock.lock()
        let existed = clients.removeValue(forKey: ObjectIdentifier(conn)) != nil
        _ = audioClients.removeValue(forKey: ObjectIdentifier(conn))
        lock.unlock()
        if existed { notifyCount() }
    }

    private func respond(_ conn: NWConnection, status: String, type: String, body: Data) {
        var head = "HTTP/1.1 \(status)\r\nContent-Type: \(type)\r\nContent-Length: \(body.count)\r\nCache-Control: no-cache, no-store\r\nConnection: close\r\n\r\n"
        var data = Data(head.utf8); data.append(body)
        conn.send(content: data, completion: .contentProcessed { _ in conn.cancel() })
        head = ""
        _ = head
    }

    private func pageHTML() -> String {
        """
<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>剪映监看</title>
<style>html,body{margin:0;height:100%;background:#000;overflow:hidden}
#c{width:100vw;height:100dvh;object-fit:contain;display:block}
#start{position:fixed;inset:0;display:flex;align-items:center;justify-content:center;
background:rgba(0,0,0,.55);color:#fff;font:600 20px -apple-system;z-index:2}
#hud{position:fixed;top:10px;left:10px;color:#0f0;font:13px monospace;
text-shadow:0 1px 3px #000;z-index:1}</style></head>
<body><img id="c"><div id="hud"></div>
<div id="start">点一下开始监看（带声音）</div>
<script>
const token='\(token)';
// --- audio: 48kHz stereo int16 PCM over websocket ---
let audioCtx=null,nextTime=0;
function startAudio(){
  audioCtx=new (window.AudioContext||window.webkitAudioContext)({sampleRate:48000});
  audioCtx.resume();
  const ws=new WebSocket('ws://'+location.host+'/audio?t='+token);
  ws.binaryType='arraybuffer';
  ws.onmessage=e=>{
    const pcm=new Int16Array(e.data);
    const n=Math.floor(pcm.length/2);
    if(!n)return;
    const buffer=audioCtx.createBuffer(2,n,48000);
    const L=buffer.getChannelData(0),R=buffer.getChannelData(1);
    for(let i=0;i<n;i++){L[i]=pcm[2*i]/32768;R[i]=pcm[2*i+1]/32768;}
    const src=audioCtx.createBufferSource();src.buffer=buffer;
    src.connect(audioCtx.destination);
    const now=audioCtx.currentTime;
    if(nextTime<now+0.03||nextTime>now+0.6)nextTime=now+0.15;
    src.start(nextTime); nextTime+=buffer.duration;
  };
  ws.onclose=()=>setTimeout(()=>{if(audioCtx)startAudio();},800);
}
document.getElementById('start').onclick=e=>{
  e.target.style.display='none';
  startAudio();
  document.documentElement.requestFullscreen?.();
  if('wakeLock' in navigator)navigator.wakeLock.request('screen').catch(()=>{});
};
document.getElementById('c').src='/stream?t='+token;
</script></body></html>
"""
    }
}

func localIPv4() -> String? {
    var ifaddr: UnsafeMutablePointer<ifaddrs>?
    guard getifaddrs(&ifaddr) == 0, let first = ifaddr else { return nil }
    defer { freeifaddrs(ifaddr) }
    var candidates: [(String, String)] = []
    var ptr: UnsafeMutablePointer<ifaddrs>? = first
    while let cur = ptr {
        let flags = Int32(cur.pointee.ifa_flags)
        if let addr = cur.pointee.ifa_addr,
           addr.pointee.sa_family == UInt8(AF_INET),
           (flags & IFF_UP) != 0, (flags & IFF_LOOPBACK) == 0 {
            var host = [CChar](repeating: 0, count: Int(NI_MAXHOST))
            if getnameinfo(addr, socklen_t(addr.pointee.sa_len), &host, socklen_t(host.count), nil, 0, NI_NUMERICHOST) == 0 {
                let name = String(cString: cur.pointee.ifa_name)
                candidates.append((name, String(cString: host)))
            }
        }
        ptr = cur.pointee.ifa_next
    }
    // Prefer wired: iPhone USB hotspot is 172.20.10.x on a non-en0 interface.
    if let usb = candidates.first(where: { $0.1.hasPrefix("172.20.10.") || $0.1 == "192.168.2.1" }) { return usb.1 }
    if let wired = candidates.first(where: { $0.0 != "en0" && $0.0.hasPrefix("en") && !$0.1.hasPrefix("169.254.") }) { return wired.1 }
    if let en0 = candidates.first(where: { $0.0 == "en0" }) { return en0.1 }
    return candidates.first?.1
}

// MARK: - Region selection overlay

final class KeyWindow: NSWindow {
    override var canBecomeKey: Bool { true }
    override var canBecomeMain: Bool { true }
}

final class SelectionView: NSView {
    var startGlobal: NSPoint?
    var currentGlobal: NSPoint?
    var rectGlobal: NSRect?
    var dragMode = 0 // 0 new, 1 move, 2 resize
    var dragOffset = NSPoint.zero
    var onFinish: ((NSRect) -> Void)?
    var onCancel: (() -> Void)?
    var aspectRatio: CGFloat?
    func constrainedRect(from s: NSPoint, to c: NSPoint) -> NSRect {
        var w = abs(c.x - s.x), h = abs(c.y - s.y)
        if let r = aspectRatio { h = max(h, w / r); w = h * r }
        let x = c.x >= s.x ? s.x : s.x - w
        let y = c.y >= s.y ? s.y : s.y - h
        return NSRect(x: x, y: y, width: w, height: h)
    }
    override var acceptsFirstResponder: Bool { true }
    override func acceptsFirstMouse(for event: NSEvent?) -> Bool { true }
    override func draw(_ dirtyRect: NSRect) {
        NSColor.black.withAlphaComponent(0.35).setFill(); bounds.fill()
        guard let win = window else { return }
        let global: NSRect?
        if let r = rectGlobal { global = r }
        else if let s = startGlobal, let c = currentGlobal { global = constrainedRect(from: s, to: c) }
        else { global = nil }
        guard let g = global else { drawHint(); return }
        let rect = NSRect(origin: win.convertPoint(fromScreen: g.origin), size: g.size)
        NSGraphicsContext.saveGraphicsState()
        NSGraphicsContext.current?.compositingOperation = .clear; rect.fill()
        NSGraphicsContext.restoreGraphicsState()
        NSColor.systemGreen.setStroke()
        let path = NSBezierPath(rect: rect); path.lineWidth = 3; path.stroke()
        for pt in [NSPoint(x: rect.minX, y: rect.minY), NSPoint(x: rect.maxX, y: rect.minY),
                   NSPoint(x: rect.minX, y: rect.maxY), NSPoint(x: rect.maxX, y: rect.maxY)] {
            NSColor.systemGreen.setFill()
            NSRect(x: pt.x - 7, y: pt.y - 7, width: 14, height: 14).fill()
        }
        let label = rectGlobal == nil ? "\(Int(rect.width)) × \(Int(rect.height))"
            : "\(Int(rect.width)) × \(Int(rect.height)) · 拖动移动 · 拖角缩放 · 回车确认 · R重框 · Esc取消"
        let attrs: [NSAttributedString.Key: Any] = [
            .font: NSFont.systemFont(ofSize: 15, weight: .semibold),
            .foregroundColor: NSColor.white,
            .backgroundColor: NSColor.black.withAlphaComponent(0.7)]
        label.draw(at: NSPoint(x: rect.minX + 6, y: rect.maxY + 8), withAttributes: attrs)
    }
    private func drawHint() {
        let text = "拖动框选剪映的预览画面 · Esc 取消"
        let attrs: [NSAttributedString.Key: Any] = [
            .font: NSFont.systemFont(ofSize: 20, weight: .semibold),
            .foregroundColor: NSColor.white,
            .backgroundColor: NSColor.black.withAlphaComponent(0.55)]
        let size = text.size(withAttributes: attrs)
        text.draw(at: NSPoint(x: (bounds.width - size.width) / 2,
                              y: bounds.height - size.height - 60), withAttributes: attrs)
    }
    override func mouseDown(with event: NSEvent) {
        let m = NSEvent.mouseLocation
        if event.clickCount == 2, let r = rectGlobal { onFinish?(r); return }
        if let r = rectGlobal {
            let corners = [NSPoint(x: r.minX, y: r.minY), NSPoint(x: r.maxX, y: r.minY),
                           NSPoint(x: r.minX, y: r.maxY), NSPoint(x: r.maxX, y: r.maxY)]
            if corners.contains(where: { hypot($0.x - m.x, $0.y - m.y) < 48 }) {
                dragMode = 2; startGlobal = NSPoint(x: r.minX, y: r.maxY); return
            }
            if r.insetBy(dx: -36, dy: -36).contains(m) {
                dragMode = 1; dragOffset = NSPoint(x: m.x - r.minX, y: m.y - r.minY); return
            }
        }
        if rectGlobal != nil { return }
        dragMode = 0
        startGlobal = m; currentGlobal = m; needsDisplay = true
    }
    override func mouseDragged(with event: NSEvent) {
        let m = NSEvent.mouseLocation
        if dragMode == 1, var r = rectGlobal {
            r.origin = NSPoint(x: m.x - dragOffset.x, y: m.y - dragOffset.y); rectGlobal = r
        } else if dragMode == 2, let s = startGlobal {
            rectGlobal = constrainedRect(from: s, to: m)
        } else { currentGlobal = m }
        needsDisplay = true
    }
    override func mouseUp(with event: NSEvent) {
        if dragMode == 0, let s = startGlobal {
            let rect = constrainedRect(from: s, to: NSEvent.mouseLocation)
            startGlobal = nil; currentGlobal = nil
            if rect.width >= 40 && rect.height >= 40 { rectGlobal = rect }
        }
        dragMode = 0; needsDisplay = true
    }
    override func keyDown(with event: NSEvent) {
        if event.keyCode == 53 { onCancel?() }
        else if event.keyCode == 15 { rectGlobal = nil; needsDisplay = true }
        else if event.keyCode == 36 || event.keyCode == 76, let r = rectGlobal { onFinish?(r) }
        else { super.keyDown(with: event) }
    }
}

// MARK: - Monitor controller

@MainActor
final class MonitorController: NSObject, ObservableObject, SCStreamOutput, SCStreamDelegate {
    @Published var status = "先打开剪映，再点「框选预览区域」"
    @Published var isRunning = false
    @Published var clientCount = 0
    @Published var selectedInfo = "还没选区域"
    @Published var aspect = "9:16"

    nonisolated let server = MonitorServer()
    private var stream: SCStream?
    private var overlayWindows: [NSWindow] = []
    private var cursorPushed = false
    private var selectionRect: NSRect?
    private var selectionScreen: NSScreen?
    nonisolated private let ciContext = CIContext(options: [.useSoftwareRenderer: false])
    private let frameQueue = DispatchQueue(label: "monitor.frames", qos: .userInitiated)
    private let audioQueue = DispatchQueue(label: "monitor.audio", qos: .userInitiated)
    nonisolated private let frameGate = FrameGate()

    var urlString: String {
        let host = localIPv4() ?? "\(ProcessInfo.processInfo.hostName).local"
        return "http://\(host):\(server.port)/?t=\(server.token)"
    }

    override init() {
        super.init()
        server.onClientCountChanged = { [weak self] n in
            Task { @MainActor in self?.clientCount = n }
        }
        server.start()
    }

    func selectRegion() {
        closeOverlays()
        status = "在剪映预览画面上拖动框选…"
        NSApp.activate(ignoringOtherApps: true)
        for screen in NSScreen.screens {
            let view = SelectionView(frame: NSRect(origin: .zero, size: screen.frame.size))
            view.aspectRatio = aspect == "9:16" ? 9.0/16.0 : aspect == "16:9" ? 16.0/9.0 : aspect == "1:1" ? 1.0 : nil
            view.onFinish = { [weak self] rect in
                Task { @MainActor in self?.finishSelection(rect) }
            }
            view.onCancel = { [weak self] in
                Task { @MainActor in
                    self?.closeOverlays()
                    self?.status = "已取消框选"
                }
            }
            // contentRect is relative to the given screen's origin, so origin must be zero
            // to cover that display fully (screen.frame would double-offset external displays).
            let win = KeyWindow(contentRect: NSRect(origin: .zero, size: screen.frame.size),
                               styleMask: .borderless,
                               backing: .buffered, defer: false, screen: screen)
            win.isReleasedWhenClosed = false
            win.isOpaque = false
            win.backgroundColor = .clear
            win.level = .screenSaver
            win.collectionBehavior = [.canJoinAllSpaces, .fullScreenAuxiliary]
            win.contentView = view
            win.makeKeyAndOrderFront(nil)
            win.makeFirstResponder(view)
            overlayWindows.append(win)
        }
        if !cursorPushed { NSCursor.crosshair.push(); cursorPushed = true }
    }

    private func closeOverlays() {
        for w in overlayWindows { w.orderOut(nil); w.close() }
        overlayWindows.removeAll()
        if cursorPushed { NSCursor.pop(); cursorPushed = false }
    }

    private func finishSelection(_ rect: NSRect) {
        closeOverlays()
        let center = NSPoint(x: rect.midX, y: rect.midY)
        guard let screen = NSScreen.screens.first(where: { NSMouseInRect(center, $0.frame, false) })
                ?? NSScreen.main else {
            status = "没找到框选所在的屏幕，再试一次"
            return
        }
        selectionRect = rect
        selectionScreen = screen
        selectedInfo = "已框选 \(Int(rect.width)) × \(Int(rect.height))（\(screen.localizedName)）"
        Task { await startCapture() }
    }

    var connectionInfo: String {
        let host = localIPv4() ?? ""
        return (host.hasPrefix("172.20.10.") || host == "192.168.2.1") ? "有线连接（USB）" : "Wi-Fi 连接"
    }
    func checkUpdate() {
        status = "正在检查更新…"
        Task {
            let base = "https://raw.githubusercontent.com/lili12101/jianying-monitor/main/"
            let dir = FileManager.default.homeDirectoryForCurrentUser
                .appendingPathComponent("Library/Application Support/JianyingMonitor/update")
            try? FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
            for name in ["main.swift", "Info.plist", "一键安装并打开.command"] {
                guard let url = URL(string: base + name.addingPercentEncoding(withAllowedCharacters: .urlPathAllowed)!),
                      let (data, _) = try? await URLSession.shared.data(from: url), data.count > 100 else {
                    await MainActor.run { self.status = "检查更新失败：连不上更新服务器" }; return
                }
                try? data.write(to: dir.appendingPathComponent(name))
            }
            await MainActor.run {
                self.status = "正在更新，装好会自动重开…"
                let script = dir.appendingPathComponent("一键安装并打开.command")
                let proc = Process()
                proc.executableURL = URL(fileURLWithPath: "/bin/zsh")
                proc.arguments = ["-c", "nohup /bin/zsh '\(script.path)' >/dev/null 2>&1 &"]
                try? proc.run()
                DispatchQueue.main.asyncAfter(deadline: .now() + 0.5) { NSApp.terminate(nil) }
            }
        }
    }
    func enableWired() {
        status = "正在开启有线共享，请输入电脑密码…"
        let script = """
        do shell script "/usr/libexec/PlistBuddy -c 'Set :NAT:Enabled 1' /Library/Preferences/SystemConfiguration/com.apple.nat.plist 2>/dev/null; /bin/launchctl load -w /System/Library/LaunchDaemons/com.apple.InternetSharing.plist 2>/dev/null; /bin/launchctl kickstart -k system/com.apple.InternetSharing 2>/dev/null; true" with administrator privileges
        """
        var err: NSDictionary?
        NSAppleScript(source: script)?.executeAndReturnError(&err)
        status = err == nil ? "有线已开启：插上数据线，重新打开本工具扫码" : "开启失败：请重试，或先开手机个人热点再插线"
    }
    func toggle() {
        if isRunning {
            Task { await stopCapture() }
        } else if selectionRect != nil {
            Task { await startCapture() }
        } else {
            selectRegion()
        }
    }

    private func startCapture() async {
        guard let rect = selectionRect, let screen = selectionScreen else { return }
        await stopCapture(silent: true)
        if !CGPreflightScreenCaptureAccess() {
            CGRequestScreenCaptureAccess()
            status = "还没拿到屏幕录制权限：请在 系统设置 → 隐私与安全性 → 屏幕录制 里允许「剪映监看2.7」，然后退出并重新打开本工具再框选。"
            return
        }
        status = "正在启动监看…"
        do {
            let content = try await SCShareableContent.excludingDesktopWindows(false, onScreenWindowsOnly: true)
            guard let displayID = screen.deviceDescription[NSDeviceDescriptionKey("NSScreenNumber")] as? NSNumber,
                  let display = content.displays.first(where: { $0.displayID == displayID.uint32Value })
                    ?? content.displays.first else {
                status = "找不到显示器，重新框选一次试试"
                return
            }
            // Only Jianying's audio (and windows): filter by application.
            // 剪映专业版 bundle id is com.lemon.lvpro; include its helper processes too.
            let jianyingApps = content.applications.filter { app in
                app.bundleIdentifier.hasPrefix("com.lemon.lvpro")
                    || app.applicationName.contains("剪映")
                    || app.applicationName.contains("VideoFusion")
                    || app.applicationName.contains("CapCut")
            }
            guard !jianyingApps.isEmpty else {
                status = "没找到正在运行的剪映：先打开剪映，再重新框选。声音只取剪映的，其他 App 不会进来。"
                return
            }
            let filter = SCContentFilter(display: display, including: jianyingApps, exceptingWindows: [])

            let localX = rect.minX - screen.frame.minX
            let localY = screen.frame.maxY - rect.maxY
            let scale = max(screen.backingScaleFactor, 3)
            var pixelW = rect.width * scale
            var pixelH = rect.height * scale
            let maxSide: CGFloat = ((localIPv4() ?? "").hasPrefix("172.20.10.") || localIPv4() == "192.168.2.1") ? 1920 : 1080
            if max(pixelW, pixelH) > maxSide {
                let k = maxSide / max(pixelW, pixelH)
                pixelW *= k; pixelH *= k
            }
            let config = SCStreamConfiguration()
            config.sourceRect = CGRect(x: localX, y: localY, width: rect.width, height: rect.height)
            config.width = max(2, Int(pixelW.rounded()))
            config.height = max(2, Int(pixelH.rounded()))
            config.minimumFrameInterval = CMTime(value: 1, timescale: 30)
            config.pixelFormat = kCVPixelFormatType_32BGRA
            config.showsCursor = false
            config.queueDepth = 3
            config.capturesAudio = true
            config.sampleRate = 48_000
            config.channelCount = 2
            config.excludesCurrentProcessAudio = true
            config.scalesToFit = true

            let s = SCStream(filter: filter, configuration: config, delegate: self)
            try s.addStreamOutput(self, type: .screen, sampleHandlerQueue: frameQueue)
            try s.addStreamOutput(self, type: .audio, sampleHandlerQueue: audioQueue)
            try await s.startCapture()
            stream = s
            isRunning = true
            NSAppleScript(source: "set volume output muted true")?.executeAndReturnError(nil)
            status = "监看中：用 iPhone 扫码或打开下面的地址"
        } catch {
            isRunning = false
            status = "启动失败：\(error.localizedDescription)。请到 系统设置 → 隐私与安全性 → 屏幕录制 里允许「剪映监看2.7」，然后重新打开本工具。"
        }
    }

    private func stopCapture(silent: Bool = false) async {
        if let s = stream {
            try? await s.stopCapture()
            stream = nil
        }
        isRunning = false
        NSAppleScript(source: "set volume output muted false")?.executeAndReturnError(nil)
        if !silent { status = "已停止。点「开始监看」可按原区域继续" }
    }

    nonisolated func stream(_ stream: SCStream, didOutputSampleBuffer sampleBuffer: CMSampleBuffer, of type: SCStreamOutputType) {
        if type == .audio {
            guard server.hasAudioClients, let pcm = Self.pcmInt16(from: sampleBuffer) else { return }
            server.broadcastAudio(pcm)
            return
        }
        guard type == .screen,
              CMSampleBufferIsValid(sampleBuffer),
              let pixelBuffer = CMSampleBufferGetImageBuffer(sampleBuffer) else { return }
        guard server.clientCount > 0 else { return }
        // Drop frames instead of queueing them: latency matters more than every frame.
        guard frameGate.tryEnter() else { return }
        let gate = frameGate
        let server = self.server
        let context = ciContext
        DispatchQueue.global(qos: .userInitiated).async {
            defer { gate.leave() }
            let image = CIImage(cvPixelBuffer: pixelBuffer)
            guard let cg = context.createCGImage(image, from: image.extent) else { return }
            let data = NSMutableData()
            guard let dest = CGImageDestinationCreateWithData(data, "public.jpeg" as CFString, 1, nil) else { return }
            CGImageDestinationAddImage(dest, cg, [kCGImageDestinationLossyCompressionQuality: 0.85] as CFDictionary)
            guard CGImageDestinationFinalize(dest) else { return }
            server.broadcast(data as Data)
        }
    }

    /// Convert a ScreenCaptureKit audio buffer to interleaved stereo Int16 PCM.
    nonisolated private static func pcmInt16(from sampleBuffer: CMSampleBuffer) -> Data? {
        guard let format = CMSampleBufferGetFormatDescription(sampleBuffer),
              let asbdPtr = CMAudioFormatDescriptionGetStreamBasicDescription(format) else { return nil }
        let asbd = asbdPtr.pointee
        let channels = max(1, Int(asbd.mChannelsPerFrame))
        let isFloat = (asbd.mFormatFlags & kAudioFormatFlagIsFloat) != 0
        let bits = Int(asbd.mBitsPerChannel)
        let nonInterleaved = (asbd.mFormatFlags & kAudioFormatFlagIsNonInterleaved) != 0

        var blockBuffer: CMBlockBuffer?
        var listSize = 0
        var status = CMSampleBufferGetAudioBufferListWithRetainedBlockBuffer(
            sampleBuffer, bufferListSizeNeededOut: &listSize,
            bufferListOut: nil, bufferListSize: 0,
            blockBufferAllocator: nil, blockBufferMemoryAllocator: nil,
            flags: 0, blockBufferOut: &blockBuffer)
        guard status == noErr, listSize > 0 else { return nil }
        let raw = UnsafeMutableRawPointer.allocate(byteCount: listSize, alignment: MemoryLayout<AudioBufferList>.alignment)
        defer { raw.deallocate() }
        let listPtr = raw.bindMemory(to: AudioBufferList.self, capacity: 1)
        status = CMSampleBufferGetAudioBufferListWithRetainedBlockBuffer(
            sampleBuffer, bufferListSizeNeededOut: nil,
            bufferListOut: listPtr, bufferListSize: listSize,
            blockBufferAllocator: nil, blockBufferMemoryAllocator: nil,
            flags: 0, blockBufferOut: &blockBuffer)
        guard status == noErr else { return nil }

        let buffers = UnsafeMutableAudioBufferListPointer(listPtr)
        guard !buffers.isEmpty else { return nil }
        let bytesPerSample = max(1, bits / 8)
        let frames: Int
        if nonInterleaved {
            frames = Int(buffers[0].mDataByteSize) / bytesPerSample
        } else {
            frames = Int(buffers[0].mDataByteSize) / (bytesPerSample * channels)
        }
        guard frames > 0 else { return nil }

        func sample(frame: Int, channel: Int) -> Float {
            let ch = min(channel, channels - 1)
            let buffer = nonInterleaved ? buffers[min(ch, buffers.count - 1)] : buffers[0]
            guard let data = buffer.mData else { return 0 }
            let index = nonInterleaved ? frame : frame * channels + ch
            if isFloat && bits == 32 {
                return data.bindMemory(to: Float.self, capacity: index + 1)[index]
            } else if bits == 16 {
                return Float(data.bindMemory(to: Int16.self, capacity: index + 1)[index]) / 32768
            } else if bits == 32 {
                return Float(data.bindMemory(to: Int32.self, capacity: index + 1)[index]) / 2147483648
            }
            return 0
        }

        var out = Data(capacity: frames * 4)
        for f in 0..<frames {
            for ch in 0..<2 {
                let v = max(-1, min(1, sample(frame: f, channel: ch)))
                var s16 = Int16(v * 32767).littleEndian
                withUnsafeBytes(of: &s16) { out.append(contentsOf: $0) }
            }
        }
        return out
    }

    nonisolated func stream(_ stream: SCStream, didStopWithError error: Error) {
        Task { @MainActor in
            self.isRunning = false
            self.stream = nil
            self.status = "监看中断：\(error.localizedDescription)。重新框选一次即可。"
        }
    }
}

// MARK: - UI

struct ContentView: View {
    @StateObject private var controller = MonitorController()

    var body: some View {
        VStack(spacing: 16) {
            Text("剪映监看").font(.largeTitle.bold())
            Text(controller.status)
                .multilineTextAlignment(.center)
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)

            if let qr = qrImage(controller.urlString) {
                Image(nsImage: qr)
                    .interpolation(.none)
                    .resizable()
                    .frame(width: 180, height: 180)
                    .background(Color.white)
                    .cornerRadius(8)
                Text("iPhone 相机扫码打开（\(controller.connectionInfo)）")
                    .font(.title3).foregroundStyle(.secondary)
            }

            Text(controller.urlString)
                .font(.system(.callout, design: .monospaced))
                .textSelection(.enabled)

            Text("\(controller.selectedInfo) · 已连接手机 \(controller.clientCount) 台")
                .font(.title3).foregroundStyle(.secondary)

            HStack(spacing: 12) {
                Text("框选比例").font(.title3).foregroundStyle(.secondary)
                Picker("", selection: $controller.aspect) {
                    Text("自由").tag("自由"); Text("9:16").tag("9:16")
                    Text("16:9").tag("16:9"); Text("1:1").tag("1:1")
                }.pickerStyle(.segmented).frame(width: 300).controlSize(.large)
                Button("检查更新") { controller.checkUpdate() }.controlSize(.extraLarge).font(.system(size:24,weight:.bold))
                Button("一键开启有线") { controller.enableWired() }.controlSize(.extraLarge).font(.system(size:24,weight:.bold))
            }
            HStack(spacing: 12) {
                Button("打开权限设置") {
                    if let url = URL(string: "x-apple.systempreferences:com.apple.preference.security?Privacy_ScreenCapture") {
                        NSWorkspace.shared.open(url)
                    }
                }.controlSize(.extraLarge).font(.system(size:24,weight:.bold))
                Button("框选预览区域") { controller.selectRegion() }.controlSize(.extraLarge).font(.system(size:26,weight:.bold))
                Button(controller.isRunning ? "停止监看" : "开始监看") { controller.toggle() }
                    .keyboardShortcut(.defaultAction).controlSize(.extraLarge).font(.system(size:26,weight:.bold))
            }

            Text("提示：剪映窗口移动或缩放后，重新框选一次。画面+剪映声音一起传，手机点一下开始。")
                .font(.body).foregroundStyle(.tertiary)
        }
        .padding(24)
        .frame(width: 720)
    }

    private func qrImage(_ string: String) -> NSImage? {
        guard let filter = CIFilter(name: "CIQRCodeGenerator") else { return nil }
        filter.setValue(Data(string.utf8), forKey: "inputMessage")
        filter.setValue("M", forKey: "inputCorrectionLevel")
        guard let output = filter.outputImage else { return nil }
        let scaled = output.transformed(by: CGAffineTransform(scaleX: 10, y: 10))
        let rep = NSCIImageRep(ciImage: scaled)
        let image = NSImage(size: rep.size)
        image.addRepresentation(rep)
        return image
    }
}

@main
struct JianyingMonitorApp: App {
    var body: some Scene {
        WindowGroup("剪映监看") {
            ContentView()
        }
        .windowResizability(.contentSize)
    }
}
