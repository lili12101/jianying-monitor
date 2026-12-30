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
import ApplicationServices

// MARK: - HTTP / H.264 server

final class WSClient {
    let connection: NWConnection
    private var pendingBytes = 0
    private let lock = NSLock()
    init(_ connection: NWConnection) { self.connection = connection }
    func sendBinary(_ pcm: Data) { send(pcm, opcode: 0x82) }
    func sendText(_ t: String) { send(Data(t.utf8), opcode: 0x81) }
    private func send(_ pcm: Data, opcode: UInt8) {
        lock.lock()
        if pendingBytes > 2_000_000 { lock.unlock(); return } // drop rather than build latency
        pendingBytes += pcm.count
        lock.unlock()
        var frame = Data()
        frame.append(opcode)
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
    private var clients: [ObjectIdentifier: WSClient] = [:]
    private var audioClients: [ObjectIdentifier: WSClient] = [:]
    var initSegment: Data?
    var codecString = "avc1.640028"
    var onVideoClientJoined: (() -> Void)?
    private let lock = NSLock()
    var onClientCountChanged: ((Int) -> Void)?

    init() {
        token = String((0..<6).map { _ in "abcdefghjkmnpqrstuvwxyz23456789".randomElement()! })
    }

    var clientCount: Int { lock.lock(); defer { lock.unlock() }; return clients.count }
    var hasAudioClients: Bool { lock.lock(); defer { lock.unlock() }; return !audioClients.isEmpty }
    func broadcastAudio(_ pcm: Data) {
        lock.lock(); let list = Array(audioClients.values); lock.unlock()
        for c in list { c.sendBinary(pcm) }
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

    func broadcastInit(_ seg: Data, codec: String) {
        lock.lock(); initSegment = seg; codecString = codec
        let list = Array(clients.values); lock.unlock()
        for c in list { c.sendText(codec); c.sendBinary(seg) }
    }
    func broadcast(_ fragment: Data, isKey: Bool) {
        lock.lock(); let list = Array(clients.values); lock.unlock()
        for c in list { c.sendBinary(fragment) }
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
            if path.hasPrefix("/audio") || path.hasPrefix("/video") {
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
                    let client = WSClient(conn)
                    self.lock.lock()
                    if path.hasPrefix("/video") {
                        self.clients[ObjectIdentifier(conn)] = client
                        let seg = self.initSegment; let codec = self.codecString
                        self.lock.unlock()
                        if let seg { client.sendText(codec); client.sendBinary(seg) }
                        self.notifyCount(); self.onVideoClientJoined?()
                    } else {
                        self.audioClients[ObjectIdentifier(conn)] = client
                        self.lock.unlock()
                    }
                })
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
<body><video id="c" muted playsinline autoplay></video><div id="hud"></div>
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
// --- video: H.264 fMP4 over websocket -> MSE ---
(function(){
  const video=document.getElementById('c');
  const MS=window.ManagedMediaSource||window.MediaSource;
  if(!MS){document.getElementById('hud').textContent='此浏览器不支持 MSE，请升级 iOS';return;}
  const ms=new MS(); video.src=URL.createObjectURL(ms);
  let sb=null,queue=[],codec=null;
  function pump(){ if(sb&&!sb.updating&&queue.length){ try{sb.appendBuffer(queue.shift());}catch(e){queue=[];} } }
  function connect(){
    const ws=new WebSocket('ws://'+location.host+'/video?t='+token);
    ws.binaryType='arraybuffer';
    ws.onmessage=e=>{
      if(typeof e.data==='string'){ codec=e.data; return; }
      if(!sb){
        if(ms.readyState!=='open'){ queue.push(e.data); return; }
        sb=ms.addSourceBuffer('video/mp4; codecs="'+(codec||'avc1.640028')+'"');
        sb.mode='sequence'; sb.addEventListener('updateend',pump);
      }
      queue.push(e.data); if(queue.length>120)queue.splice(0,queue.length-120); pump();
      if(video.buffered.length){ const end=video.buffered.end(video.buffered.length-1);
        if(end-video.currentTime>0.6) video.currentTime=end-0.15; }
      video.play().catch(()=>{});
    };
    ws.onclose=()=>setTimeout(connect,800);
  }
  ms.addEventListener('sourceopen',connect);
})();
</script></body></html>
"""
    }
}

import VideoToolbox

// MARK: - H.264 hardware encoder + fragmented MP4 muxer (low latency)

func box(_ type: String, _ payload: Data) -> Data {
    var d = Data()
    var size = UInt32(payload.count + 8).bigEndian
    withUnsafeBytes(of: &size) { d.append(contentsOf: $0) }
    d.append(type.data(using: .ascii)!)
    d.append(payload)
    return d
}
func fullBox(_ type: String, _ version: UInt8, _ flags: UInt32, _ payload: Data) -> Data {
    var p = Data([version, UInt8((flags >> 16) & 0xff), UInt8((flags >> 8) & 0xff), UInt8(flags & 0xff)])
    p.append(payload); return box(type, p)
}
extension Data {
    mutating func u8(_ v: UInt8) { append(v) }
    mutating func u16(_ v: UInt16) { var x = v.bigEndian; Swift.withUnsafeBytes(of: &x) { append(contentsOf: $0) } }
    mutating func u32(_ v: UInt32) { var x = v.bigEndian; Swift.withUnsafeBytes(of: &x) { append(contentsOf: $0) } }
    mutating func u64(_ v: UInt64) { var x = v.bigEndian; Swift.withUnsafeBytes(of: &x) { append(contentsOf: $0) } }
    mutating func s32(_ v: Int32) { u32(UInt32(bitPattern: v)) }
    mutating func fourCC(_ s: String) { append(s.data(using: .ascii)!) }
    mutating func zeros(_ n: Int) { append(Data(repeating: 0, count: n)) }
}

final class H264Encoder {
    var onInit: ((Data, String) -> Void)?        // fMP4 init segment, codec string
    var onFragment: ((Data, Bool) -> Void)?      // moof+mdat, isKeyframe
    private var session: VTCompressionSession?
    private var width = 0, height = 0
    private var seq: UInt32 = 1
    private var decodeTime: UInt64 = 0
    private var lastPTS: CMTime?
    private var sentInit = false
    var forceKeyframe = true
    private let lock = NSLock()

    func encode(_ pixelBuffer: CVPixelBuffer, pts: CMTime) {
        lock.lock(); defer { lock.unlock() }
        let w = CVPixelBufferGetWidth(pixelBuffer), h = CVPixelBufferGetHeight(pixelBuffer)
        if session == nil || w != width || h != height {
            teardown(); width = w; height = h; sentInit = false; decodeTime = 0; lastPTS = nil
            var s: VTCompressionSession?
            let spec: [CFString: Any] = [kVTVideoEncoderSpecification_EnableHardwareAcceleratedVideoEncoder: true]
            let status = VTCompressionSessionCreate(allocator: nil, width: Int32(w), height: Int32(h),
                codecType: kCMVideoCodecType_H264, encoderSpecification: spec as CFDictionary,
                imageBufferAttributes: nil, compressedDataAllocator: nil,
                outputCallback: { ref, _, status, _, sample in
                    guard status == noErr, let sample, let ref else { return }
                    Unmanaged<H264Encoder>.fromOpaque(ref).takeUnretainedValue().handle(sample)
                }, refcon: Unmanaged.passUnretained(self).toOpaque(), compressionSessionOut: &s)
            guard status == noErr, let s else { NSLog("VT session failed \(status)"); return }
            session = s
            VTSessionSetProperty(s, key: kVTCompressionPropertyKey_RealTime, value: kCFBooleanTrue)
            VTSessionSetProperty(s, key: kVTCompressionPropertyKey_AllowFrameReordering, value: kCFBooleanFalse)
            VTSessionSetProperty(s, key: kVTCompressionPropertyKey_ProfileLevel, value: kVTProfileLevel_H264_High_AutoLevel)
            VTSessionSetProperty(s, key: kVTCompressionPropertyKey_AverageBitRate, value: NSNumber(value: 14_000_000))
            VTSessionSetProperty(s, key: kVTCompressionPropertyKey_MaxKeyFrameInterval, value: NSNumber(value: 60))
            VTSessionSetProperty(s, key: kVTCompressionPropertyKey_MaxKeyFrameIntervalDuration, value: NSNumber(value: 1.0))
            VTSessionSetProperty(s, key: kVTCompressionPropertyKey_ExpectedFrameRate, value: NSNumber(value: 60))
            VTCompressionSessionPrepareToEncodeFrames(s)
        }
        guard let session else { return }
        var props: [CFString: Any] = [:]
        if forceKeyframe { props[kVTEncodeFrameOptionKey_ForceKeyFrame] = true; forceKeyframe = false }
        VTCompressionSessionEncodeFrame(session, imageBuffer: pixelBuffer,
            presentationTimeStamp: pts, duration: CMTime(value: 1, timescale: 60),
            frameProperties: props as CFDictionary, sourceFrameRefcon: nil, infoFlagsOut: nil)
    }
    private func teardown() {
        if let s = session { VTCompressionSessionCompleteFrames(s, untilPresentationTimeStamp: .invalid); VTCompressionSessionInvalidate(s) }
        session = nil
    }
    func stop() { lock.lock(); teardown(); lock.unlock() }

    private func handle(_ sample: CMSampleBuffer) {
        guard let fmt = CMSampleBufferGetFormatDescription(sample) else { return }
        let isKey = (CMSampleBufferGetSampleAttachmentsArray(sample, createIfNecessary: false)
            .flatMap { ($0 as? [[CFString: Any]])?.first?[kCMSampleAttachmentKey_NotSync] as? Bool } ?? false) == false
        if !sentInit || isKey {
            if let (initSeg, codec) = makeInit(fmt) { onInit?(initSeg, codec); sentInit = true }
        }
        guard let block = CMSampleBufferGetDataBuffer(sample) else { return }
        var length = 0; var ptr: UnsafeMutablePointer<CChar>?
        guard CMBlockBufferGetDataPointer(block, atOffset: 0, lengthAtOffsetOut: nil,
              totalLengthOut: &length, dataPointerOut: &ptr) == noErr, let ptr else { return }
        let avcc = Data(bytes: ptr, count: length) // already length-prefixed AVCC
        let pts = CMSampleBufferGetPresentationTimeStamp(sample)
        var durMs: UInt32 = 16
        if let last = lastPTS {
            let d = CMTimeSubtract(pts, last).seconds
            if d > 0.001 && d < 0.5 { durMs = UInt32(d * 1000) }
        }
        lastPTS = pts
        onFragment?(makeFragment(avcc, duration: durMs, isKey: isKey), isKey)
        decodeTime += UInt64(durMs)
    }

    private func makeInit(_ fmt: CMFormatDescription) -> (Data, String)? {
        var spsPtr: UnsafePointer<UInt8>?; var spsLen = 0; var count = 0; var nalLen: Int32 = 0
        guard CMVideoFormatDescriptionGetH264ParameterSetAtIndex(fmt, parameterSetIndex: 0,
              parameterSetPointerOut: &spsPtr, parameterSetSizeOut: &spsLen,
              parameterSetCountOut: &count, nalUnitHeaderLengthOut: &nalLen) == noErr,
              let spsPtr, spsLen >= 4 else { return nil }
        let sps = Data(bytes: spsPtr, count: spsLen)
        var pps = Data()
        if count > 1 {
            var p: UnsafePointer<UInt8>?; var l = 0
            if CMVideoFormatDescriptionGetH264ParameterSetAtIndex(fmt, parameterSetIndex: 1,
                parameterSetPointerOut: &p, parameterSetSizeOut: &l,
                parameterSetCountOut: nil, nalUnitHeaderLengthOut: nil) == noErr, let p { pps = Data(bytes: p, count: l) }
        }
        let codec = String(format: "avc1.%02x%02x%02x", sps[1], sps[2], sps[3])
        // avcC
        var avcC = Data([1, sps[1], sps[2], sps[3], 0xff, 0xe1])
        avcC.u16(UInt16(sps.count)); avcC.append(sps); avcC.u8(1); avcC.u16(UInt16(pps.count)); avcC.append(pps)
        // avc1 sample entry
        var avc1 = Data(); avc1.zeros(6); avc1.u16(1); avc1.zeros(16)
        avc1.u16(UInt16(width)); avc1.u16(UInt16(height))
        avc1.u32(0x00480000); avc1.u32(0x00480000); avc1.u32(0); avc1.u16(1)
        avc1.zeros(32); avc1.u16(0x18); avc1.s32(-1)
        avc1.append(box("avcC", avcC))
        var stsd = Data(); stsd.u32(1); stsd.append(box("avc1", avc1))
        var stbl = Data()
        stbl.append(fullBox("stsd", 0, 0, stsd))
        var e = Data(); e.u32(0); stbl.append(fullBox("stts", 0, 0, e))
        stbl.append(fullBox("stsc", 0, 0, e)); stbl.append(fullBox("stsz", 0, 0, { var d = Data(); d.u32(0); d.u32(0); return d }()))
        stbl.append(fullBox("stco", 0, 0, e))
        var dinf = Data(); var url = Data(); dinf.append(box("dref", { var d = Data([0,0,0,0,0,0,0,1]); d.append(fullBox("url ", 0, 1, Data())); return d }()))
        _ = url
        var minf = Data()
        minf.append(fullBox("vmhd", 0, 1, { var d = Data(); d.u16(0); d.u16(0); d.u16(0); d.u16(0); return d }()))
        minf.append(box("dinf", dinf)); minf.append(box("stbl", stbl))
        var hdlr = Data(); hdlr.u32(0); hdlr.fourCC("vide"); hdlr.zeros(12); hdlr.append("VideoHandler\0".data(using: .utf8)!)
        var mdhd = Data(); mdhd.u32(0); mdhd.u32(0); mdhd.u32(1000); mdhd.u32(0); mdhd.u16(0x55c4); mdhd.u16(0)
        var mdia = Data(); mdia.append(fullBox("mdhd", 0, 0, mdhd)); mdia.append(fullBox("hdlr", 0, 0, hdlr)); mdia.append(box("minf", minf))
        var tkhd = Data(); tkhd.u32(0); tkhd.u32(0); tkhd.u32(1); tkhd.u32(0); tkhd.u32(0)
        tkhd.zeros(8); tkhd.s32(0); tkhd.u16(0); tkhd.u16(0); tkhd.u16(0); tkhd.u16(0)
        for v in [0x00010000,0,0, 0,0x00010000,0, 0,0,0x40000000] as [Int32] { tkhd.s32(v) }
        tkhd.u32(UInt32(width) << 16); tkhd.u32(UInt32(height) << 16)
        var trak = Data(); trak.append(fullBox("tkhd", 0, 3, tkhd)); trak.append(box("mdia", mdia))
        var mvhd = Data(); mvhd.u32(0); mvhd.u32(0); mvhd.u32(1000); mvhd.u32(0)
        mvhd.u32(0x00010000); mvhd.u16(0x0100); mvhd.u16(0); mvhd.zeros(8)
        for v in [0x00010000,0,0, 0,0x00010000,0, 0,0,0x40000000] as [Int32] { mvhd.s32(v) }
        mvhd.zeros(24); mvhd.u32(2)
        var trex = Data(); trex.u32(1); trex.u32(1); trex.u32(0); trex.u32(0); trex.u32(0)
        var moov = Data(); moov.append(fullBox("mvhd", 0, 0, mvhd)); moov.append(box("trak", trak))
        moov.append(box("mvex", fullBox("trex", 0, 0, trex)))
        var ftyp = Data(); ftyp.fourCC("isom"); ftyp.u32(0x200)
        for b in ["isom","iso6","avc1","mp41"] { ftyp.fourCC(b) }
        return (box("ftyp", ftyp) + box("moov", moov), codec)
    }

    private func makeFragment(_ avcc: Data, duration: UInt32, isKey: Bool) -> Data {
        var mfhd = Data(); mfhd.u32(seq); seq += 1
        var tfhd = Data(); tfhd.u32(1)
        var tfdt = Data(); tfdt.u64(decodeTime)
        // trun: data-offset + sample duration/size/flags
        var trun = Data(); trun.u32(1)
        let moofSize = 8 + (8 + 4 + 4) + 8 + (8 + 4 + 4) + (8 + 4 + 8) + (8 + 4 + 4 + 4 + 16)
        trun.s32(Int32(moofSize + 8))
        trun.u32(duration); trun.u32(UInt32(avcc.count))
        trun.u32(isKey ? 0x02000000 : 0x01010000); trun.u32(0)
        var traf = Data()
        traf.append(fullBox("tfhd", 0, 0x020000, tfhd))
        traf.append(fullBox("tfdt", 1, 0, tfdt))
        traf.append(fullBox("trun", 0, 0x000701, trun))
        var moof = Data(); moof.append(fullBox("mfhd", 0, 0, mfhd)); moof.append(box("traf", traf))
        return box("moof", moof) + box("mdat", avcc)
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
    var initialRect: NSRect?
    var snapRects: [NSRect] = []
    var dragMode = 0 // 0 new, 1 move, 2 resize-corner, 3 resize-edge
    var dragCorner = 0 // 0 BL 1 BR 2 TL 3 TR ; edge: 0 L 1 R 2 B 3 T
    var dragOffset = NSPoint.zero
    var onFinish: ((NSRect) -> Void)?
    var onCancel: (() -> Void)?
    var aspectRatio: CGFloat?
    private var mouseLocal: NSPoint?

    func constrainedRect(from s: NSPoint, to c: NSPoint) -> NSRect {
        var w = abs(c.x - s.x), h = abs(c.y - s.y)
        if let r = aspectRatio { h = max(h, w / r); w = h * r }
        let x = c.x >= s.x ? s.x : s.x - w
        let y = c.y >= s.y ? s.y : s.y - h
        return NSRect(x: x, y: y, width: w, height: h)
    }
    private func snapped(_ r: NSRect) -> NSRect {
        var r = r
        for t in snapRects {
            for (mine, theirs) in [(r.minX,t.minX),(r.minX,t.maxX),(r.maxX,t.minX),(r.maxX,t.maxX)] where abs(mine-theirs) < 8 {
                r.origin.x += theirs - mine
            }
            for (mine, theirs) in [(r.minY,t.minY),(r.minY,t.maxY),(r.maxY,t.minY),(r.maxY,t.maxY)] where abs(mine-theirs) < 8 {
                r.origin.y += theirs - mine
            }
        }
        return r
    }
    override var acceptsFirstResponder: Bool { true }
    override func acceptsFirstMouse(for event: NSEvent?) -> Bool { true }
    override func viewDidMoveToWindow() {
        super.viewDidMoveToWindow()
        if let r = initialRect { rectGlobal = r }
        if let win = window {
            win.acceptsMouseMovedEvents = true
            let area = NSTrackingArea(rect: bounds, options: [.mouseMoved,.activeAlways,.inVisibleRect], owner: self)
            addTrackingArea(area)
        }
    }
    override func mouseMoved(with event: NSEvent) {
        mouseLocal = convert(event.locationInWindow, from: nil); needsDisplay = true
    }
    override func draw(_ dirtyRect: NSRect) {
        guard let win = window else { return }
        let global: NSRect?
        if let r = rectGlobal { global = r }
        else if let s = startGlobal, let c = currentGlobal { global = constrainedRect(from: s, to: c) }
        else { global = nil }
        // dim everything, punch hole
        NSColor.black.withAlphaComponent(0.45).setFill(); bounds.fill()
        guard let g = global else {
            if let m = mouseLocal { drawCrosshair(m) }
            drawHint(); return
        }
        let rect = NSRect(origin: win.convertPoint(fromScreen: g.origin), size: g.size)
        NSGraphicsContext.saveGraphicsState()
        NSGraphicsContext.current?.compositingOperation = .clear; rect.fill()
        NSGraphicsContext.restoreGraphicsState()
        // rule-of-thirds guides
        NSColor.white.withAlphaComponent(0.25).setStroke()
        for i in 1...2 {
            let x = rect.minX + rect.width * CGFloat(i)/3, y = rect.minY + rect.height * CGFloat(i)/3
            let v = NSBezierPath(); v.move(to: NSPoint(x:x,y:rect.minY)); v.line(to: NSPoint(x:x,y:rect.maxY)); v.lineWidth=1; v.stroke()
            let h = NSBezierPath(); h.move(to: NSPoint(x:rect.minX,y:y)); h.line(to: NSPoint(x:rect.maxX,y:y)); h.lineWidth=1; h.stroke()
        }
        NSColor.systemGreen.setStroke()
        let path = NSBezierPath(rect: rect); path.lineWidth = 3; path.stroke()
        // 8 handles
        let pts = [NSPoint(x:rect.minX,y:rect.minY),NSPoint(x:rect.midX,y:rect.minY),NSPoint(x:rect.maxX,y:rect.minY),
                   NSPoint(x:rect.minX,y:rect.midY),NSPoint(x:rect.maxX,y:rect.midY),
                   NSPoint(x:rect.minX,y:rect.maxY),NSPoint(x:rect.midX,y:rect.maxY),NSPoint(x:rect.maxX,y:rect.maxY)]
        for pt in pts {
            NSColor.white.setFill(); NSColor.systemGreen.setStroke()
            let c = NSBezierPath(ovalIn: NSRect(x:pt.x-8,y:pt.y-8,width:16,height:16)); c.fill(); c.lineWidth=2; c.stroke()
        }
        let label = rectGlobal == nil ? "\(Int(rect.width)) × \(Int(rect.height))"
            : "\(Int(rect.width)) × \(Int(rect.height)) · 拖动移动 · 拖边/角缩放 · 方向键微调(Shift×10) · 回车/双击确认 · R重框 · Esc取消"
        let attrs: [NSAttributedString.Key: Any] = [
            .font: NSFont.systemFont(ofSize: 15, weight: .semibold),
            .foregroundColor: NSColor.white,
            .backgroundColor: NSColor.black.withAlphaComponent(0.75)]
        let size = label.size(withAttributes: attrs)
        var ly = rect.maxY + 10
        if ly + size.height > bounds.height - 8 { ly = rect.minY - size.height - 10 }
        let lx = min(max(8, rect.minX), max(8, bounds.width - size.width - 8))
        label.draw(at: NSPoint(x: lx, y: ly), withAttributes: attrs)
    }
    private func drawCrosshair(_ m: NSPoint) {
        NSColor.white.withAlphaComponent(0.5).setStroke()
        let v = NSBezierPath(); v.move(to: NSPoint(x:m.x,y:0)); v.line(to: NSPoint(x:m.x,y:bounds.height)); v.lineWidth=1; v.stroke()
        let h = NSBezierPath(); h.move(to: NSPoint(x:0,y:m.y)); h.line(to: NSPoint(x:bounds.width,y:m.y)); h.lineWidth=1; h.stroke()
    }
    private func drawHint() {
        let text = "拖动框选剪映预览画面 · Esc 取消"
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
        if event.clickCount == 2, let r = rectGlobal, r.contains(m) { onFinish?(r); return }
        if let r = rectGlobal {
            // 框内（离边 16pt 以上）优先移动；只有贴着边/角才缩放
            if r.insetBy(dx: 16, dy: 16).contains(m) {
                dragMode = 1; dragOffset = NSPoint(x: m.x-r.minX, y: m.y-r.minY); return
            }
            let corners = [NSPoint(x:r.minX,y:r.minY),NSPoint(x:r.maxX,y:r.minY),
                           NSPoint(x:r.minX,y:r.maxY),NSPoint(x:r.maxX,y:r.maxY)]
            if let i = corners.firstIndex(where: { hypot($0.x-m.x,$0.y-m.y) < 20 }) {
                dragMode = 2; dragCorner = i; return
            }
            if abs(m.x-r.minX)<12 && m.y>r.minY && m.y<r.maxY { dragMode=3; dragCorner=0; return }
            if abs(m.x-r.maxX)<12 && m.y>r.minY && m.y<r.maxY { dragMode=3; dragCorner=1; return }
            if abs(m.y-r.minY)<12 && m.x>r.minX && m.x<r.maxX { dragMode=3; dragCorner=2; return }
            if abs(m.y-r.maxY)<12 && m.x>r.minX && m.x<r.maxX { dragMode=3; dragCorner=3; return }
            if r.contains(m) {
                dragMode = 1; dragOffset = NSPoint(x: m.x-r.minX, y: m.y-r.minY); return
            }
            // click outside: start a fresh selection (no need to press R first)
            rectGlobal = nil
        }
        dragMode = 0; startGlobal = m; currentGlobal = m; needsDisplay = true
    }
    override func mouseDragged(with event: NSEvent) {
        let m = NSEvent.mouseLocation
        mouseLocal = convert(event.locationInWindow, from: nil)
        if dragMode == 1, var r = rectGlobal {
            r.origin = NSPoint(x: m.x-dragOffset.x, y: m.y-dragOffset.y); rectGlobal = r
        } else if dragMode == 2, let r = rectGlobal {
            // anchor = opposite corner
            let anchors = [NSPoint(x:r.maxX,y:r.maxY),NSPoint(x:r.minX,y:r.maxY),
                           NSPoint(x:r.maxX,y:r.minY),NSPoint(x:r.minX,y:r.minY)]
            rectGlobal = constrainedRect(from: anchors[dragCorner], to: m)
        } else if dragMode == 3, var r = rectGlobal {
            switch dragCorner {
            case 0: let w = r.maxX-m.x; if w>40 { r.origin.x=m.x; r.size.width=w }
            case 1: if m.x-r.minX>40 { r.size.width=m.x-r.minX }
            case 2: let h = r.maxY-m.y; if h>40 { r.origin.y=m.y; r.size.height=h }
            default: if m.y-r.minY>40 { r.size.height=m.y-r.minY }
            }
            if let ratio = aspectRatio { // keep ratio, grow from center
                let h = r.width/ratio; r.origin.y += (r.height-h)/2; r.size.height = h
            }
            rectGlobal = r
        } else { currentGlobal = m }
        needsDisplay = true
    }
    override func mouseUp(with event: NSEvent) {
        if dragMode == 1, let r = rectGlobal { rectGlobal = snapped(r) }
        if dragMode == 0, let s = startGlobal {
            let rect = constrainedRect(from: s, to: NSEvent.mouseLocation)
            startGlobal = nil; currentGlobal = nil
            if rect.width >= 40 && rect.height >= 40 { rectGlobal = snapped(rect) }
        }
        dragMode = 0; needsDisplay = true
    }
    override func keyDown(with event: NSEvent) {
        let step: CGFloat = event.modifierFlags.contains(.shift) ? 10 : 1
        switch event.keyCode {
        case 53: onCancel?()
        case 15: rectGlobal = nil; needsDisplay = true // R
        case 36, 76: if let r = rectGlobal { onFinish?(r) }
        case 123: rectGlobal?.origin.x -= step; needsDisplay = true
        case 124: rectGlobal?.origin.x += step; needsDisplay = true
        case 125: rectGlobal?.origin.y -= step; needsDisplay = true
        case 126: rectGlobal?.origin.y += step; needsDisplay = true
        default: super.keyDown(with: event)
        }
    }
}

// MARK: - Auto-detect Jianying preview rect (Accessibility + window list)

enum PreviewDetector {
    /// Returns candidate rects in Cocoa global coords (bottom-left origin), best first.
    static func candidates(aspect: CGFloat?) -> [NSRect] {
        var scored: [(NSRect, Double)] = []
        let apps = NSWorkspace.shared.runningApplications.filter {
            ($0.bundleIdentifier ?? "").hasPrefix("com.lemon.lvpro")
                || ($0.localizedName ?? "").contains("剪映")
                || ($0.localizedName ?? "").contains("VideoFusion")
                || ($0.localizedName ?? "").contains("CapCut")
        }
        let primaryH = NSScreen.screens.first?.frame.height ?? 0
        func toCocoa(_ r: CGRect) -> NSRect { // AX/CG coords are top-left origin
            NSRect(x: r.minX, y: primaryH - r.maxY, width: r.width, height: r.height)
        }
        func score(_ r: NSRect, bonus: Double) -> Double {
            guard r.width >= 120, r.height >= 120 else { return -1 }
            var sc = bonus + Double(r.width * r.height) / 1_000_000.0
            if let a = aspect {
                let diff = abs(Double(r.width / r.height) - Double(a))
                if diff < 0.08 { sc += 60 } else if diff < 0.25 { sc += 25 } else { sc -= diff * 20 }
            }
            // preview is usually in upper half of screen
            if r.midY > primaryH * 0.45 { sc += 8 }
            return sc
        }
        // 1) Accessibility tree walk
        for app in apps {
            let root = AXUIElementCreateApplication(app.processIdentifier)
            AXUIElementSetMessagingTimeout(root, 0.3)
            var visited = 0
            func walk(_ el: AXUIElement, depth: Int) {
                guard depth <= 12, visited < 1500 else { return }
                visited += 1
                var posRef: CFTypeRef?, sizeRef: CFTypeRef?
                var roleRef: CFTypeRef?, descRef: CFTypeRef?, titleRef: CFTypeRef?
                AXUIElementCopyAttributeValue(el, kAXPositionAttribute as CFString, &posRef)
                AXUIElementCopyAttributeValue(el, kAXSizeAttribute as CFString, &sizeRef)
                AXUIElementCopyAttributeValue(el, kAXRoleAttribute as CFString, &roleRef)
                AXUIElementCopyAttributeValue(el, kAXDescriptionAttribute as CFString, &descRef)
                AXUIElementCopyAttributeValue(el, kAXTitleAttribute as CFString, &titleRef)
                if let posRef, let sizeRef,
                   CFGetTypeID(posRef) == AXValueGetTypeID(), CFGetTypeID(sizeRef) == AXValueGetTypeID() {
                    var pt = CGPoint.zero, sz = CGSize.zero
                    AXValueGetValue(posRef as! AXValue, .cgPoint, &pt)
                    AXValueGetValue(sizeRef as! AXValue, .cgSize, &sz)
                    let role = (roleRef as? String) ?? ""
                    let text = ((descRef as? String) ?? "") + ((titleRef as? String) ?? "")
                    var bonus = 0.0
                    let low = text.lowercased()
                    for kw in ["preview","player","预览","播放器","画布","canvas","video"] where low.contains(kw) { bonus += 80 }
                    if role == "AXImage" || role == "AXVideo" || role == "AXWebArea" { bonus += 15 }
                    if role == "AXWindow" || role == "AXSplitGroup" || role == "AXGroup" { bonus += 2 }
                    let rect = toCocoa(CGRect(origin: pt, size: sz))
                    let sc = score(rect, bonus: bonus)
                    // only keep plausible preview-sized, aspect-ish elements
                    if sc > 20 { scored.append((rect, sc)) }
                }
                var childrenRef: CFTypeRef?
                if AXUIElementCopyAttributeValue(el, kAXChildrenAttribute as CFString, &childrenRef) == .success,
                   let children = childrenRef as? [AXUIElement] {
                    for c in children { walk(c, depth: depth + 1) }
                }
            }
            walk(root, depth: 0)
        }
        // 2) Window-list fallback: largest Jianying window, fit aspect into its upper-right area
        if scored.isEmpty, let info = CGWindowListCopyWindowInfo([.optionOnScreenOnly, .excludeDesktopElements], kCGNullWindowID) as? [[String: Any]] {
            let pids = Set(apps.map { Int($0.processIdentifier) })
            var best: CGRect?
            for w in info {
                guard let pid = w[kCGWindowOwnerPID as String] as? Int, pids.contains(pid),
                      let b = w[kCGWindowBounds as String] as? [String: Any],
                      let rect = CGRect(dictionaryRepresentation: b as CFDictionary) else { continue }
                if best == nil || rect.width * rect.height > best!.width * best!.height { best = rect }
            }
            if let win = best, win.width > 600, win.height > 400 {
                // heuristic: preview sits upper area, right of left panels, above timeline
                let area = CGRect(x: win.minX + win.width * 0.38, y: win.minY + win.height * 0.06,
                                  width: win.width * 0.58, height: win.height * 0.62)
                var rect = area
                if let a = aspect {
                    if area.width / area.height > a { rect.size.width = area.height * a; rect.origin.x = area.midX - rect.width/2 }
                    else { rect.size.height = area.width / a; rect.origin.y = area.midY - rect.height/2 }
                }
                scored.append((toCocoa(rect), 10))
            }
        }
        // dedupe near-identical, sort by score
        var out: [NSRect] = []
        for (r, _) in scored.sorted(by: { $0.1 > $1.1 }) {
            if !out.contains(where: { abs($0.minX-r.minX)<6 && abs($0.minY-r.minY)<6 && abs($0.width-r.width)<6 && abs($0.height-r.height)<6 }) {
                out.append(r)
            }
            if out.count >= 6 { break }
        }
        return out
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
    nonisolated let encoder = H264Encoder()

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
        encoder.onInit = { [weak self] seg, codec in self?.server.broadcastInit(seg, codec: codec) }
        encoder.onFragment = { [weak self] frag, isKey in self?.server.broadcast(frag, isKey: isKey) }
        server.onVideoClientJoined = { [weak self] in self?.encoder.forceKeyframe = true }
    }

    // 「框选预览区域」一个按钮：先在后台自动找预览框（不卡鼠标），
    // 找到就预填框选层确认/微调，没找到直接手动框选。
    func autoSelectRegion() {
        let ratio: CGFloat? = aspect == "9:16" ? 9.0/16.0 : aspect == "16:9" ? 16.0/9.0 : aspect == "1:1" ? 1.0 : nil
        status = "正在找剪映预览框…"
        Task.detached(priority: .userInitiated) {
            let found = PreviewDetector.candidates(aspect: ratio)
            await MainActor.run { [weak self] in
                guard let self else { return }
                if let best = found.first {
                    self.status = "已自动找到预览框，检查位置后回车确认，不对就拖动调整或按 R 重框"
                    self.selectRegion(prefill: best, snaps: found)
                } else {
                    self.status = "没自动找到预览框（可能需要辅助功能权限），请手动框选"
                    self.selectRegion()
                }
            }
        }
    }
    func selectRegion(prefill: NSRect? = nil, snaps: [NSRect] = []) {
        closeOverlays()
        if prefill == nil { status = "在剪映预览画面上拖动框选…" }
        let saved = UserDefaults.standard.array(forKey: "lastRect") as? [Double]
        let lastRect = saved.flatMap { $0.count == 4 ? NSRect(x:$0[0],y:$0[1],width:$0[2],height:$0[3]) : nil }
        NSApp.activate(ignoringOtherApps: true)
        for screen in NSScreen.screens {
            let view = SelectionView(frame: NSRect(origin: .zero, size: screen.frame.size))
            view.initialRect = prefill ?? lastRect
            view.snapRects = snaps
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
        UserDefaults.standard.set([Double(rect.minX),Double(rect.minY),Double(rect.width),Double(rect.height)], forKey: "lastRect")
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
            let base = "https://cdn.jsdelivr.net/gh/lili12101/jianying-monitor@main/"
            let dir = FileManager.default.homeDirectoryForCurrentUser
                .appendingPathComponent("Library/Application Support/JianyingMonitor/update")
            try? FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
            for name in ["main.swift", "Info.plist", "一键安装并打开.command"] {
                guard let url = URL(string: base + name.addingPercentEncoding(withAllowedCharacters: .urlPathAllowed)!),
                      let (data, _) = try? await URLSession.shared.data(from: url), data.count > 100 else {
                    // 下载失败不挡本地新版：本地更新文件夹里已有安装脚本就直接装本地的
                    let localScript = dir.appendingPathComponent("一键安装并打开.command")
                    let localMain = dir.appendingPathComponent("main.swift")
                    if FileManager.default.fileExists(atPath: localScript.path),
                       FileManager.default.fileExists(atPath: localMain.path) {
                        await MainActor.run {
                            self.status = "连不上更新服务器，改装本地新版，装好会自动重开…"
                            let proc = Process()
                            proc.executableURL = URL(fileURLWithPath: "/bin/zsh")
                            proc.arguments = ["-c", "nohup /bin/zsh '\(localScript.path)' >/dev/null 2>&1 &"]
                            try? proc.run()
                            DispatchQueue.main.asyncAfter(deadline: .now() + 0.5) { NSApp.terminate(nil) }
                        }
                    } else {
                        await MainActor.run { self.status = "检查更新失败：连不上更新服务器" }
                    }
                    return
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
            config.minimumFrameInterval = CMTime(value: 1, timescale: 60)
            config.pixelFormat = kCVPixelFormatType_32BGRA
            config.showsCursor = false
            config.queueDepth = 2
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
            let vol = NSAppleScript(source: "output volume of (get volume settings)")?.executeAndReturnError(nil).int32Value ?? 50
            UserDefaults.standard.set(Int(vol), forKey: "savedVolume")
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
        if UserDefaults.standard.object(forKey: "savedVolume") != nil {
            let vol = UserDefaults.standard.integer(forKey: "savedVolume")
            NSAppleScript(source: "set volume output volume \(vol) without output muted")?.executeAndReturnError(nil)
        }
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
        encoder.encode(pixelBuffer, pts: CMSampleBufferGetPresentationTimeStamp(sampleBuffer))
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
                Button("框选预览区域") { controller.autoSelectRegion() }.controlSize(.extraLarge).font(.system(size:26,weight:.bold))
                Button(controller.isRunning ? "停止监看" : "开始监看") { controller.toggle() }
                    .keyboardShortcut(.defaultAction).controlSize(.extraLarge).font(.system(size:26,weight:.bold))
            }

            Text("提示：点「框选预览区域」会自动找预览框，不对再拖动调整或按 R 重框。剪映窗口移动或缩放后重新框一次。")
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
