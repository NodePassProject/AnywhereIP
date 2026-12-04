//
//  OutboundPacket.swift
//  AnywhereIP
//
//  Created by NodePassProject on 9/20/26.
//

import Foundation

public struct OutboundPacket: @unchecked Sendable {
    public let data: NSData
    public let isIPv6: Bool

    public init(data: NSData, isIPv6: Bool) {
        self.data = data
        self.isIPv6 = isIPv6
    }

    public init(byteCount: Int, isIPv6: Bool, _ fill: (UnsafeMutableRawBufferPointer) -> Void) {
        let bytes = calloc(1, max(byteCount, 1)).unsafelyUnwrapped
        fill(UnsafeMutableRawBufferPointer(start: bytes, count: byteCount))
        self.init(data: NSData(bytesNoCopy: bytes, length: byteCount, freeWhenDone: true), isIPv6: isIPv6)
    }

    init(buffer: PacketBuffer, length: Int, isIPv6: Bool) {
        let offset = isIPv6 ? 0 : IPv6Header.length - IPv4Header.length
        let bytes = (buffer.bytes + offset).assumingMemoryBound(to: UInt8.self)
        buffer.retain()
        let data = CFDataCreateWithBytesNoCopy(kCFAllocatorDefault, bytes, length, isIPv6 ? Self.ipv6Releaser : Self.ipv4Releaser)
        self.init(data: data.unsafelyUnwrapped, isIPv6: isIPv6)
    }

    private nonisolated(unsafe) static let ipv4Releaser = makeReleaser(offset: IPv6Header.length - IPv4Header.length)
    private nonisolated(unsafe) static let ipv6Releaser = makeReleaser(offset: 0)

    private static func makeReleaser(offset: Int) -> CFAllocator {
        var context = CFAllocatorContext(
            version: 0,
            info: UnsafeMutableRawPointer(bitPattern: offset + 1),
            retain: nil,
            release: nil,
            copyDescription: nil,
            allocate: { _, _, _ in nil },
            reallocate: nil,
            deallocate: { bytes, info in
                guard let bytes, let info else { return }
                PacketBuffer(containing: bytes, at: Int(bitPattern: info) - 1).release()
            },
            preferredSize: nil
        )
        return CFAllocatorCreate(kCFAllocatorDefault, &context).takeRetainedValue()
    }

    var flags: TCPHeader.Flags {
        TCPHeader.Flags(rawValue: CFDataGetBytePtr(data)[(isIPv6 ? IPv6Header.length : IPv4Header.length) + 13])
    }
}
