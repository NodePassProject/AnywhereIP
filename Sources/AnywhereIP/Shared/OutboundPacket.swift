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
        self.init(data: PacketData(buffer: buffer, bytes: buffer.bytes + offset, length: length), isIPv6: isIPv6)
    }

    var flags: TCPHeader.Flags {
        TCPHeader.Flags(rawValue: data.bytes.load(fromByteOffset: (isIPv6 ? IPv6Header.length : IPv4Header.length) + 13, as: UInt8.self))
    }
}

private final class PacketData: NSData {
    private let buffer: PacketBuffer
    private let start: UnsafeRawPointer
    private let count: Int

    init(buffer: PacketBuffer, bytes: UnsafeRawPointer, length: Int) {
        buffer.retain()
        self.buffer = buffer
        start = bytes
        count = length
        super.init()
    }

    required init?(coder: NSCoder) {
        nil
    }

    override var bytes: UnsafeRawPointer { start }

    override var length: Int { count }

    deinit {
        buffer.release()
    }
}
