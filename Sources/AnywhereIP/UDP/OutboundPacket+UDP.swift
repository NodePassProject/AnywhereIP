//
//  OutboundPacket+UDP.swift
//  AnywhereIP
//
//  Created by NodePassProject on 9/25/26.
//

import Foundation

extension OutboundPacket {
    static let datagramCapacity = PacketBuffer.capacity - IPv6Header.length - UDPHeader.length

    public init?(datagram payload: Data, from source: IPEndpoint, to destination: IPEndpoint) {
        guard payload.count <= Self.datagramCapacity else { return nil }
        self.init(datagramFrom: source, to: destination) { buffer in
            payload.withUnsafeBytes { buffer.copyMemory(from: $0) }
            return payload.count
        }
    }

    public init?(
        datagramFrom source: IPEndpoint,
        to destination: IPEndpoint,
        filling fill: (UnsafeMutableRawBufferPointer) throws -> Int?
    ) rethrows {
        let buffer = PacketBufferPool.allocate()
        defer { buffer.release() }
        let transport = buffer.bytes + IPv6Header.length
        let payload = UnsafeMutableRawBufferPointer(start: transport + UDPHeader.length, count: Self.datagramCapacity)
        guard let filled = try fill(payload) else { return nil }
        let udpLength = UDPHeader.length + min(max(filled, 0), Self.datagramCapacity)
        let udp = UnsafeMutableRawBufferPointer(start: transport, count: udpLength)
        UDPHeader(sourcePort: source.port, destinationPort: destination.port, totalLength: udpLength).write(to: udp)
        let ipLength: Int
        switch (source.address, destination.address) {
        case (.v4(let sourceAddress), .v4(let destinationAddress)):
            ipLength = IPv4Header.length
            IPv4Header(
                totalLength: ipLength + udpLength,
                timeToLive: Constants.hopLimit,
                protocol: 17,
                source: sourceAddress,
                destination: destinationAddress,
                identification: PacketIdentification.next()
            ).write(to: UnsafeMutableRawBufferPointer(start: transport - ipLength, count: ipLength))
        case (.v6(let sourceAddress), .v6(let destinationAddress)):
            ipLength = IPv6Header.length
            IPv6Header(
                payloadLength: udpLength,
                nextHeader: 17,
                hopLimit: Constants.hopLimit,
                source: sourceAddress,
                destination: destinationAddress
            ).write(to: UnsafeMutableRawBufferPointer(start: transport - ipLength, count: ipLength))
            var checksum = InternetChecksum()
            checksum.update(pseudoHeaderFor: source.address, destination: destination.address, protocol: 17, length: udpLength)
            checksum.update(bufferPointer: UnsafeRawBufferPointer(udp))
            let value = checksum.finalize()
            udp.storeBytes(of: value == 0 ? .max : value, toByteOffset: 6, as: UInt16.self)
        default:
            return nil
        }
        self.init(buffer: buffer, length: ipLength + udpLength, isIPv6: ipLength == IPv6Header.length)
    }

    public enum UnreachableReason: Sendable {
        case network
        case host
        case port

        var ipv4Code: UInt8 {
            switch self {
            case .network: 0
            case .host: 1
            case .port: 3
            }
        }

        var ipv6Code: UInt8 {
            switch self {
            case .network: 0
            case .host: 3
            case .port: 4
            }
        }
    }

    public init?(unreachable reason: UnreachableReason, rejecting datagram: InboundDatagram) {
        let packet: OutboundPacket? = datagram.packet.withUnsafeBytes { quoted in
            switch (datagram.source.address, datagram.destination.address) {
            case (.v4(let source), .v4(let destination)):
                ICMPMessage.error(type: 3, code: reason.ipv4Code, quoting: quoted, from: destination, to: source)
            case (.v6(let source), .v6(let destination)):
                ICMPMessage.error(type: 1, code: reason.ipv6Code, quoting: quoted, from: destination, to: source)
            default:
                nil
            }
        }
        guard let packet else { return nil }
        self = packet
    }
}
