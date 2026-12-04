//
//  Segment.swift
//  AnywhereIP
//
//  Created by NodePassProject on 9/20/26.
//

struct Segment: Equatable {
    struct Storage {
        var next: UnsafeMutablePointer<Storage>?
        var buffer: UnsafeMutableRawPointer?
        var sequenceNumber: UInt32
        var length: Int
        var flags: TCPHeader.Flags
        var options: TCPHeader.Options
        var payloadSum: UInt16
        var isQueued: Bool
    }

    static let payloadOffset = IPv6Header.length + TCPHeader.length
    static let capacity = Int(Constants.maximumSegmentSize)

    let storage: UnsafeMutablePointer<Storage>

    var sequenceNumber: UInt32 {
        storage.pointee.sequenceNumber
    }

    var length: Int {
        storage.pointee.length
    }

    var payloadSum: UInt16 {
        storage.pointee.payloadSum
    }

    var buffer: PacketBuffer? {
        storage.pointee.buffer.map(PacketBuffer.init(base:))
    }

    private var writableBuffer: PacketBuffer {
        if let buffer {
            guard buffer.isShared else { return buffer }
            let copy = PacketBufferPool.allocate()
            (copy.bytes + Self.payloadOffset).copyMemory(from: buffer.bytes + Self.payloadOffset, byteCount: length)
            storage.pointee.buffer = copy.base
            buffer.release()
            return copy
        }
        let buffer = PacketBufferPool.allocate()
        storage.pointee.buffer = buffer.base
        return buffer
    }

    func prepareForTransmission() -> PacketBuffer? {
        storage.pointee.buffer == nil ? nil : writableBuffer
    }

    func adopt(_ buffer: PacketBuffer, length: Int, payloadSum: UInt16) {
        releaseBuffer()
        storage.pointee.buffer = buffer.base
        storage.pointee.length = length
        storage.pointee.payloadSum = payloadSum
    }

    func releaseBuffer() {
        buffer?.release()
        storage.pointee.buffer = nil
    }

    func setPayload(_ bytes: UnsafeRawBufferPointer) {
        let target = writableBuffer.bytes + Self.payloadOffset
        UnsafeMutableRawBufferPointer(start: target, count: bytes.count).copyMemory(from: bytes)
        storage.pointee.length = bytes.count
        storage.pointee.payloadSum = InternetChecksum.partialSum(of: payload)
    }

    func truncatePayload(to count: Int) {
        storage.pointee.length = count
        storage.pointee.payloadSum = InternetChecksum.partialSum(of: payload)
    }

    func appendPayload(_ bytes: UnsafeRawBufferPointer) {
        let end = writableBuffer.bytes + Self.payloadOffset + length
        UnsafeMutableRawBufferPointer(start: end, count: bytes.count).copyMemory(from: bytes)
        truncatePayload(to: length + bytes.count)
    }

    func dropPayloadPrefix(_ count: Int) {
        let remaining = length - count
        storage.pointee.sequenceNumber &+= UInt32(count)
        guard remaining > 0, count > 0 else {
            truncatePayload(to: max(remaining, 0))
            return
        }
        if let buffer, buffer.isShared {
            let copy = PacketBufferPool.allocate()
            (copy.bytes + Self.payloadOffset).copyMemory(from: buffer.bytes + Self.payloadOffset + count, byteCount: remaining)
            storage.pointee.buffer = copy.base
            buffer.release()
        } else if let buffer {
            let start = buffer.bytes + Self.payloadOffset
            start.copyMemory(from: start + count, byteCount: remaining)
        }
        truncatePayload(to: remaining)
    }

    var flags: TCPHeader.Flags {
        get { storage.pointee.flags }
        nonmutating set { storage.pointee.flags = newValue }
    }

    var options: TCPHeader.Options {
        storage.pointee.options
    }

    var isQueued: Bool {
        get { storage.pointee.isQueued }
        nonmutating set { storage.pointee.isQueued = newValue }
    }

    var next: Segment? {
        get { storage.pointee.next.map(Segment.init) }
        nonmutating set { storage.pointee.next = newValue?.storage }
    }

    var payload: UnsafeRawBufferPointer {
        guard let buffer, length > 0 else { return UnsafeRawBufferPointer(start: nil, count: 0) }
        return UnsafeRawBufferPointer(start: buffer.bytes + Self.payloadOffset, count: length)
    }

    var tcpLength: UInt32 {
        UInt32(length) + (flags.contains(.syn) || flags.contains(.fin) ? 1 : 0)
    }
}
