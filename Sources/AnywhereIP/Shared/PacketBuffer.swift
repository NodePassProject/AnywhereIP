//
//  PacketBuffer.swift
//  AnywhereIP
//
//  Created by NodePassProject on 12/3/26.
//

import Foundation
import Synchronization

struct PacketBuffer: Equatable, @unchecked Sendable {
    static let size = 4096
    static let headerSize = 8
    static let capacity = size - headerSize

    let base: UnsafeMutableRawPointer

    init(base: UnsafeMutableRawPointer) {
        self.base = base
    }

    init(containing bytes: UnsafeMutableRawPointer, at offset: Int) {
        base = bytes - offset - Self.headerSize
    }

    var bytes: UnsafeMutableRawPointer {
        base + Self.headerSize
    }

    private var references: UnsafeMutablePointer<Atomic<UInt32>> {
        base.assumingMemoryBound(to: Atomic<UInt32>.self)
    }

    var isShared: Bool {
        references.pointee.load(ordering: .acquiring) > 1
    }

    func retain() {
        references.pointee.add(1, ordering: .relaxed)
    }

    func release() {
        if references.pointee.subtract(1, ordering: .acquiringAndReleasing).newValue == 0 {
            PacketBufferPool.recycle(base)
        }
    }

    fileprivate func reset() {
        references.pointee.store(1, ordering: .relaxed)
    }
}

enum PacketBufferPool {
    private struct State: @unchecked Sendable {
        var head: UnsafeMutableRawPointer?
        var count = 0
        var floor = 0
        var trimming = false
    }

    #if os(macOS)
    private static let retainLimit = 8192
    #else
    private static let retainLimit = 1024
    #endif
    private static let trimBatch = 1024
    private static let trimInterval: DispatchTimeInterval = .seconds(1)

    private static let state = Mutex(State())

    private static func next(of base: UnsafeMutableRawPointer) -> UnsafeMutableRawPointer? {
        base.load(fromByteOffset: PacketBuffer.headerSize, as: UnsafeMutableRawPointer?.self)
    }

    private static func link(_ base: UnsafeMutableRawPointer, to next: UnsafeMutableRawPointer?) {
        base.storeBytes(of: next, toByteOffset: PacketBuffer.headerSize, as: UnsafeMutableRawPointer?.self)
    }

    private static func make() -> PacketBuffer {
        let base = UnsafeMutableRawPointer.allocate(byteCount: PacketBuffer.size, alignment: 16)
        base.initializeMemory(as: Atomic<UInt32>.self, to: Atomic(1))
        return PacketBuffer(base: base)
    }

    static func allocate() -> PacketBuffer {
        let reused: UnsafeMutableRawPointer? = state.withLock { state in
            guard let head = state.head else { return nil }
            state.head = next(of: head)
            state.count -= 1
            if state.count < state.floor { state.floor = state.count }
            return head
        }
        guard let reused else { return make() }
        let buffer = PacketBuffer(base: reused)
        buffer.reset()
        return buffer
    }

    static func allocate(_ count: Int, into buffers: inout [PacketBuffer]) {
        guard count > 0 else { return }
        buffers.reserveCapacity(buffers.count + count)
        let start = buffers.count
        state.withLock { state in
            while buffers.count - start < count, let head = state.head {
                state.head = next(of: head)
                state.count -= 1
                buffers.append(PacketBuffer(base: head))
            }
            if state.count < state.floor { state.floor = state.count }
        }
        for buffer in buffers[start...] { buffer.reset() }
        while buffers.count - start < count { buffers.append(make()) }
    }

    fileprivate static func recycle(_ base: UnsafeMutableRawPointer) {
        let (retained, arm): (Bool, Bool) = state.withLock { state in
            guard state.count < retainLimit else { return (false, false) }
            link(base, to: state.head)
            state.head = base
            state.count += 1
            let arm = !state.trimming
            state.trimming = true
            return (true, arm)
        }
        if !retained { base.deallocate() }
        if arm { scheduleTrim() }
    }

    private static func scheduleTrim() {
        DispatchQueue.global(qos: .utility).asyncAfter(deadline: .now() + trimInterval) { trim() }
    }

    private static func trim() {
        let (surplus, again): (UnsafeMutableRawPointer?, Bool) = state.withLock { state in
            var surplus: UnsafeMutableRawPointer?
            var remaining = min(state.floor, trimBatch)
            while remaining > 0, let head = state.head {
                state.head = next(of: head)
                state.count -= 1
                link(head, to: surplus)
                surplus = head
                remaining -= 1
            }
            state.floor = state.count
            if state.count == 0 { state.trimming = false }
            return (surplus, state.count > 0)
        }
        var cursor = surplus
        while let base = cursor {
            cursor = next(of: base)
            base.deallocate()
        }
        if again { scheduleTrim() }
    }
}
