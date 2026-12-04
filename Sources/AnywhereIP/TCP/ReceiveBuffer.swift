//
//  ReceiveBuffer.swift
//  AnywhereIP
//
//  Created by NodePassProject on 9/27/26.
//

import Foundation

struct ReceiveBuffer {
    private var chunks: [ReceivedChunk] = []
    private var offset = 0
    private var isTailSealed = false
    private var store: ByteStore?
    private(set) var unsealedSince: UInt32?

    var unreadByteCount: Int {
        chunks[offset...].reduce(0) { $0 + $1.byteCount }
    }

    func hasReadableChunk(flushing: Bool) -> Bool {
        offset < chunks.count && (flushing || isTailSealed || offset < chunks.count - 1)
    }

    mutating func append(_ bytes: UnsafeRawBufferPointer, owner: Unmanaged<NSData>?, push: Bool, ticks: UInt32, limit: Int) {
        guard !bytes.isEmpty else { return }
        let limit = max(limit, Int(Constants.maximumSegmentSize) * 2)
        if offset == chunks.count || isTailSealed || chunks[chunks.count - 1].byteCount + bytes.count > limit {
            chunks.append(ReceivedChunk())
            store = nil
            unsealedSince = nil
        }
        let tail = chunks.count - 1
        if let owner, bytes.count >= Constants.receiveHoldThreshold {
            chunks[tail].hold(bytes, owner: owner)
        } else {
            if (store?.remaining ?? 0) < bytes.count {
                let capacity = push ? bytes.count : (chunks[tail].byteCount == 0 ? limit : max(bytes.count, Constants.receiveStoreSize))
                store = ByteStore(capacity: capacity)
            }
            chunks[tail].copy(bytes, into: store.unsafelyUnwrapped)
        }
        if push || chunks[tail].byteCount > limit - Int(Constants.maximumSegmentSize) {
            isTailSealed = true
            store = nil
            unsealedSince = nil
        } else {
            isTailSealed = false
            if unsealedSince == nil { unsealedSince = ticks }
        }
    }

    mutating func seal() {
        isTailSealed = offset < chunks.count
        if isTailSealed { store = nil }
        unsealedSince = nil
    }

    mutating func next(flushing: Bool) -> ReceivedChunk? {
        guard hasReadableChunk(flushing: flushing) else { return nil }
        let chunk = chunks[offset]
        chunks[offset] = ReceivedChunk()
        offset += 1
        if offset == chunks.count {
            removeAll(keepingCapacity: true)
        } else if offset >= 64 && offset >= chunks.count / 2 {
            chunks.removeFirst(offset)
            offset = 0
        }
        return chunk
    }

    mutating func removeAll(keepingCapacity: Bool = false) {
        chunks.removeAll(keepingCapacity: keepingCapacity)
        offset = 0
        isTailSealed = false
        store = nil
        unsealedSince = nil
    }
}
