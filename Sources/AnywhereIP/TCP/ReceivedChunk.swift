//
//  ReceivedChunk.swift
//  AnywhereIP
//
//  Created by NodePassProject on 12/3/26.
//

import Foundation

final class ByteStore {
    let base: UnsafeMutableRawPointer
    let capacity: Int
    private(set) var count = 0

    init(capacity: Int) {
        self.capacity = max(capacity, 1)
        base = UnsafeMutableRawPointer.allocate(byteCount: self.capacity, alignment: 16)
    }

    deinit {
        base.deallocate()
    }

    var remaining: Int {
        capacity - count
    }

    func append(_ bytes: UnsafeRawBufferPointer) -> UnsafeRawPointer {
        let start = base + count
        if let source = bytes.baseAddress { start.copyMemory(from: source, byteCount: bytes.count) }
        count += bytes.count
        return UnsafeRawPointer(start)
    }
}

public struct ReceivedChunk: @unchecked Sendable {
    private struct Piece {
        let owner: AnyObject
        let base: UnsafeRawPointer
        var count: Int
    }

    private static let wrapThreshold = 1024

    private var pieces: [Piece] = []
    public private(set) var byteCount = 0

    init() {}

    public init(_ data: Data) {
        guard !data.isEmpty else { return }
        let store = ByteStore(capacity: data.count)
        let base = data.withUnsafeBytes { store.append($0) }
        pieces.append(Piece(owner: store, base: base, count: data.count))
        byteCount = data.count
    }

    mutating func hold(_ bytes: UnsafeRawBufferPointer, owner: Unmanaged<NSData>) {
        guard let base = bytes.baseAddress else { return }
        pieces.append(Piece(owner: owner.takeUnretainedValue(), base: base, count: bytes.count))
        byteCount += bytes.count
    }

    mutating func copy(_ bytes: UnsafeRawBufferPointer, into store: ByteStore) {
        let base = store.append(bytes)
        if let last = pieces.indices.last, pieces[last].owner === store, pieces[last].base + pieces[last].count == base {
            pieces[last].count += bytes.count
        } else {
            pieces.append(Piece(owner: store, base: base, count: bytes.count))
        }
        byteCount += bytes.count
    }

    public func data() -> Data {
        if pieces.count == 1, byteCount >= Self.wrapThreshold {
            let piece = pieces[0]
            let owner = piece.owner
            return Data(bytesNoCopy: UnsafeMutableRawPointer(mutating: piece.base), count: piece.count, deallocator: .custom { _, _ in
                withExtendedLifetime(owner) {}
            })
        }
        var data = Data(capacity: byteCount)
        append(to: &data)
        return data
    }

    public func append(to data: inout Data) {
        for piece in pieces {
            data.append(piece.base.assumingMemoryBound(to: UInt8.self), count: piece.count)
        }
    }

    public func appendVectors(to vectors: inout [iovec]) {
        for piece in pieces {
            vectors.append(iovec(iov_base: UnsafeMutableRawPointer(mutating: piece.base), iov_len: piece.count))
        }
    }

    public static func join(_ chunks: some Collection<ReceivedChunk>) -> Data {
        if chunks.count == 1, let chunk = chunks.first { return chunk.data() }
        var data = Data(capacity: chunks.reduce(0) { $0 + $1.byteCount })
        for chunk in chunks { chunk.append(to: &data) }
        return data
    }
}
