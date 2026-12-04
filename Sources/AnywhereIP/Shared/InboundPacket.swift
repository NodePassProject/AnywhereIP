//
//  InboundPacket.swift
//  AnywhereIP
//
//  Created by NodePassProject on 12/3/26.
//

import Foundation

public struct InboundPacket: @unchecked Sendable {
    public let bytes: UnsafeRawBufferPointer
    let owner: Unmanaged<NSData>?

    public init(_ bytes: UnsafeRawBufferPointer) {
        self.bytes = bytes
        owner = nil
    }

    public init(_ data: Unmanaged<CFData>) {
        let packet = data.takeUnretainedValue()
        bytes = UnsafeRawBufferPointer(start: CFDataGetBytePtr(packet), count: CFDataGetLength(packet))
        owner = Unmanaged.fromOpaque(data.toOpaque())
    }
}
