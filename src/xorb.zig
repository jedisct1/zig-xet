//! Xorb chunk data: each chunk is an 8-byte header followed by its payload.
//! Header: version(1) + compressed_size(3) + compression_type(1) + uncompressed_size(3)
//!
//! Clients upload xorbs in this form, without the footer the server adds, and ranged downloads return it too.

const std = @import("std");
const constants = @import("constants.zig");
const hashing = @import("hashing.zig");
const compression = @import("compression.zig");

pub const ChunkHeader = extern struct {
    version: u8,
    compressed_size_low: u8,
    compressed_size_mid: u8,
    compressed_size_high: u8,
    compression_type: u8,
    uncompressed_size_low: u8,
    uncompressed_size_mid: u8,
    uncompressed_size_high: u8,

    pub fn init(
        version: u8,
        compression_type: u8,
        compressed_size: usize,
        uncompressed_size: usize,
    ) ChunkHeader {
        return .{
            .version = version,
            .compressed_size_low = @truncate(compressed_size),
            .compressed_size_mid = @truncate(compressed_size >> 8),
            .compressed_size_high = @truncate(compressed_size >> 16),
            .compression_type = compression_type,
            .uncompressed_size_low = @truncate(uncompressed_size),
            .uncompressed_size_mid = @truncate(uncompressed_size >> 8),
            .uncompressed_size_high = @truncate(uncompressed_size >> 16),
        };
    }

    pub fn getCompressedSize(self: ChunkHeader) usize {
        return @as(usize, self.compressed_size_low) |
            (@as(usize, self.compressed_size_mid) << 8) |
            (@as(usize, self.compressed_size_high) << 16);
    }

    pub fn getUncompressedSize(self: ChunkHeader) usize {
        return @as(usize, self.uncompressed_size_low) |
            (@as(usize, self.uncompressed_size_mid) << 8) |
            (@as(usize, self.uncompressed_size_high) << 16);
    }

    pub fn getCompressionType(self: ChunkHeader) !constants.CompressionType {
        return std.enums.fromInt(constants.CompressionType, self.compression_type) orelse
            error.InvalidCompressionType;
    }
};

pub const Chunk = struct {
    hash: hashing.Hash,
    data: []const u8,
    index: u32,
};

pub const XorbBuilder = struct {
    allocator: std.mem.Allocator,
    chunks: std.ArrayList(Chunk),
    total_size: usize,

    pub fn init(allocator: std.mem.Allocator) XorbBuilder {
        return .{
            .allocator = allocator,
            .chunks = .empty,
            .total_size = 0,
        };
    }

    pub fn deinit(self: *XorbBuilder) void {
        self.chunks.deinit(self.allocator);
    }

    /// Add a chunk, or return false if the xorb is full and the chunk should go to a new one.
    pub fn addChunk(self: *XorbBuilder, data: []const u8) !bool {
        return self.addHashedChunk(hashing.computeDataHash(data), data);
    }

    /// Same as addChunk, for callers that already have the chunk hash.
    pub fn addHashedChunk(self: *XorbBuilder, hash: hashing.Hash, data: []const u8) !bool {
        if (data.len > constants.max_chunk_size) return error.ChunkTooLarge;
        if (self.chunks.items.len >= constants.max_xorb_chunks or
            self.total_size + data.len > constants.max_xorb_size)
        {
            return false;
        }

        try self.chunks.append(self.allocator, .{
            .hash = hash,
            .data = data,
            .index = @intCast(self.chunks.items.len),
        });
        self.total_size += data.len;
        return true;
    }

    pub fn serialize(self: *XorbBuilder, compression_type: constants.CompressionType) ![]u8 {
        var buffer: std.ArrayList(u8) = .empty;
        errdefer buffer.deinit(self.allocator);

        for (self.chunks.items) |chunk| {
            const compressed = try compression.compress(self.allocator, chunk.data, compression_type);
            defer self.allocator.free(compressed.data);

            const header = ChunkHeader.init(
                constants.xorb_version,
                @intFromEnum(compressed.type),
                compressed.data.len,
                chunk.data.len,
            );

            try buffer.appendSlice(self.allocator, std.mem.asBytes(&header));
            try buffer.appendSlice(self.allocator, compressed.data);
        }

        return buffer.toOwnedSlice(self.allocator);
    }

    pub fn computeHash(self: *XorbBuilder) !hashing.Hash {
        if (self.chunks.items.len == 0) return error.EmptyXorb;

        const nodes = try self.allocator.alloc(hashing.MerkleNode, self.chunks.items.len);
        defer self.allocator.free(nodes);

        for (self.chunks.items, nodes) |chunk, *node| {
            node.* = .{
                .hash = chunk.hash,
                .size = chunk.data.len,
            };
        }

        return hashing.buildMerkleTree(self.allocator, nodes);
    }
};

pub const XorbReader = struct {
    allocator: std.mem.Allocator,
    data: []const u8,
    position: usize,

    pub fn init(allocator: std.mem.Allocator, data: []const u8) XorbReader {
        return .{
            .allocator = allocator,
            .data = data,
            .position = 0,
        };
    }

    pub fn nextChunk(self: *XorbReader) !?[]u8 {
        if (self.position >= self.data.len) return null;

        if (self.position + constants.xorb_chunk_header_size > self.data.len) return error.TruncatedXorb;

        const header_bytes = self.data[self.position .. self.position + constants.xorb_chunk_header_size];
        const header = std.mem.bytesToValue(ChunkHeader, header_bytes[0..@sizeOf(ChunkHeader)]);

        if (header.version != constants.xorb_version) return error.UnsupportedVersion;

        self.position += constants.xorb_chunk_header_size;

        const compressed_size = header.getCompressedSize();
        const uncompressed_size = header.getUncompressedSize();
        const compression_type = try header.getCompressionType();

        if (uncompressed_size > constants.max_chunk_size) return error.ChunkTooLarge;
        if (compressed_size > constants.max_compressed_chunk_size) return error.ChunkTooLarge;
        if (compressed_size > self.data.len - self.position) return error.TruncatedXorb;

        const compressed_data = self.data[self.position .. self.position + compressed_size];
        self.position += compressed_size;

        return try compression.decompress(
            self.allocator,
            compressed_data,
            compression_type,
            uncompressed_size,
        );
    }

    pub fn getChunk(self: *XorbReader, index: u32) ![]u8 {
        var reader = XorbReader.init(self.allocator, self.data);
        var current_index: u32 = 0;

        while (try reader.nextChunk()) |chunk| {
            if (current_index == index) {
                return chunk;
            }
            self.allocator.free(chunk);
            current_index += 1;
        }

        return error.ChunkNotFound;
    }

    /// Decode chunks [start, end), which must add up to exactly `expected_len` bytes.
    ///
    /// Decoding stops as soon as the output goes over, so a bad response can't make us inflate more than that.
    pub fn extractChunkRange(self: *XorbReader, start: u32, end: u32, expected_len: usize) ![]u8 {
        if (start >= end) return error.InvalidRange;
        if (end > constants.max_xorb_chunks or expected_len > constants.max_xorb_size) return error.RangeOutOfBounds;

        var reader = XorbReader.init(self.allocator, self.data);
        var current_index: u32 = 0;
        var result: std.ArrayList(u8) = .empty;
        errdefer result.deinit(self.allocator);

        while (try reader.nextChunk()) |chunk| {
            defer self.allocator.free(chunk);
            if (current_index >= start) {
                if (chunk.len > expected_len - result.items.len) return error.SizeMismatch;
                try result.appendSlice(self.allocator, chunk);
            }
            current_index += 1;
            if (current_index >= end) break;
        }

        if (current_index < end) return error.RangeOutOfBounds;
        if (result.items.len != expected_len) return error.SizeMismatch;

        return result.toOwnedSlice(self.allocator);
    }
};

test "chunk header size encoding/decoding" {
    const test_sizes = [_]usize{ 0, 1, 255, 256, 65535, 65536, 0xFFFFFF };
    for (test_sizes) |size| {
        const header = ChunkHeader.init(0, 0, size, size);
        try std.testing.expectEqual(size, header.getCompressedSize());
        try std.testing.expectEqual(size, header.getUncompressedSize());
    }
}

test "chunk header is 8 bytes" {
    try std.testing.expectEqual(8, @sizeOf(ChunkHeader));
}

test "xorb builder initialization" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    try std.testing.expectEqual(@as(usize, 0), builder.chunks.items.len);
    try std.testing.expectEqual(@as(usize, 0), builder.total_size);
}

test "xorb builder add chunk" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    const data = "Hello, World!";
    const added = try builder.addChunk(data);

    try std.testing.expect(added);
    try std.testing.expectEqual(@as(usize, 1), builder.chunks.items.len);
    try std.testing.expectEqual(data, builder.chunks.items[0].data);
}

test "xorb serialization and deserialization" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    _ = try builder.addChunk("First chunk");
    _ = try builder.addChunk("Second chunk");
    _ = try builder.addChunk("Third chunk");

    const serialized = try builder.serialize(.none);
    defer allocator.free(serialized);

    var reader = XorbReader.init(allocator, serialized);

    const chunk1 = (try reader.nextChunk()).?;
    defer allocator.free(chunk1);
    try std.testing.expectEqualSlices(u8, "First chunk", chunk1);

    const chunk2 = (try reader.nextChunk()).?;
    defer allocator.free(chunk2);
    try std.testing.expectEqualSlices(u8, "Second chunk", chunk2);

    const chunk3 = (try reader.nextChunk()).?;
    defer allocator.free(chunk3);
    try std.testing.expectEqualSlices(u8, "Third chunk", chunk3);

    const no_more = try reader.nextChunk();
    try std.testing.expect(no_more == null);
}

test "xorb hash computation" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    _ = try builder.addChunk("test data");

    const hash1 = try builder.computeHash();
    const hash2 = try builder.computeHash();

    try std.testing.expectEqualSlices(u8, &hash1, &hash2);
}

test "xorb get chunk by index" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    _ = try builder.addChunk("Chunk 0");
    _ = try builder.addChunk("Chunk 1");
    _ = try builder.addChunk("Chunk 2");

    const serialized = try builder.serialize(.none);
    defer allocator.free(serialized);

    var reader = XorbReader.init(allocator, serialized);

    const chunk1 = try reader.getChunk(1);
    defer allocator.free(chunk1);
    try std.testing.expectEqualSlices(u8, "Chunk 1", chunk1);
}

fn rawChunk(
    allocator: std.mem.Allocator,
    compression_type: constants.CompressionType,
    compressed_size: usize,
    uncompressed_size: usize,
    payload: []const u8,
) ![]u8 {
    const header = ChunkHeader.init(constants.xorb_version, @intFromEnum(compression_type), compressed_size, uncompressed_size);
    return std.mem.concat(allocator, u8, &.{ std.mem.asBytes(&header), payload });
}

test "xorb reader rejects bad chunk headers before decompressing" {
    const allocator = std.testing.allocator;
    const Case = struct { compressed: usize, uncompressed: usize, payload: []const u8, expected: anyerror };
    const cases = [_]Case{
        .{ .compressed = 4, .uncompressed = constants.max_chunk_size + 1, .payload = "abcd", .expected = error.ChunkTooLarge },
        .{ .compressed = constants.max_compressed_chunk_size + 1, .uncompressed = 4, .payload = "", .expected = error.ChunkTooLarge },
        .{ .compressed = 8, .uncompressed = 8, .payload = "abcd", .expected = error.TruncatedXorb },
        .{ .compressed = 4, .uncompressed = 5, .payload = "abcd", .expected = error.InvalidUncompressedSize },
    };
    for (cases) |case| {
        const data = try rawChunk(allocator, .none, case.compressed, case.uncompressed, case.payload);
        defer allocator.free(data);
        var reader = XorbReader.init(allocator, data);
        try std.testing.expectError(case.expected, reader.nextChunk());
    }
}

test "xorb reader rejects a chunk that decompresses to a different size" {
    const allocator = std.testing.allocator;
    const original: [405]u8 = @splat(0);
    const compressed = try compression.compress(allocator, &original, .byte_grouping_4_lz4);
    defer allocator.free(compressed.data);
    try std.testing.expectEqual(constants.CompressionType.byte_grouping_4_lz4, compressed.type);

    const data = try rawChunk(allocator, .byte_grouping_4_lz4, compressed.data.len, 400, compressed.data);
    defer allocator.free(data);
    var reader = XorbReader.init(allocator, data);
    try std.testing.expect(std.meta.isError(reader.nextChunk()));
}

test "xorb reader accepts an empty chunk" {
    const allocator = std.testing.allocator;
    const data = try rawChunk(allocator, .none, 0, 0, "");
    defer allocator.free(data);

    var reader = XorbReader.init(allocator, data);
    const chunk = (try reader.nextChunk()).?;
    defer allocator.free(chunk);
    try std.testing.expectEqual(0, chunk.len);
    try std.testing.expectEqual(null, try reader.nextChunk());
}

test "xorb builder enforces the chunk limits" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    const too_big: [constants.max_chunk_size + 1]u8 = @splat(0);
    try std.testing.expectError(error.ChunkTooLarge, builder.addChunk(&too_big));
    for (0..constants.max_xorb_chunks) |_| try std.testing.expect(try builder.addChunk("x"));
    try std.testing.expect(!try builder.addChunk("x"));
}

test "xorb reader extracts a chunk range of the expected size" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();
    for ([_][]const u8{ "Chunk 0", "Chunk 1", "Chunk 2", "Chunk 3" }) |chunk| _ = try builder.addChunk(chunk);

    const serialized = try builder.serialize(.none);
    defer allocator.free(serialized);
    var reader = XorbReader.init(allocator, serialized);

    const middle = try reader.extractChunkRange(1, 3, 14);
    defer allocator.free(middle);
    try std.testing.expectEqualStrings("Chunk 1Chunk 2", middle);
    const last = try reader.extractChunkRange(3, 4, 7);
    defer allocator.free(last);
    try std.testing.expectEqualStrings("Chunk 3", last);

    try std.testing.expectError(error.InvalidRange, reader.extractChunkRange(2, 2, 0));
    try std.testing.expectError(error.RangeOutOfBounds, reader.extractChunkRange(0, 10, 70));
    try std.testing.expectError(error.SizeMismatch, reader.extractChunkRange(1, 3, 13));
    try std.testing.expectError(error.SizeMismatch, reader.extractChunkRange(1, 3, 15));
}
