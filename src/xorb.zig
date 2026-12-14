//! Xorb chunk data: each chunk is an 8-byte header followed by its payload.
//! Header: version(1) + compressed_size(3) + compression_type(1) + uncompressed_size(3)
//!
//! Clients upload xorbs in this form, and ranged downloads return it too.
//!
//! Stored xorbs also end with a footer listing the chunk hashes and boundaries, then the footer length as a u32.

const std = @import("std");
const assert = std.debug.assert;
const constants = @import("constants.zig");
const hashing = @import("hashing.zig");
const compression = @import("compression.zig");

pub const ChunkHeader = extern struct {
    version: u8,
    compressed_size: [3]u8,
    compression_type: u8,
    uncompressed_size: [3]u8,

    comptime {
        assert(@sizeOf(ChunkHeader) == 8);
    }

    pub fn init(version: u8, compression_type: u8, compressed_size: u24, uncompressed_size: u24) ChunkHeader {
        var header: ChunkHeader = .{
            .version = version,
            .compressed_size = undefined,
            .compression_type = compression_type,
            .uncompressed_size = undefined,
        };
        std.mem.writeInt(u24, &header.compressed_size, compressed_size, .little);
        std.mem.writeInt(u24, &header.uncompressed_size, uncompressed_size, .little);
        return header;
    }

    pub fn getCompressedSize(self: ChunkHeader) u24 {
        return std.mem.readInt(u24, &self.compressed_size, .little);
    }

    pub fn getUncompressedSize(self: ChunkHeader) u24 {
        return std.mem.readInt(u24, &self.uncompressed_size, .little);
    }

    pub fn getCompressionType(self: ChunkHeader) !constants.CompressionType {
        return std.enums.fromInt(constants.CompressionType, self.compression_type) orelse
            error.InvalidCompressionType;
    }
};

pub const Chunk = struct {
    hash: hashing.Hash,
    data: []const u8,
};

pub const Form = enum {
    /// Followed by the footer, the way the server stores xorbs.
    stored,
    /// Just the chunks, the way xorbs are uploaded.
    upload,
};

const footer_ident = "XETBLOB";
const footer_version = 1;
const hashes_ident = "XBLBHSH";
const hashes_version = 0;
const boundaries_ident = "XBLBBND";
const boundaries_version = 1;

const section_header_size = hashes_ident.len + 1 + 4;
const footer_trailer_size = 3 * 4 + 16;

fn boundariesOffsetFromEnd(chunk_count: usize) usize {
    return section_header_size + 2 * 4 * chunk_count + footer_trailer_size;
}

fn hashesOffsetFromEnd(chunk_count: usize) usize {
    return section_header_size + @sizeOf(hashing.Hash) * chunk_count + boundariesOffsetFromEnd(chunk_count);
}

fn footerSize(chunk_count: usize) usize {
    return footer_ident.len + 1 + @sizeOf(hashing.Hash) + hashesOffsetFromEnd(chunk_count);
}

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

        try self.chunks.append(self.allocator, .{ .hash = hash, .data = data });
        self.total_size += data.len;
        return true;
    }

    pub fn write(
        self: *XorbBuilder,
        writer: *std.Io.Writer,
        compression_type: constants.CompressionType,
        form: Form,
    ) !void {
        const chunk_ends = try self.allocator.alloc(u32, if (form == .stored) self.chunks.items.len else 0);
        defer self.allocator.free(chunk_ends);

        var chunk_end: usize = 0;
        for (self.chunks.items, 0..) |chunk, i| {
            const compressed = try compression.compress(self.allocator, chunk.data, compression_type);
            defer self.allocator.free(compressed.data);

            const header: ChunkHeader = .init(
                constants.xorb_version,
                @intFromEnum(compressed.type),
                @intCast(compressed.data.len),
                @intCast(chunk.data.len),
            );
            try writer.writeStruct(header, .little);
            try writer.writeAll(compressed.data);
            chunk_end += @sizeOf(ChunkHeader) + compressed.data.len;
            if (form == .stored) chunk_ends[i] = @intCast(chunk_end);
        }
        if (form == .upload) return;

        const chunk_count: u32 = @intCast(self.chunks.items.len);
        try writer.writeAll(footer_ident);
        try writer.writeByte(footer_version);
        try writer.writeAll(&try self.computeHash());

        try writer.writeAll(hashes_ident);
        try writer.writeByte(hashes_version);
        try writer.writeInt(u32, chunk_count, .little);
        for (self.chunks.items) |chunk| try writer.writeAll(&chunk.hash);

        try writer.writeAll(boundaries_ident);
        try writer.writeByte(boundaries_version);
        try writer.writeInt(u32, chunk_count, .little);
        try writer.writeSliceEndian(u32, chunk_ends, .little);
        var unpacked_end: u32 = 0;
        for (self.chunks.items) |chunk| {
            unpacked_end += @intCast(chunk.data.len);
            try writer.writeInt(u32, unpacked_end, .little);
        }

        try writer.writeInt(u32, chunk_count, .little);
        try writer.writeInt(u32, @intCast(hashesOffsetFromEnd(chunk_count)), .little);
        try writer.writeInt(u32, @intCast(boundariesOffsetFromEnd(chunk_count)), .little);
        try writer.splatByteAll(0, 16); // optional uniqueness nonce, then reserved bytes

        try writer.writeInt(u32, @intCast(footerSize(chunk_count)), .little);
    }

    pub fn serialize(self: *XorbBuilder, compression_type: constants.CompressionType, form: Form) ![]u8 {
        const chunk_count = self.chunks.items.len;
        const footer_size = if (form == .stored) footerSize(chunk_count) + 4 else 0;
        var out: std.Io.Writer.Allocating = try .initCapacity(self.allocator, self.total_size + chunk_count * @sizeOf(ChunkHeader) + footer_size);
        defer out.deinit();
        self.write(&out.writer, compression_type, form) catch |err| return switch (err) {
            error.WriteFailed => error.OutOfMemory,
            else => |e| e,
        };
        return out.toOwnedSlice();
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

/// The footer of a stored xorb.
/// Everything points into the xorb data.
pub const Footer = struct {
    xorb_hash: hashing.Hash,
    chunk_hashes: []const hashing.Hash,
    /// Where each chunk ends in the chunk data, headers included, as little-endian u32s.
    chunk_ends: []const u8,
    /// Where each chunk ends once decompressed, as little-endian u32s.
    unpacked_ends: []const u8,

    /// Parse a footer on its own, without the length that follows it.
    pub fn parse(bytes: []const u8) !Footer {
        var reader: std.Io.Reader = .fixed(bytes);

        if (!std.mem.eql(u8, try reader.takeArray(footer_ident.len), footer_ident)) return error.CorruptXorbFooter;
        if (try reader.takeByte() != footer_version) return error.UnsupportedVersion;
        const xorb_hash = (try reader.takeArray(@sizeOf(hashing.Hash))).*;

        if (!std.mem.eql(u8, try reader.takeArray(hashes_ident.len), hashes_ident)) return error.CorruptXorbFooter;
        if (try reader.takeByte() != hashes_version) return error.UnsupportedVersion;
        const chunk_count = try reader.takeInt(u32, .little);
        if (chunk_count > constants.max_xorb_chunks) return error.CorruptXorbFooter;
        const chunk_hashes = try reader.take(@sizeOf(hashing.Hash) * chunk_count);

        if (!std.mem.eql(u8, try reader.takeArray(boundaries_ident.len), boundaries_ident)) return error.CorruptXorbFooter;
        if (try reader.takeByte() != boundaries_version) return error.UnsupportedVersion;
        if (try reader.takeInt(u32, .little) != chunk_count) return error.CorruptXorbFooter;
        const chunk_ends = try reader.take(4 * chunk_count);
        const unpacked_ends = try reader.take(4 * chunk_count);

        if (try reader.takeInt(u32, .little) != chunk_count or
            try reader.takeInt(u32, .little) != hashesOffsetFromEnd(chunk_count) or
            try reader.takeInt(u32, .little) != boundariesOffsetFromEnd(chunk_count))
        {
            return error.CorruptXorbFooter;
        }
        _ = try reader.take(16); // optional uniqueness nonce, then reserved bytes
        if (reader.bufferedLen() != 0) return error.CorruptXorbFooter;

        return .{
            .xorb_hash = xorb_hash,
            .chunk_hashes = std.mem.bytesAsSlice(hashing.Hash, chunk_hashes),
            .chunk_ends = chunk_ends,
            .unpacked_ends = unpacked_ends,
        };
    }

    pub fn chunkEnd(self: Footer, index: usize) u32 {
        return std.mem.readInt(u32, self.chunk_ends[index * 4 ..][0..4], .little);
    }

    pub fn unpackedEnd(self: Footer, index: usize) u32 {
        return std.mem.readInt(u32, self.unpacked_ends[index * 4 ..][0..4], .little);
    }
};

pub const StoredXorb = struct {
    chunk_data: []const u8,
    footer: Footer,

    /// Split a stored xorb into its chunk data and footer, and check that the footer describes that data.
    pub fn parse(data: []const u8) !StoredXorb {
        if (data.len < 4) return error.TruncatedXorb;
        const footer_size = std.mem.readInt(u32, data[data.len - 4 ..][0..4], .little);
        if (footer_size > data.len - 4) return error.TruncatedXorb;
        const chunk_data = data[0 .. data.len - 4 - footer_size];
        const footer = Footer.parse(data[chunk_data.len..][0..footer_size]) catch |err| return switch (err) {
            error.EndOfStream, error.ReadFailed => error.CorruptXorbFooter,
            else => |e| e,
        };

        var reader = XorbReader.init(.failing, chunk_data); // only headers are read, so it never allocates
        var unpacked_end: usize = 0;
        for (0..footer.chunk_hashes.len) |i| {
            const chunk = try reader.nextRawChunk() orelse return error.CorruptXorbFooter;
            unpacked_end += chunk.uncompressed_size;
            if (reader.position != footer.chunkEnd(i) or unpacked_end != footer.unpackedEnd(i)) return error.CorruptXorbFooter;
        }
        if (reader.position != chunk_data.len) return error.CorruptXorbFooter;

        return .{ .chunk_data = chunk_data, .footer = footer };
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

    const RawChunk = struct {
        compression_type: constants.CompressionType,
        uncompressed_size: u24,
        payload: []const u8,
    };

    /// Read the next chunk's header and locate its payload, without decompressing anything.
    fn nextRawChunk(self: *XorbReader) !?RawChunk {
        if (self.position >= self.data.len) return null;
        if (self.data.len - self.position < @sizeOf(ChunkHeader)) return error.TruncatedXorb;

        const header = std.mem.bytesToValue(ChunkHeader, self.data[self.position..][0..@sizeOf(ChunkHeader)]);
        if (header.version != constants.xorb_version) return error.UnsupportedVersion;
        self.position += @sizeOf(ChunkHeader);

        const compressed_size = header.getCompressedSize();
        const uncompressed_size = header.getUncompressedSize();
        if (uncompressed_size > constants.max_chunk_size) return error.ChunkTooLarge;
        if (compressed_size > constants.max_compressed_chunk_size) return error.ChunkTooLarge;
        if (compressed_size > self.data.len - self.position) return error.TruncatedXorb;

        const payload = self.data[self.position..][0..compressed_size];
        self.position += compressed_size;

        return .{
            .compression_type = try header.getCompressionType(),
            .uncompressed_size = uncompressed_size,
            .payload = payload,
        };
    }

    pub fn nextChunk(self: *XorbReader) !?[]u8 {
        const chunk = try self.nextRawChunk() orelse return null;
        return try compression.decompress(self.allocator, chunk.payload, chunk.compression_type, chunk.uncompressed_size);
    }

    pub fn getChunk(self: *XorbReader, index: u32) ![]u8 {
        var reader = XorbReader.init(self.allocator, self.data);
        for (0..index) |_| _ = try reader.nextRawChunk() orelse return error.ChunkNotFound;
        return try reader.nextChunk() orelse error.ChunkNotFound;
    }

    /// Decode chunks [start, end), which must add up to exactly `expected_len` bytes.
    ///
    /// Chunk headers are checked before decoding, so a bad response can't make us inflate more than that.
    pub fn extractChunkRange(self: *XorbReader, start: u32, end: u32, expected_len: usize) ![]u8 {
        if (start >= end) return error.InvalidRange;
        if (end > constants.max_xorb_chunks or expected_len > constants.max_xorb_size) return error.RangeOutOfBounds;

        var reader = XorbReader.init(self.allocator, self.data);
        for (0..start) |_| _ = try reader.nextRawChunk() orelse return error.RangeOutOfBounds;

        var result: std.ArrayList(u8) = .empty;
        errdefer result.deinit(self.allocator);
        try result.ensureTotalCapacityPrecise(self.allocator, expected_len);

        for (start..end) |_| {
            const chunk = try reader.nextRawChunk() orelse return error.RangeOutOfBounds;
            if (chunk.uncompressed_size > expected_len - result.items.len) return error.SizeMismatch;
            const decompressed = try compression.decompress(self.allocator, chunk.payload, chunk.compression_type, chunk.uncompressed_size);
            defer self.allocator.free(decompressed);
            result.appendSliceAssumeCapacity(decompressed);
        }
        if (result.items.len != expected_len) return error.SizeMismatch;

        return result.toOwnedSlice(self.allocator);
    }
};

test "chunk header size encoding/decoding" {
    const test_sizes = [_]u24{ 0, 1, 255, 256, 65535, 65536, 0xFFFFFF };
    for (test_sizes) |size| {
        const header = ChunkHeader.init(0, 0, size, size);
        try std.testing.expectEqual(size, header.getCompressedSize());
        try std.testing.expectEqual(size, header.getUncompressedSize());
    }
}

test "xorb builder initialization" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    try std.testing.expectEqual(0, builder.chunks.items.len);
    try std.testing.expectEqual(0, builder.total_size);
}

test "xorb builder add chunk" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    const data = "Hello, World!";
    const added = try builder.addChunk(data);

    try std.testing.expect(added);
    try std.testing.expectEqual(1, builder.chunks.items.len);
    try std.testing.expectEqual(data, builder.chunks.items[0].data);
}

test "xorb serialization and deserialization" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();

    _ = try builder.addChunk("First chunk");
    _ = try builder.addChunk("Second chunk");
    _ = try builder.addChunk("Third chunk");

    const serialized = try builder.serialize(.none, .upload);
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

    const serialized = try builder.serialize(.none, .upload);
    defer allocator.free(serialized);

    var reader = XorbReader.init(allocator, serialized);

    const chunk1 = try reader.getChunk(1);
    defer allocator.free(chunk1);
    try std.testing.expectEqualSlices(u8, "Chunk 1", chunk1);
}

fn rawChunk(
    allocator: std.mem.Allocator,
    compression_type: constants.CompressionType,
    compressed_size: u24,
    uncompressed_size: u24,
    payload: []const u8,
) ![]u8 {
    const header = ChunkHeader.init(constants.xorb_version, @intFromEnum(compression_type), compressed_size, uncompressed_size);
    return std.mem.concat(allocator, u8, &.{ std.mem.asBytes(&header), payload });
}

test "xorb reader rejects bad chunk headers before decompressing" {
    const allocator = std.testing.allocator;
    const Case = struct { compressed: u24, uncompressed: u24, payload: []const u8, expected: anyerror };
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

    const data = try rawChunk(allocator, .byte_grouping_4_lz4, @intCast(compressed.data.len), 400, compressed.data);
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

    const serialized = try builder.serialize(.none, .upload);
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

test "stored xorb matches the reference implementation" {
    const allocator = std.testing.allocator;
    var pattern: [5120]u8 = undefined;
    for (&pattern, 0..) |*byte, i| byte.* = @truncate(i);
    const zeros: [9000]u8 = @splat(0);

    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();
    for ([_][]const u8{ "hello world", &pattern, &zeros }) |chunk| _ = try builder.addChunk(chunk);

    const stored = try builder.serialize(.none, .stored);
    defer allocator.free(stored);

    // serialize_xorb() from the Python reference implementation gives these bytes for the same chunks.
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(stored, &digest, .{});
    try std.testing.expectEqualStrings(
        "9fd740c164fbfa586ced24420b3e747513a9c70d7f70b6e6e40e3546a8a60939",
        &std.fmt.bytesToHex(digest, .lower),
    );

    const parsed = try StoredXorb.parse(stored);
    const chunk_data = try builder.serialize(.none, .upload);
    defer allocator.free(chunk_data);
    try std.testing.expectEqualSlices(u8, chunk_data, parsed.chunk_data);
    try std.testing.expectEqualSlices(u8, &try builder.computeHash(), &parsed.footer.xorb_hash);
    try std.testing.expectEqual(3, parsed.footer.chunk_hashes.len);
    try std.testing.expectEqualSlices(u8, &builder.chunks.items[1].hash, &parsed.footer.chunk_hashes[1]);
    try std.testing.expectEqual(8 + 11 + 8 + 5120, parsed.footer.chunkEnd(1));
    try std.testing.expectEqual(11 + 5120 + 9000, parsed.footer.unpackedEnd(2));

    var reader = XorbReader.init(allocator, parsed.chunk_data);
    const first = try reader.extractChunkRange(0, 1, 11);
    defer allocator.free(first);
    try std.testing.expectEqualStrings("hello world", first);
}

test "stored xorb parser rejects footers that don't add up" {
    const allocator = std.testing.allocator;
    var builder = XorbBuilder.init(allocator);
    defer builder.deinit();
    _ = try builder.addChunk("Chunk 0");
    _ = try builder.addChunk("Chunk 1");

    const stored = try builder.serialize(.lz4, .stored);
    defer allocator.free(stored);
    const copy = try allocator.dupe(u8, stored);
    defer allocator.free(copy);

    const footer_end = stored.len - 4;
    const footer_start = footer_end - std.mem.readInt(u32, stored[footer_end..][0..4], .little);

    // Readers ignore the nonce.
    copy[footer_end - 16] ^= 0xff;
    _ = try StoredXorb.parse(copy);
    @memcpy(copy, stored);

    copy[footer_start] ^= 1;
    try std.testing.expectError(error.CorruptXorbFooter, StoredXorb.parse(copy));
    @memcpy(copy, stored);

    copy[footer_start + 7] = 0;
    try std.testing.expectError(error.UnsupportedVersion, StoredXorb.parse(copy));
    @memcpy(copy, stored);

    // Boundaries that don't match the chunk headers, packed or unpacked.
    const chunk_ends = footer_start + footer_ident.len + 1 + 32 + section_header_size + 2 * 32 + section_header_size;
    for ([_]usize{ chunk_ends, chunk_ends + 2 * 4 }) |offset| {
        const first_end = copy[offset..][0..4];
        std.mem.writeInt(u32, first_end, std.mem.readInt(u32, first_end, .little) + 1, .little);
        try std.testing.expectError(error.CorruptXorbFooter, StoredXorb.parse(copy));
        @memcpy(copy, stored);
    }

    std.mem.writeInt(u32, copy[footer_end..][0..4], @intCast(copy.len), .little);
    try std.testing.expectError(error.TruncatedXorb, StoredXorb.parse(copy));
}
