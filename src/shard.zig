//! MDB shards: a header, then sections of 48-byte little-endian records.
//!
//! Stored shards have a file info section, a CAS info section, optional lookup tables and a 200-byte footer.
//!
//! Uploaded shards stop after the CAS info section, and their header says the footer size is 0.

const std = @import("std");
const assert = std.debug.assert;
const constants = @import("constants.zig");
const hashing = @import("hashing.zig");
const test_util = @import("test_util.zig");

const file_lookup_entry_size = 12;
const cas_lookup_entry_size = 12;
const chunk_lookup_entry_size = 16;

pub const ShardHeader = extern struct {
    magic_tag: [32]u8,
    version: u64,
    footer_size: u64,

    comptime {
        assert(@sizeOf(ShardHeader) == constants.mdb_header_size);
    }

    pub fn init() ShardHeader {
        return .{
            .magic_tag = constants.mdb_shard_header_tag,
            .version = constants.mdb_header_version,
            .footer_size = constants.mdb_footer_size,
        };
    }
};

pub const ShardFooter = extern struct {
    version: u64,
    file_info_offset: u64,
    cas_info_offset: u64,
    /// Lookup tables are optional.
    /// An omitted table has no entries, and its offset is where it would have started.
    file_lookup_offset: u64,
    file_lookup_num_entries: u64,
    cas_lookup_offset: u64,
    cas_lookup_num_entries: u64,
    chunk_lookup_offset: u64,
    chunk_lookup_num_entries: u64,
    chunk_hash_key: [32]u8,
    creation_timestamp: u64,
    key_expiry: u64,
    buffer: [48]u8,
    stored_bytes_on_disk: u64,
    materialized_bytes: u64,
    stored_bytes: u64,
    footer_offset: u64,

    comptime {
        assert(@sizeOf(ShardFooter) == constants.mdb_footer_size);
    }

    pub fn init() ShardFooter {
        return std.mem.zeroInit(ShardFooter, .{ .version = constants.mdb_footer_version });
    }

    /// Check if this shard has keyed hash protected chunk hashes.
    pub fn isKeyed(self: ShardFooter) bool {
        return !hashing.isZeroKey(self.chunk_hash_key);
    }

    /// Get the chunk hash key if the shard is protected, null otherwise.
    pub fn getChunkHashKey(self: ShardFooter) ?[32]u8 {
        if (self.isKeyed()) {
            return self.chunk_hash_key;
        }
        return null;
    }
};

pub const FileDataSequenceHeader = extern struct {
    file_hash: [32]u8,
    /// See constants.mdb_file_flag_with_verification and constants.mdb_file_flag_with_metadata_ext.
    file_flags: u32,
    entry_count: u32,
    reserved: [8]u8,

    comptime {
        assert(@sizeOf(FileDataSequenceHeader) == constants.mdb_entry_size);
    }
};

pub const FileDataSequenceEntry = extern struct {
    xorb_hash: [32]u8,
    cas_flags: u32,
    unpacked_segment_size: u32,
    chunk_index_start: u32,
    /// Exclusive.
    chunk_index_end: u32,

    comptime {
        assert(@sizeOf(FileDataSequenceEntry) == constants.mdb_entry_size);
    }
};

pub const FileVerificationEntry = extern struct {
    /// See computeVerificationHash.
    range_hash: [32]u8,
    reserved: [16]u8,

    comptime {
        assert(@sizeOf(FileVerificationEntry) == constants.mdb_entry_size);
    }
};

pub const FileMetadataExt = extern struct {
    /// SHA-256 of the file, in the byte order of hashing.sha256DigestToHash.
    sha256_hash: [32]u8,
    reserved: [16]u8,

    comptime {
        assert(@sizeOf(FileMetadataExt) == constants.mdb_entry_size);
    }
};

pub const CasChunkSequenceHeader = extern struct {
    xorb_hash: [32]u8,
    cas_flags: u32,
    entry_count: u32,
    total_raw_bytes: u32,
    /// 0 when unknown.
    serialized_xorb_size: u32,

    comptime {
        assert(@sizeOf(CasChunkSequenceHeader) == constants.mdb_entry_size);
    }
};

pub const CasChunkSequenceEntry = extern struct {
    chunk_hash: [32]u8,
    byte_range_start: u32,
    unpacked_segment_size: u32,
    /// See constants.mdb_chunk_flag_global_dedup.
    flags: u32,
    reserved: u32,

    comptime {
        assert(@sizeOf(CasChunkSequenceEntry) == constants.mdb_entry_size);
    }
};

pub const ChunkLocation = struct {
    hash: [32]u8,
    xorb_hash: [32]u8,
    /// Position of the chunk in its xorb, as used by reconstruction terms.
    chunk_index: u32,
    byte_offset: u32,
    size: u32,
};

/// One file to record in a shard.
pub const FileInfo = struct {
    file_hash: hashing.Hash,
    entries: []const FileDataSequenceEntry,
    /// One hash per entry (see computeVerificationHash), or null to leave verification out.
    /// All files in a shard have to make the same choice.
    verification: ?[]const hashing.Hash = null,
    sha256: ?[32]u8 = null,
};

pub const ShardBuilder = struct {
    allocator: std.mem.Allocator,
    footer: ShardFooter,
    file_info: std.Io.Writer.Allocating,
    cas_info: std.Io.Writer.Allocating,
    /// Decided by the first file, and enforced for the next ones.
    with_verification: ?bool,

    pub const Form = enum {
        /// With a footer but no lookup tables, the way shards are stored.
        stored,
        /// Without lookup tables or footer, the way shards are uploaded.
        upload,
    };

    pub fn init(allocator: std.mem.Allocator) ShardBuilder {
        return .{
            .allocator = allocator,
            .footer = ShardFooter.init(),
            .file_info = .init(allocator),
            .cas_info = .init(allocator),
            .with_verification = null,
        };
    }

    pub fn deinit(self: *ShardBuilder) void {
        self.file_info.deinit();
        self.cas_info.deinit();
    }

    pub fn addFile(self: *ShardBuilder, info: FileInfo) !void {
        const with_verification = info.verification != null;
        if (self.with_verification) |shard_wide| {
            if (shard_wide != with_verification) return error.InconsistentVerification;
        }
        if (info.verification) |verification| {
            if (verification.len != info.entries.len) return error.VerificationCountMismatch;
        }

        var file_flags: u32 = 0;
        if (with_verification) file_flags |= constants.mdb_file_flag_with_verification;
        if (info.sha256 != null) file_flags |= constants.mdb_file_flag_with_metadata_ext;

        const header: FileDataSequenceHeader = .{
            .file_hash = info.file_hash,
            .file_flags = file_flags,
            .entry_count = std.math.cast(u32, info.entries.len) orelse return error.TooManyEntries,
            .reserved = @splat(0),
        };
        const writer = &self.file_info.writer;
        writer.writeStruct(header, .little) catch return error.OutOfMemory;
        writer.writeSliceEndian(FileDataSequenceEntry, info.entries, .little) catch return error.OutOfMemory;

        if (info.verification) |verification| {
            for (verification) |range_hash| {
                const entry: FileVerificationEntry = .{ .range_hash = range_hash, .reserved = @splat(0) };
                writer.writeStruct(entry, .little) catch return error.OutOfMemory;
            }
        }

        if (info.sha256) |digest| {
            const metadata: FileMetadataExt = .{ .sha256_hash = hashing.sha256DigestToHash(digest), .reserved = @splat(0) };
            writer.writeStruct(metadata, .little) catch return error.OutOfMemory;
        }

        self.with_verification = with_verification;
        for (info.entries) |entry| self.footer.materialized_bytes += entry.unpacked_segment_size;
    }

    /// `serialized_size` can be 0 when unknown.
    /// That's the case for uploads, since the server adds a footer to the xorb.
    pub fn addCasInfo(
        self: *ShardBuilder,
        xorb_hash: hashing.Hash,
        entries: []const CasChunkSequenceEntry,
        total_raw_bytes: u32,
        serialized_size: u32,
    ) !void {
        const header: CasChunkSequenceHeader = .{
            .xorb_hash = xorb_hash,
            .cas_flags = 0,
            .entry_count = std.math.cast(u32, entries.len) orelse return error.TooManyEntries,
            .total_raw_bytes = total_raw_bytes,
            .serialized_xorb_size = serialized_size,
        };
        const writer = &self.cas_info.writer;
        writer.writeStruct(header, .little) catch return error.OutOfMemory;
        writer.writeSliceEndian(CasChunkSequenceEntry, entries, .little) catch return error.OutOfMemory;

        self.footer.stored_bytes += total_raw_bytes;
        self.footer.stored_bytes_on_disk += serialized_size;
    }

    /// Set the key for chunk hash protection.
    /// When set, chunk hashes in this shard are transformed using a keyed hash.
    pub fn setChunkHashKey(self: *ShardBuilder, key: [32]u8) void {
        self.footer.chunk_hash_key = key;
    }

    /// Set the creation timestamp (seconds since epoch).
    pub fn setCreationTimestamp(self: *ShardBuilder, timestamp: u64) void {
        self.footer.creation_timestamp = timestamp;
    }

    /// Set the key expiry timestamp (seconds since epoch).
    pub fn setKeyExpiry(self: *ShardBuilder, expiry: u64) void {
        self.footer.key_expiry = expiry;
    }

    pub fn write(self: *ShardBuilder, writer: *std.Io.Writer, form: Form) std.Io.Writer.Error!void {
        const file_info = self.file_info.written();
        const cas_info = self.cas_info.written();

        var header = ShardHeader.init();
        if (form == .upload) header.footer_size = 0;
        try writer.writeStruct(header, .little);
        try writer.writeAll(file_info);
        try writer.writeAll(&constants.mdb_bookend_marker);
        try writer.writeAll(cas_info);
        try writer.writeAll(&constants.mdb_bookend_marker);
        if (form == .upload) return;

        var footer = self.footer;
        footer.file_info_offset = constants.mdb_header_size;
        footer.cas_info_offset = footer.file_info_offset + file_info.len + constants.mdb_entry_size;
        footer.footer_offset = footer.cas_info_offset + cas_info.len + constants.mdb_entry_size;
        footer.file_lookup_offset = footer.footer_offset;
        footer.cas_lookup_offset = footer.footer_offset;
        footer.chunk_lookup_offset = footer.footer_offset;
        try writer.writeStruct(footer, .little);
    }

    pub fn serialize(self: *ShardBuilder, form: Form) ![]u8 {
        var out: std.Io.Writer.Allocating = .init(self.allocator);
        defer out.deinit();
        self.write(&out.writer, form) catch return error.OutOfMemory;
        return out.toOwnedSlice();
    }
};

/// Reader for stored shards, such as those returned by the global deduplication API.
/// Shards without a footer are refused, since it holds the section offsets and the chunk hash key.
pub const ShardReader = struct {
    allocator: std.mem.Allocator,
    data: []const u8,
    header: ShardHeader,
    footer: ShardFooter,

    pub fn init(allocator: std.mem.Allocator, data: []const u8) !ShardReader {
        var header_reader: std.Io.Reader = .fixed(data);
        const header = header_reader.takeStruct(ShardHeader, .little) catch return error.TruncatedShard;
        if (!std.mem.eql(u8, &header.magic_tag, &constants.mdb_shard_header_tag)) return error.NotAShard;
        if (header.version != constants.mdb_header_version) return error.UnsupportedVersion;
        if (header.footer_size == 0) return error.ShardHasNoFooter;
        if (header.footer_size != constants.mdb_footer_size) return error.CorruptShard;

        if (data.len < constants.mdb_header_size + constants.mdb_footer_size) return error.TruncatedShard;

        const footer_offset = data.len - constants.mdb_footer_size;
        var footer_reader: std.Io.Reader = .fixed(data[footer_offset..]);
        const footer = footer_reader.takeStruct(ShardFooter, .little) catch return error.TruncatedShard;
        if (footer.version != constants.mdb_footer_version) return error.UnsupportedFooterVersion;

        if (footer.footer_offset != footer_offset or
            footer.file_info_offset < constants.mdb_header_size or
            footer.file_info_offset > footer.cas_info_offset or
            footer.cas_info_offset > footer.file_lookup_offset or
            footer.file_lookup_offset > footer_offset)
        {
            return error.CorruptShard;
        }

        // The lookup tables fill the space between the CAS info section and the footer, one after the other.
        const tables = [_]struct { offset: u64, count: u64, entry_size: u64 }{
            .{ .offset = footer.file_lookup_offset, .count = footer.file_lookup_num_entries, .entry_size = file_lookup_entry_size },
            .{ .offset = footer.cas_lookup_offset, .count = footer.cas_lookup_num_entries, .entry_size = cas_lookup_entry_size },
            .{ .offset = footer.chunk_lookup_offset, .count = footer.chunk_lookup_num_entries, .entry_size = chunk_lookup_entry_size },
        };
        var tables_end = footer.file_lookup_offset;
        for (tables) |table| {
            if (table.offset != tables_end) return error.CorruptShard;
            const size = std.math.mul(u64, table.count, table.entry_size) catch return error.CorruptShard;
            tables_end = std.math.add(u64, table.offset, size) catch return error.CorruptShard;
        }
        if (tables_end != footer_offset) return error.CorruptShard;

        return .{
            .allocator = allocator,
            .data = data,
            .header = header,
            .footer = footer,
        };
    }

    pub fn getFileInfoSection(self: *const ShardReader) []const u8 {
        const start: usize = @intCast(self.footer.file_info_offset);
        const end: usize = @intCast(self.footer.cas_info_offset);
        return self.data[start..end];
    }

    /// The CAS info section runs up to the lookup tables, or to the footer if there are none.
    pub fn getCasInfoSection(self: *const ShardReader) []const u8 {
        const start: usize = @intCast(self.footer.cas_info_offset);
        const end: usize = @intCast(self.footer.file_lookup_offset);
        return self.data[start..end];
    }

    pub fn parseCasInfo(self: *const ShardReader) !std.ArrayList(ChunkLocation) {
        var locations: std.ArrayList(ChunkLocation) = .empty;
        errdefer locations.deinit(self.allocator);

        var reader: std.Io.Reader = .fixed(self.getCasInfoSection());
        while (true) {
            const record = reader.peekArray(constants.mdb_entry_size) catch return error.TruncatedShard;
            if (std.mem.allEqual(u8, record[0..32], 0xFF)) {
                if (reader.bufferedLen() != record.len) return error.CorruptShard; // nothing may follow the bookend
                break;
            }
            const header = reader.takeStruct(CasChunkSequenceHeader, .little) catch unreachable;
            if (header.entry_count > reader.bufferedLen() / constants.mdb_entry_size) return error.TruncatedShard;

            // Chunks are stored one after the other, so each one starts where the previous one ended.
            var byte_offset: u64 = 0;
            for (0..header.entry_count) |i| {
                const entry = reader.takeStruct(CasChunkSequenceEntry, .little) catch unreachable;
                if (entry.byte_range_start != byte_offset) return error.CorruptShard;
                byte_offset += entry.unpacked_segment_size;

                try locations.append(self.allocator, .{
                    .hash = entry.chunk_hash,
                    .xorb_hash = header.xorb_hash,
                    .chunk_index = @intCast(i),
                    .byte_offset = entry.byte_range_start,
                    .size = entry.unpacked_segment_size,
                });
            }
            if (byte_offset != header.total_raw_bytes) return error.CorruptShard;
        }

        return locations;
    }

    /// Check if this shard has keyed hash protected chunk hashes.
    pub fn isKeyed(self: *const ShardReader) bool {
        return self.footer.isKeyed();
    }

    /// Get the chunk hash key if the shard is protected, null otherwise.
    pub fn getChunkHashKey(self: *const ShardReader) ?[32]u8 {
        return self.footer.getChunkHashKey();
    }

    /// Transform a chunk hash for lookup in this shard.
    /// If the shard is keyed, applies keyed hash transformation.
    /// If not keyed, returns the original hash.
    pub fn keyedChunkHash(self: *const ShardReader, chunk_hash: hashing.Hash) hashing.Hash {
        return hashing.keyedChunkHash(chunk_hash, self.footer.chunk_hash_key);
    }

    /// Find a chunk location by its hash (handles keyed shards automatically).
    /// For keyed shards, the input hash should be the original (unkeyed) hash.
    pub fn findChunkLocation(self: *const ShardReader, chunk_hash: hashing.Hash) !?ChunkLocation {
        const keyed_hash = self.keyedChunkHash(chunk_hash);
        var locations = try self.parseCasInfo();
        defer locations.deinit(self.allocator);

        for (locations.items) |loc| {
            if (std.mem.eql(u8, &loc.hash, &keyed_hash)) {
                return loc;
            }
        }
        return null;
    }

    /// Get the key expiry timestamp (seconds since epoch), or null if the key doesn't expire.
    pub fn getKeyExpiry(self: *const ShardReader) ?u64 {
        const expiry = self.footer.key_expiry;
        if (expiry == 0 or expiry == std.math.maxInt(u64)) {
            return null;
        }
        return expiry;
    }

    /// Get the creation timestamp (seconds since epoch).
    /// Returns null if no timestamp is set (value is 0).
    pub fn getCreationTimestamp(self: *const ShardReader) ?u64 {
        if (self.footer.creation_timestamp == 0) {
            return null;
        }
        return self.footer.creation_timestamp;
    }
};

pub fn computeVerificationHash(chunk_hashes: []const hashing.Hash) hashing.Hash {
    return hashing.computeVerificationHash(std.mem.sliceAsBytes(chunk_hashes));
}

test "shard footer reports whether chunk hashes are keyed" {
    var footer = ShardFooter.init();
    try std.testing.expect(!footer.isKeyed());
    try std.testing.expectEqual(null, footer.getChunkHashKey());

    footer.chunk_hash_key[0] = 42;
    try std.testing.expect(footer.isKeyed());
    try std.testing.expectEqual(42, footer.getChunkHashKey().?[0]);
}

test "keyed shard stores and retrieves chunk hash key" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();

    var chunk_hash_key: [32]u8 = undefined;
    for (&chunk_hash_key, 0..) |*b, i| {
        b.* = @truncate(i * 7);
    }
    builder.setChunkHashKey(chunk_hash_key);
    builder.setCreationTimestamp(1700000000);
    builder.setKeyExpiry(1700086400);

    const serialized = try builder.serialize(.stored);
    defer allocator.free(serialized);

    var reader = try ShardReader.init(allocator, serialized);

    try std.testing.expect(reader.isKeyed());
    try std.testing.expectEqualSlices(u8, &chunk_hash_key, &reader.getChunkHashKey().?);
    try std.testing.expectEqual(1700000000, reader.getCreationTimestamp());
    try std.testing.expectEqual(1700086400, reader.getKeyExpiry());
}

test "keyedChunkHash only changes hashes in keyed shards" {
    const allocator = std.testing.allocator;
    const chunk_hash = hashing.computeDataHash("test chunk");

    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();
    const unkeyed = try builder.serialize(.stored);
    defer allocator.free(unkeyed);
    try std.testing.expectEqualSlices(u8, &chunk_hash, &(try ShardReader.init(allocator, unkeyed)).keyedChunkHash(chunk_hash));

    var key: [32]u8 = @splat(0);
    key[0] = 99;
    builder.setChunkHashKey(key);
    const keyed = try builder.serialize(.stored);
    defer allocator.free(keyed);
    const expected = hashing.keyedChunkHash(chunk_hash, key);
    try std.testing.expect(!std.mem.eql(u8, &chunk_hash, &expected));
    try std.testing.expectEqualSlices(u8, &expected, &(try ShardReader.init(allocator, keyed)).keyedChunkHash(chunk_hash));
}

test "keyed shard findChunkLocation with keyed hash transformation" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();

    var chunk_hash_key: [32]u8 = @splat(0);
    chunk_hash_key[0] = 77;
    builder.setChunkHashKey(chunk_hash_key);

    const original_chunk_hash = hashing.computeDataHash("chunk data");
    const keyed_chunk_hash = hashing.keyedChunkHash(original_chunk_hash, chunk_hash_key);
    const xorb_hash = hashing.computeDataHash("xorb");

    var cas_entries = testCasEntries(2);
    cas_entries[1].chunk_hash = keyed_chunk_hash;
    try builder.addCasInfo(xorb_hash, &cas_entries, rawBytes(&cas_entries), 3000);

    const serialized = try builder.serialize(.stored);
    defer allocator.free(serialized);

    var reader = try ShardReader.init(allocator, serialized);

    const location = (try reader.findChunkLocation(original_chunk_hash)).?;
    try std.testing.expectEqual(1000, location.byte_offset);
    try std.testing.expectEqual(1001, location.size);
    try std.testing.expectEqualSlices(u8, &xorb_hash, &location.xorb_hash);
}

fn testCasEntries(comptime n: usize) [n]CasChunkSequenceEntry {
    var entries: [n]CasChunkSequenceEntry = undefined;
    var offset: u32 = 0;
    for (&entries, 0..) |*entry, i| {
        entry.* = .{
            .chunk_hash = hashing.computeDataHash(std.mem.asBytes(&i)),
            .byte_range_start = offset,
            .unpacked_segment_size = @intCast(1000 + i),
            .flags = 0,
            .reserved = 0,
        };
        offset += entry.unpacked_segment_size;
    }
    return entries;
}

fn rawBytes(entries: []const CasChunkSequenceEntry) u32 {
    const last = entries[entries.len - 1];
    return last.byte_range_start + last.unpacked_segment_size;
}

fn testTerm(xorb_hash: hashing.Hash, start: u32, end: u32) FileDataSequenceEntry {
    return .{
        .xorb_hash = xorb_hash,
        .cas_flags = 0,
        .unpacked_segment_size = 1000 * (end - start),
        .chunk_index_start = start,
        .chunk_index_end = end,
    };
}

test "parseCasInfo returns every chunk with its position" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();

    const xorb_hash = hashing.computeDataHash("xorb");
    const entries = testCasEntries(3);
    try builder.addCasInfo(xorb_hash, &entries, rawBytes(&entries), 0);
    const data = try builder.serialize(.stored);
    defer allocator.free(data);

    const reader = try ShardReader.init(allocator, data);
    var locations = try reader.parseCasInfo();
    defer locations.deinit(allocator);

    try std.testing.expectEqual(entries.len, locations.items.len);
    for (entries, locations.items, 0..) |entry, location, i| {
        try std.testing.expectEqualSlices(u8, &entry.chunk_hash, &location.hash);
        try std.testing.expectEqualSlices(u8, &xorb_hash, &location.xorb_hash);
        try std.testing.expectEqual(i, location.chunk_index);
        try std.testing.expectEqual(entry.byte_range_start, location.byte_offset);
        try std.testing.expectEqual(entry.unpacked_segment_size, location.size);
    }
}

test "upload form stops after the CAS info section" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();

    const xorb_hash = hashing.computeDataHash("xorb");
    const terms = [_]FileDataSequenceEntry{ testTerm(xorb_hash, 0, 2), testTerm(xorb_hash, 2, 3) };
    const verification = [_]hashing.Hash{ hashing.computeDataHash("v0"), hashing.computeDataHash("v1") };
    try builder.addFile(.{ .file_hash = hashing.computeDataHash("file"), .entries = &terms, .verification = &verification });
    const cas_entries = testCasEntries(3);
    try builder.addCasInfo(xorb_hash, &cas_entries, rawBytes(&cas_entries), 0);

    const data = try builder.serialize(.upload);
    defer allocator.free(data);

    // header, file header, 2 terms, 2 verification entries, bookend, CAS header, 3 chunks, bookend
    try std.testing.expectEqual(48 * 12, data.len);
    const header = try test_util.readStruct(ShardHeader, data);
    try std.testing.expectEqual(0, header.footer_size);

    const file_header = try test_util.readStruct(FileDataSequenceHeader, data[48..]);
    try std.testing.expectEqual(constants.mdb_file_flag_with_verification, file_header.file_flags);
    try std.testing.expectEqual(2, file_header.entry_count);
    const second_check = try test_util.readStruct(FileVerificationEntry, data[48 * 5 ..]);
    try std.testing.expectEqualSlices(u8, &verification[1], &second_check.range_hash);

    try std.testing.expectEqualSlices(u8, &constants.mdb_bookend_marker, data[48 * 6 ..][0..48]);
    try std.testing.expectEqualSlices(u8, &constants.mdb_bookend_marker, data[data.len - 48 ..]);
}

test "stored form points omitted lookup tables at the footer" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();

    const xorb_hash = hashing.computeDataHash("xorb");
    const terms = [_]FileDataSequenceEntry{testTerm(xorb_hash, 0, 3)};
    try builder.addFile(.{ .file_hash = hashing.computeDataHash("file"), .entries = &terms });
    const cas_entries = testCasEntries(3);
    try builder.addCasInfo(xorb_hash, &cas_entries, rawBytes(&cas_entries), 2500);

    const data = try builder.serialize(.stored);
    defer allocator.free(data);

    const reader = try ShardReader.init(allocator, data);
    // File header, one term, bookend.
    try std.testing.expectEqual(3 * constants.mdb_entry_size, reader.getFileInfoSection().len);
    const footer = reader.footer;
    try std.testing.expectEqual(constants.mdb_footer_size, reader.header.footer_size);
    try std.testing.expectEqual(data.len - constants.mdb_footer_size, footer.footer_offset);
    try std.testing.expectEqual(footer.footer_offset, footer.file_lookup_offset);
    try std.testing.expectEqual(footer.footer_offset, footer.cas_lookup_offset);
    try std.testing.expectEqual(footer.footer_offset, footer.chunk_lookup_offset);
    try std.testing.expectEqual(3000, footer.materialized_bytes);
    try std.testing.expectEqual(rawBytes(&cas_entries), footer.stored_bytes);
    try std.testing.expectEqual(2500, footer.stored_bytes_on_disk);
}

test "all files in a shard must agree on verification" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();

    const xorb_hash = hashing.computeDataHash("xorb");
    const terms = [_]FileDataSequenceEntry{testTerm(xorb_hash, 0, 1)};
    const verification = [_]hashing.Hash{hashing.computeDataHash("v")};

    try std.testing.expectError(error.VerificationCountMismatch, builder.addFile(.{
        .file_hash = hashing.computeDataHash("a"),
        .entries = &terms,
        .verification = &.{},
    }));
    try builder.addFile(.{ .file_hash = hashing.computeDataHash("a"), .entries = &terms, .verification = &verification });
    try std.testing.expectError(error.InconsistentVerification, builder.addFile(.{
        .file_hash = hashing.computeDataHash("b"),
        .entries = &terms,
    }));
    // An empty file still has the flag, with no verification entries.
    try builder.addFile(.{ .file_hash = @splat(0), .entries = &.{}, .verification = &.{} });
}

test "metadata extension stores SHA-256 so that it prints as the usual hex digest" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();

    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash("abc", &digest, .{});
    try builder.addFile(.{ .file_hash = @splat(0), .entries = &.{}, .sha256 = digest });

    const data = try builder.serialize(.upload);
    defer allocator.free(data);

    const file_header = try test_util.readStruct(FileDataSequenceHeader, data[48..]);
    try std.testing.expectEqual(constants.mdb_file_flag_with_metadata_ext, file_header.file_flags);
    const metadata = try test_util.readStruct(FileMetadataExt, data[96..]);
    try std.testing.expectEqualStrings(
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        &hashing.hashToHex(metadata.sha256_hash),
    );
}

test "shard reader rejects shards it cannot trust" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();
    const cas_entries = testCasEntries(2);
    try builder.addCasInfo(hashing.computeDataHash("xorb"), &cas_entries, rawBytes(&cas_entries), 0);

    const stored = try builder.serialize(.stored);
    defer allocator.free(stored);
    const upload = try builder.serialize(.upload);
    defer allocator.free(upload);

    try std.testing.expectError(error.ShardHasNoFooter, ShardReader.init(allocator, upload));

    const copy = try allocator.dupe(u8, stored);
    defer allocator.free(copy);

    copy[0] ^= 1;
    try std.testing.expectError(error.NotAShard, ShardReader.init(allocator, copy));
    @memcpy(copy, stored);

    const footer_start = stored.len - constants.mdb_footer_size;
    const footer = try test_util.readStruct(ShardFooter, stored[footer_start..]);

    var bad_footer = footer;
    bad_footer.cas_info_offset = stored.len;
    try test_util.writeStruct(copy[footer_start..], bad_footer);
    try std.testing.expectError(error.CorruptShard, ShardReader.init(allocator, copy));

    // Lookup tables that overlap the footer, or leave a gap before it.
    bad_footer = footer;
    bad_footer.chunk_lookup_num_entries = 1;
    try test_util.writeStruct(copy[footer_start..], bad_footer);
    try std.testing.expectError(error.CorruptShard, ShardReader.init(allocator, copy));
    bad_footer = footer;
    bad_footer.file_lookup_offset -= constants.mdb_entry_size;
    bad_footer.cas_lookup_offset -= constants.mdb_entry_size;
    bad_footer.chunk_lookup_offset -= constants.mdb_entry_size;
    try test_util.writeStruct(copy[footer_start..], bad_footer);
    try std.testing.expectError(error.CorruptShard, ShardReader.init(allocator, copy));
    @memcpy(copy, stored);

    const cas_start: usize = @intCast(footer.cas_info_offset);
    const cas_header = try test_util.readStruct(CasChunkSequenceHeader, stored[cas_start..]);

    var bad_header = cas_header;
    bad_header.entry_count = 1000;
    try test_util.writeStruct(copy[cas_start..], bad_header);
    try std.testing.expectError(error.TruncatedShard, (try ShardReader.init(allocator, copy)).parseCasInfo());

    // The chunks don't add up to the size of the xorb.
    bad_header = cas_header;
    bad_header.total_raw_bytes -= 1;
    try test_util.writeStruct(copy[cas_start..], bad_header);
    try std.testing.expectError(error.CorruptShard, (try ShardReader.init(allocator, copy)).parseCasInfo());
    @memcpy(copy, stored);

    // The second chunk doesn't start where the first one ends.
    const second_start = cas_start + 2 * constants.mdb_entry_size;
    var bad_entry = try test_util.readStruct(CasChunkSequenceEntry, stored[second_start..]);
    bad_entry.byte_range_start += 1;
    try test_util.writeStruct(copy[second_start..], bad_entry);
    try std.testing.expectError(error.CorruptShard, (try ShardReader.init(allocator, copy)).parseCasInfo());
}

test "shard reader stops the CAS section at the lookup tables" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();
    const cas_entries = testCasEntries(2);
    const xorb_hash = hashing.computeDataHash("xorb");
    try builder.addCasInfo(xorb_hash, &cas_entries, rawBytes(&cas_entries), 0);

    const stored = try builder.serialize(.stored);
    defer allocator.free(stored);

    // Insert a one-entry xorb lookup table before the footer, as xet-core does.
    const footer_start = stored.len - constants.mdb_footer_size;
    var footer = try test_util.readStruct(ShardFooter, stored[footer_start..]);
    var table: [cas_lookup_entry_size]u8 = @splat(0);
    table[0..8].* = xorb_hash[0..8].*;
    footer.cas_lookup_num_entries = 1;
    footer.chunk_lookup_offset += table.len;
    footer.footer_offset += table.len;

    const with_tables = try std.mem.concat(allocator, u8, &.{ stored[0..footer_start], &table, stored[footer_start..] });
    defer allocator.free(with_tables);
    try test_util.writeStruct(with_tables[with_tables.len - constants.mdb_footer_size ..], footer);

    const reader = try ShardReader.init(allocator, with_tables);
    try std.testing.expectEqual(footer_start - footer.cas_info_offset, reader.getCasInfoSection().len);
    var locations = try reader.parseCasInfo();
    defer locations.deinit(allocator);
    try std.testing.expectEqual(2, locations.items.len);

    // Same bytes, but the table now sits inside the CAS section, after its bookend.
    var junk_footer = footer;
    junk_footer.file_lookup_offset += table.len;
    junk_footer.cas_lookup_offset += table.len;
    junk_footer.cas_lookup_num_entries = 0;
    try test_util.writeStruct(with_tables[with_tables.len - constants.mdb_footer_size ..], junk_footer);
    try std.testing.expectError(error.CorruptShard, (try ShardReader.init(allocator, with_tables)).parseCasInfo());
}

test "a key expiry of all ones means no expiry" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();
    builder.setKeyExpiry(std.math.maxInt(u64));

    const data = try builder.serialize(.stored);
    defer allocator.free(data);
    const reader = try ShardReader.init(allocator, data);
    try std.testing.expectEqual(null, reader.getKeyExpiry());
}
