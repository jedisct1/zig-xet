//! MDB shards: a header, then sections of 48-byte little-endian records.
//!
//! Stored shards have a file info section, a CAS info section, optional lookup tables and a 200-byte footer.
//!
//! Uploaded shards stop after the CAS info section, and their header says the footer size is 0.

const std = @import("std");
const assert = std.debug.assert;
const constants = @import("constants.zig");
const hashing = @import("hashing.zig");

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

fn isBookendHash(hash: *const [32]u8) bool {
    return std.mem.allEqual(u8, hash, 0xFF);
}

pub const ShardBuilder = struct {
    allocator: std.mem.Allocator,
    header: ShardHeader,
    footer: ShardFooter,
    file_info: std.ArrayList(u8),
    cas_info: std.ArrayList(u8),
    /// Decided by the first file, and enforced for the next ones.
    with_verification: ?bool,

    pub fn init(allocator: std.mem.Allocator) ShardBuilder {
        return .{
            .allocator = allocator,
            .header = ShardHeader.init(),
            .footer = ShardFooter.init(),
            .file_info = .empty,
            .cas_info = .empty,
            .with_verification = null,
        };
    }

    pub fn deinit(self: *ShardBuilder) void {
        self.file_info.deinit(self.allocator);
        self.cas_info.deinit(self.allocator);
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

        const header = FileDataSequenceHeader{
            .file_hash = info.file_hash,
            .file_flags = file_flags,
            .entry_count = std.math.cast(u32, info.entries.len) orelse return error.TooManyEntries,
            .reserved = @splat(0),
        };
        try self.file_info.appendSlice(self.allocator, std.mem.asBytes(&header));
        try self.file_info.appendSlice(self.allocator, std.mem.sliceAsBytes(info.entries));

        if (info.verification) |verification| {
            for (verification) |range_hash| {
                const entry = FileVerificationEntry{ .range_hash = range_hash, .reserved = @splat(0) };
                try self.file_info.appendSlice(self.allocator, std.mem.asBytes(&entry));
            }
        }

        if (info.sha256) |digest| {
            const metadata = FileMetadataExt{
                .sha256_hash = hashing.sha256DigestToHash(digest),
                .reserved = @splat(0),
            };
            try self.file_info.appendSlice(self.allocator, std.mem.asBytes(&metadata));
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
        const header = CasChunkSequenceHeader{
            .xorb_hash = xorb_hash,
            .cas_flags = 0,
            .entry_count = std.math.cast(u32, entries.len) orelse return error.TooManyEntries,
            .total_raw_bytes = total_raw_bytes,
            .serialized_xorb_size = serialized_size,
        };
        try self.cas_info.appendSlice(self.allocator, std.mem.asBytes(&header));
        try self.cas_info.appendSlice(self.allocator, std.mem.sliceAsBytes(entries));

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

    fn appendSections(self: *ShardBuilder, buffer: *std.ArrayList(u8)) !void {
        self.footer.file_info_offset = buffer.items.len;
        try buffer.appendSlice(self.allocator, self.file_info.items);
        try buffer.appendSlice(self.allocator, &constants.mdb_bookend_marker);

        self.footer.cas_info_offset = buffer.items.len;
        try buffer.appendSlice(self.allocator, self.cas_info.items);
        try buffer.appendSlice(self.allocator, &constants.mdb_bookend_marker);
    }

    /// Serialize the shard as it is stored, with a footer but no lookup tables.
    pub fn serialize(self: *ShardBuilder) ![]u8 {
        var buffer: std.ArrayList(u8) = .empty;
        errdefer buffer.deinit(self.allocator);

        var header = self.header;
        header.footer_size = constants.mdb_footer_size;
        try buffer.appendSlice(self.allocator, std.mem.asBytes(&header));
        try self.appendSections(&buffer);

        const footer_offset = buffer.items.len;
        self.footer.file_lookup_offset = footer_offset;
        self.footer.cas_lookup_offset = footer_offset;
        self.footer.chunk_lookup_offset = footer_offset;
        self.footer.file_lookup_num_entries = 0;
        self.footer.cas_lookup_num_entries = 0;
        self.footer.chunk_lookup_num_entries = 0;
        self.footer.footer_offset = footer_offset;
        try buffer.appendSlice(self.allocator, std.mem.asBytes(&self.footer));

        return buffer.toOwnedSlice(self.allocator);
    }

    /// Serialize the shard the way it is uploaded, without lookup tables or footer.
    pub fn serializeForUpload(self: *ShardBuilder) ![]u8 {
        var buffer: std.ArrayList(u8) = .empty;
        errdefer buffer.deinit(self.allocator);

        var header = self.header;
        header.footer_size = 0;
        try buffer.appendSlice(self.allocator, std.mem.asBytes(&header));
        try self.appendSections(&buffer);

        return buffer.toOwnedSlice(self.allocator);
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
        if (data.len < constants.mdb_header_size) return error.TruncatedShard;

        const header = std.mem.bytesToValue(ShardHeader, data[0..constants.mdb_header_size]);
        if (!std.mem.eql(u8, &header.magic_tag, &constants.mdb_shard_header_tag)) return error.NotAShard;
        if (header.version != constants.mdb_header_version) return error.UnsupportedVersion;
        if (header.footer_size == 0) return error.ShardHasNoFooter;
        if (header.footer_size != constants.mdb_footer_size) return error.CorruptShard;

        if (data.len < constants.mdb_header_size + constants.mdb_footer_size) return error.TruncatedShard;

        const footer_offset = data.len - constants.mdb_footer_size;
        const footer = std.mem.bytesToValue(ShardFooter, data[footer_offset..][0..constants.mdb_footer_size]);
        if (footer.version != constants.mdb_footer_version) return error.UnsupportedFooterVersion;

        if (footer.footer_offset != footer_offset or
            footer.file_info_offset < constants.mdb_header_size or
            footer.file_info_offset > footer.cas_info_offset or
            footer.cas_info_offset > footer.file_lookup_offset or
            footer.file_lookup_offset > footer_offset)
        {
            return error.CorruptShard;
        }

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

        const cas_section = self.getCasInfoSection();
        var offset: usize = 0;

        while (true) {
            if (cas_section.len - offset < constants.mdb_entry_size) return error.TruncatedShard;
            const header = std.mem.bytesToValue(CasChunkSequenceHeader, cas_section[offset..][0..constants.mdb_entry_size]);
            if (isBookendHash(&header.xorb_hash)) break;
            offset += constants.mdb_entry_size;

            if (header.entry_count > (cas_section.len - offset) / constants.mdb_entry_size) return error.TruncatedShard;

            for (0..header.entry_count) |i| {
                const entry = std.mem.bytesToValue(CasChunkSequenceEntry, cas_section[offset..][0..constants.mdb_entry_size]);
                offset += constants.mdb_entry_size;

                try locations.append(self.allocator, .{
                    .hash = entry.chunk_hash,
                    .xorb_hash = header.xorb_hash,
                    .chunk_index = @intCast(i),
                    .byte_offset = entry.byte_range_start,
                    .size = entry.unpacked_segment_size,
                });
            }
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

    const serialized = try builder.serialize();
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
    const unkeyed = try builder.serialize();
    defer allocator.free(unkeyed);
    try std.testing.expectEqualSlices(u8, &chunk_hash, &(try ShardReader.init(allocator, unkeyed)).keyedChunkHash(chunk_hash));

    var key: [32]u8 = @splat(0);
    key[0] = 99;
    builder.setChunkHashKey(key);
    const keyed = try builder.serialize();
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

    const cas_entries = [_]CasChunkSequenceEntry{
        .{
            .chunk_hash = keyed_chunk_hash,
            .byte_range_start = 100,
            .unpacked_segment_size = 5000,
            .flags = 0,
            .reserved = 0,
        },
    };

    try builder.addCasInfo(xorb_hash, &cas_entries, 5000, 3000);

    const serialized = try builder.serialize();
    defer allocator.free(serialized);

    var reader = try ShardReader.init(allocator, serialized);

    const location = (try reader.findChunkLocation(original_chunk_hash)).?;
    try std.testing.expectEqual(100, location.byte_offset);
    try std.testing.expectEqual(5000, location.size);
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
    try builder.addCasInfo(xorb_hash, &entries, 3000, 0);
    const data = try builder.serialize();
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
    try builder.addCasInfo(xorb_hash, &cas_entries, 3000, 0);

    const data = try builder.serializeForUpload();
    defer allocator.free(data);

    // header, file header, 2 terms, 2 verification entries, bookend, CAS header, 3 chunks, bookend
    try std.testing.expectEqual(48 * 12, data.len);
    const header = std.mem.bytesToValue(ShardHeader, data[0..48]);
    try std.testing.expectEqual(0, header.footer_size);

    const file_header = std.mem.bytesToValue(FileDataSequenceHeader, data[48..96]);
    try std.testing.expectEqual(constants.mdb_file_flag_with_verification, file_header.file_flags);
    try std.testing.expectEqual(2, file_header.entry_count);
    const second_check = std.mem.bytesToValue(FileVerificationEntry, data[48 * 5 ..][0..48]);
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
    try builder.addCasInfo(xorb_hash, &cas_entries, 3000, 2500);

    const data = try builder.serialize();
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
    try std.testing.expectEqual(3000, footer.stored_bytes);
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

    const data = try builder.serializeForUpload();
    defer allocator.free(data);

    const file_header = std.mem.bytesToValue(FileDataSequenceHeader, data[48..96]);
    try std.testing.expectEqual(constants.mdb_file_flag_with_metadata_ext, file_header.file_flags);
    const metadata = std.mem.bytesToValue(FileMetadataExt, data[96..144]);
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
    try builder.addCasInfo(hashing.computeDataHash("xorb"), &cas_entries, 2000, 0);

    const stored = try builder.serialize();
    defer allocator.free(stored);
    const upload = try builder.serializeForUpload();
    defer allocator.free(upload);

    try std.testing.expectError(error.ShardHasNoFooter, ShardReader.init(allocator, upload));

    const copy = try allocator.dupe(u8, stored);
    defer allocator.free(copy);

    copy[0] ^= 1;
    try std.testing.expectError(error.NotAShard, ShardReader.init(allocator, copy));
    copy[0] ^= 1;

    const footer_start = copy.len - constants.mdb_footer_size;
    const cas_info_offset = copy[footer_start + 16 ..][0..8];
    std.mem.writeInt(u64, cas_info_offset, copy.len, .little);
    try std.testing.expectError(error.CorruptShard, ShardReader.init(allocator, copy));
    @memcpy(copy, stored);

    // Claim more chunks than the section holds.
    const cas_start: usize = @intCast(std.mem.readInt(u64, stored[footer_start + 16 ..][0..8], .little));
    std.mem.writeInt(u32, copy[cas_start + 36 ..][0..4], 1000, .little);
    const reader = try ShardReader.init(allocator, copy);
    try std.testing.expectError(error.TruncatedShard, reader.parseCasInfo());
}

test "shard reader stops the CAS section at the lookup tables" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();
    const cas_entries = testCasEntries(2);
    const xorb_hash = hashing.computeDataHash("xorb");
    try builder.addCasInfo(xorb_hash, &cas_entries, 2000, 0);

    const stored = try builder.serialize();
    defer allocator.free(stored);

    // Insert a one-entry xorb lookup table before the footer, as xet-core does.
    const footer_start = stored.len - constants.mdb_footer_size;
    var footer = std.mem.bytesToValue(ShardFooter, stored[footer_start..][0..constants.mdb_footer_size]);
    var table: [12]u8 = undefined;
    std.mem.writeInt(u64, table[0..8], std.mem.readInt(u64, xorb_hash[0..8], .little), .little);
    std.mem.writeInt(u32, table[8..12], 0, .little);
    footer.cas_lookup_num_entries = 1;
    footer.chunk_lookup_offset += table.len;
    footer.footer_offset += table.len;

    const with_tables = try std.mem.concat(allocator, u8, &.{ stored[0..footer_start], &table, std.mem.asBytes(&footer) });
    defer allocator.free(with_tables);

    const reader = try ShardReader.init(allocator, with_tables);
    try std.testing.expectEqual(footer_start - footer.cas_info_offset, reader.getCasInfoSection().len);
    var locations = try reader.parseCasInfo();
    defer locations.deinit(allocator);
    try std.testing.expectEqual(2, locations.items.len);
}

test "a key expiry of all ones means no expiry" {
    const allocator = std.testing.allocator;
    var builder = ShardBuilder.init(allocator);
    defer builder.deinit();
    builder.setKeyExpiry(std.math.maxInt(u64));

    const data = try builder.serialize();
    defer allocator.free(data);
    const reader = try ShardReader.init(allocator, data);
    try std.testing.expectEqual(null, reader.getKeyExpiry());
}
