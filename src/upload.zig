//! Uploads: chunk the data, store each distinct chunk once in xorbs, describe the file in a shard, then send the xorbs and the shard.

const std = @import("std");
const Allocator = std.mem.Allocator;
const chunking = @import("chunking.zig");
const hashing = @import("hashing.zig");
const xorb = @import("xorb.zig");
const shard = @import("shard.zig");
const cas_client = @import("cas_client.zig");
const constants = @import("constants.zig");

pub const UploadResult = struct {
    file_hash: hashing.Hash,
    file_hash_hex: [64]u8,
    sha256: [32]u8,
    total_size: usize,
};

/// Everything an upload sends, computed without touching the network.
pub const UploadPlan = struct {
    allocator: Allocator,
    file_hash: hashing.Hash,
    sha256: [32]u8,
    total_size: usize,
    /// The chunks point into the data given to planUpload, so keep that data around as long as the plan.
    xorbs: []xorb.XorbBuilder,
    xorb_hashes: []hashing.Hash,
    /// Ready to upload, without lookup tables or footer.
    shard: []u8,

    pub fn deinit(self: *UploadPlan) void {
        for (self.xorbs) |*builder| builder.deinit();
        self.allocator.free(self.xorbs);
        self.allocator.free(self.xorb_hashes);
        self.allocator.free(self.shard);
    }
};

const ChunkLocation = struct {
    xorb_index: u32,
    chunk_index: u32,
};

/// Work out everything an upload of `data` would send, without sending anything.
///
/// Like xet-core, chunks that repeat within the data are stored once, and later terms point back at them.
pub fn planUpload(
    allocator: Allocator,
    data: []const u8,
    chunking_algorithm: chunking.ChunkingAlgorithm,
) !UploadPlan {
    var boundaries = try chunking.chunkBufferWithAlgorithm(allocator, data, chunking_algorithm);
    defer boundaries.deinit(allocator);
    const chunks = boundaries.items;

    const chunk_hashes = try allocator.alloc(hashing.Hash, chunks.len);
    defer allocator.free(chunk_hashes);
    const nodes = try allocator.alloc(hashing.MerkleNode, chunks.len);
    defer allocator.free(nodes);
    for (chunks, chunk_hashes, nodes) |chunk, *hash, *node| {
        hash.* = hashing.computeDataHash(data[chunk.start..chunk.end]);
        node.* = .{ .hash = hash.*, .size = chunk.size() };
    }

    const file_hash = try hashing.computeFileHashFromChunks(allocator, nodes);
    var sha256: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(data, &sha256, .{});

    var xorbs: std.ArrayList(xorb.XorbBuilder) = .empty;
    defer {
        for (xorbs.items) |*builder| builder.deinit();
        xorbs.deinit(allocator);
    }

    var locations: std.AutoHashMapUnmanaged(hashing.Hash, ChunkLocation) = .empty;
    defer locations.deinit(allocator);
    try locations.ensureTotalCapacity(allocator, @intCast(chunks.len));

    for (chunks, chunk_hashes) |chunk, hash| {
        const entry = locations.getOrPutAssumeCapacity(hash);
        if (entry.found_existing) continue;

        const chunk_data = data[chunk.start..chunk.end];
        if (xorbs.items.len == 0 or !try xorbs.items[xorbs.items.len - 1].addHashedChunk(hash, chunk_data)) {
            try xorbs.append(allocator, .init(allocator));
            const added = try xorbs.items[xorbs.items.len - 1].addHashedChunk(hash, chunk_data);
            std.debug.assert(added);
        }
        const current = &xorbs.items[xorbs.items.len - 1];
        entry.value_ptr.* = .{
            .xorb_index = @intCast(xorbs.items.len - 1),
            .chunk_index = @intCast(current.chunks.items.len - 1),
        };
    }

    const xorb_hashes = try allocator.alloc(hashing.Hash, xorbs.items.len);
    errdefer allocator.free(xorb_hashes);
    for (xorbs.items, xorb_hashes) |*builder, *hash| hash.* = try builder.computeHash();

    const shard_data = try buildShard(allocator, file_hash, sha256, chunks, chunk_hashes, locations, xorbs.items, xorb_hashes);
    errdefer allocator.free(shard_data);

    const owned_xorbs = try xorbs.toOwnedSlice(allocator);
    return .{
        .allocator = allocator,
        .file_hash = file_hash,
        .sha256 = sha256,
        .total_size = data.len,
        .xorbs = owned_xorbs,
        .xorb_hashes = xorb_hashes,
        .shard = shard_data,
    };
}

fn buildShard(
    allocator: Allocator,
    file_hash: hashing.Hash,
    sha256: [32]u8,
    chunks: []const chunking.ChunkBoundary,
    chunk_hashes: []const hashing.Hash,
    locations: std.AutoHashMapUnmanaged(hashing.Hash, ChunkLocation),
    xorbs: []const xorb.XorbBuilder,
    xorb_hashes: []const hashing.Hash,
) ![]u8 {
    var builder = shard.ShardBuilder.init(allocator);
    defer builder.deinit();

    // Consecutive chunks stored next to each other in the same xorb share one term.
    var terms: std.ArrayList(shard.FileDataSequenceEntry) = .empty;
    defer terms.deinit(allocator);
    var verification: std.ArrayList(hashing.Hash) = .empty;
    defer verification.deinit(allocator);

    var term_xorb: u32 = undefined;
    var term_first_chunk: usize = 0;
    for (chunks, chunk_hashes, 0..) |chunk, hash, i| {
        const location = locations.get(hash).?;
        if (terms.items.len > 0 and location.xorb_index == term_xorb and
            location.chunk_index == terms.items[terms.items.len - 1].chunk_index_end)
        {
            const term = &terms.items[terms.items.len - 1];
            term.chunk_index_end += 1;
            term.unpacked_segment_size += @intCast(chunk.size());
            continue;
        }
        if (terms.items.len > 0) {
            try verification.append(allocator, shard.computeVerificationHash(chunk_hashes[term_first_chunk..i]));
        }
        try terms.append(allocator, .{
            .xorb_hash = xorb_hashes[location.xorb_index],
            .cas_flags = 0,
            .unpacked_segment_size = @intCast(chunk.size()),
            .chunk_index_start = location.chunk_index,
            .chunk_index_end = location.chunk_index + 1,
        });
        term_xorb = location.xorb_index;
        term_first_chunk = i;
    }
    if (terms.items.len > 0) {
        try verification.append(allocator, shard.computeVerificationHash(chunk_hashes[term_first_chunk..]));
    }

    try builder.addFile(.{
        .file_hash = file_hash,
        .entries = terms.items,
        .verification = verification.items,
        .sha256 = sha256,
    });

    // The first chunk of a file can always be looked up in the global index, the others only if their hash allows it.
    const first_chunk: ?ChunkLocation = if (chunk_hashes.len > 0) locations.get(chunk_hashes[0]).? else null;

    for (xorbs, xorb_hashes, 0..) |*xorb_builder, xorb_hash, xorb_index| {
        const entries = try allocator.alloc(shard.CasChunkSequenceEntry, xorb_builder.chunks.items.len);
        defer allocator.free(entries);

        var byte_offset: u32 = 0;
        for (xorb_builder.chunks.items, entries, 0..) |chunk, *entry, chunk_index| {
            const starts_file = if (first_chunk) |first|
                first.xorb_index == xorb_index and first.chunk_index == chunk_index
            else
                false;
            entry.* = .{
                .chunk_hash = chunk.hash,
                .byte_range_start = byte_offset,
                .unpacked_segment_size = @intCast(chunk.data.len),
                .flags = if (starts_file or hashing.isGlobalDedupEligible(chunk.hash)) constants.mdb_chunk_flag_global_dedup else 0,
                .reserved = 0,
            };
            byte_offset += @intCast(chunk.data.len);
        }

        // The server adds a footer to the xorb, so we can't know its stored size.
        try builder.addCasInfo(xorb_hash, entries, @intCast(xorb_builder.total_size), 0);
    }

    return builder.serializeForUpload();
}

pub fn uploadData(
    allocator: Allocator,
    cas: *cas_client.CasClient,
    data: []const u8,
) !UploadResult {
    return uploadDataWithOptions(allocator, cas, data, .lz4, .gearhash);
}

pub fn uploadDataWithCompression(
    allocator: Allocator,
    cas: *cas_client.CasClient,
    data: []const u8,
    compression_type: constants.CompressionType,
) !UploadResult {
    return uploadDataWithOptions(allocator, cas, data, compression_type, .gearhash);
}

/// Upload `data` as one file.
/// Xorbs are compressed and sent one at a time, so only one of them is in memory at once.
pub fn uploadDataWithOptions(
    allocator: Allocator,
    cas: *cas_client.CasClient,
    data: []const u8,
    compression_type: constants.CompressionType,
    chunking_algorithm: chunking.ChunkingAlgorithm,
) !UploadResult {
    var plan = try planUpload(allocator, data, chunking_algorithm);
    defer plan.deinit();

    for (plan.xorbs, plan.xorb_hashes) |*builder, xorb_hash| {
        const serialized = try builder.serialize(compression_type);
        defer allocator.free(serialized);
        _ = try cas.uploadXorb(xorb_hash, serialized);
    }
    _ = try cas.uploadShard(plan.shard);

    return .{
        .file_hash = plan.file_hash,
        .file_hash_hex = hashing.hashToHex(plan.file_hash),
        .sha256 = plan.sha256,
        .total_size = plan.total_size,
    };
}

fn xofData(allocator: Allocator, seed: []const u8, len: usize) ![]u8 {
    const data = try allocator.alloc(u8, len);
    std.crypto.hash.Blake3.hash(seed, data, .{});
    return data;
}

fn record(comptime T: type, data: []const u8, index: usize) T {
    return std.mem.bytesToValue(T, data[index * constants.mdb_entry_size ..][0..constants.mdb_entry_size]);
}

test "upload plan matches the reference implementation" {
    const allocator = std.testing.allocator;
    const data = try xofData(allocator, "zig-xet upload test", 2_500_000);
    defer allocator.free(data);

    var plan = try planUpload(allocator, data, .gearhash);
    defer plan.deinit();

    // Both values come from the Python reference implementation of draft-denis-xet.
    try std.testing.expectEqualStrings(
        "5e9334863ef94ff6a0180af80114ec134ca6a6d1f68ce43ae3d8095088f9b28f",
        &hashing.hashToHex(plan.file_hash),
    );
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(plan.shard, &digest, .{});
    try std.testing.expectEqualStrings(
        "23db78de4397b1af5cdddbf0fcbc33619828be232fe61d007ee3f473bba3be84",
        &std.fmt.bytesToHex(digest, .lower),
    );
}

test "upload plan for empty data registers an empty file" {
    const allocator = std.testing.allocator;
    var plan = try planUpload(allocator, "", .gearhash);
    defer plan.deinit();

    try std.testing.expectEqual(0, plan.xorbs.len);
    try std.testing.expect(std.mem.allEqual(u8, &plan.file_hash, 0));
    try std.testing.expectEqual(5 * constants.mdb_entry_size, plan.shard.len);

    const file_header = record(shard.FileDataSequenceHeader, plan.shard, 1);
    try std.testing.expectEqual(0, file_header.entry_count);
    try std.testing.expectEqual(
        constants.mdb_file_flag_with_verification | constants.mdb_file_flag_with_metadata_ext,
        file_header.file_flags,
    );
    const metadata = record(shard.FileMetadataExt, plan.shard, 2);
    try std.testing.expectEqualStrings(
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        &hashing.hashToHex(metadata.sha256_hash),
    );
}

test "repeated chunks are stored once and the terms rebuild the data" {
    const allocator = std.testing.allocator;
    const a = try xofData(allocator, "block a", 700 * 1024);
    defer allocator.free(a);
    const b = try xofData(allocator, "block b", 300 * 1024);
    defer allocator.free(b);
    const data = try std.mem.concat(allocator, u8, &.{ a, b, a, a[0..200_000] });
    defer allocator.free(data);

    var plan = try planUpload(allocator, data, .gearhash);
    defer plan.deinit();

    try std.testing.expectEqual(1, plan.xorbs.len);
    try std.testing.expect(plan.xorbs[0].total_size < data.len);

    const file_header = record(shard.FileDataSequenceHeader, plan.shard, 1);
    const term_count = file_header.entry_count;
    try std.testing.expect(term_count > 1);

    var rebuilt: std.ArrayList(u8) = .empty;
    defer rebuilt.deinit(allocator);
    const stored = plan.xorbs[0].chunks.items;
    for (0..term_count) |i| {
        const term = record(shard.FileDataSequenceEntry, plan.shard, 2 + i);
        try std.testing.expectEqualSlices(u8, &plan.xorb_hashes[0], &term.xorb_hash);

        var hashes: std.ArrayList(hashing.Hash) = .empty;
        defer hashes.deinit(allocator);
        const term_start = rebuilt.items.len;
        for (stored[term.chunk_index_start..term.chunk_index_end]) |chunk| {
            try rebuilt.appendSlice(allocator, chunk.data);
            try hashes.append(allocator, chunk.hash);
        }
        try std.testing.expectEqual(term.unpacked_segment_size, rebuilt.items.len - term_start);

        const check = record(shard.FileVerificationEntry, plan.shard, 2 + term_count + i);
        try std.testing.expectEqualSlices(u8, &shard.computeVerificationHash(hashes.items), &check.range_hash);
    }
    try std.testing.expectEqualSlices(u8, data, rebuilt.items);

    // After the file block: metadata extension, bookend, then the CAS block.
    const cas_header = record(shard.CasChunkSequenceHeader, plan.shard, 2 + 2 * term_count + 2);
    try std.testing.expectEqual(stored.len, cas_header.entry_count);
    try std.testing.expectEqual(0, cas_header.serialized_xorb_size);
    const first_chunk = record(shard.CasChunkSequenceEntry, plan.shard, 2 + 2 * term_count + 3);
    try std.testing.expectEqual(constants.mdb_chunk_flag_global_dedup, first_chunk.flags);
}
