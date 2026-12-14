//! File reconstruction from the XET CAS.
//!
//! Reconstructing a file involves:
//! 1. Query CAS for file reconstruction information (terms and fetch_info)
//! 2. For each term, download the xorb from the fetch_info URL
//! 3. Extract the specified chunk range from the xorb
//! 4. Assemble chunks in order to reconstruct the file
//!
//! Note: FileReconstructor is only available on platforms with network support (not WASM)

const std = @import("std");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;

const ProgressCallback = @import("progress.zig").ProgressCallback;

const has_network = builtin.target.os.tag != .wasi;
const cas_client = if (has_network) @import("cas_client.zig") else struct {};
const parallel_fetcher = if (has_network) @import("parallel_fetcher.zig") else struct {};

// Only compile FileReconstructor on non-WASM targets
pub const FileReconstructor = if (has_network) struct {
    allocator: Allocator,
    cas: *cas_client.CasClient,

    pub fn init(allocator: Allocator, cas: *cas_client.CasClient) FileReconstructor {
        return .{
            .allocator = allocator,
            .cas = cas,
        };
    }

    /// Reconstruct a file from its hash
    /// Returns the complete file data
    pub fn reconstructFile(self: *FileReconstructor, file_hash: [32]u8) ![]u8 {
        var recon = try self.cas.getReconstruction(file_hash, null);
        defer recon.deinit();

        const total_size = std.math.cast(usize, recon.totalLength()) orelse return error.FileTooLarge;
        const result = try self.allocator.alloc(u8, total_size);
        errdefer self.allocator.free(result);

        var offset: usize = 0;
        for (recon.terms) |term| {
            const chunk_data = try cas_client.fetchTerm(self.allocator, &self.cas.http_client, term);
            defer self.allocator.free(chunk_data);

            @memcpy(result[offset..][0..chunk_data.len], chunk_data);
            offset += chunk_data.len;
        }

        return result;
    }

    /// Return bytes [start, end) of a file.
    /// A range that runs past the end of the file stops there, and a start past the end fails with RangeNotSatisfiable.
    pub fn reconstructRange(
        self: *FileReconstructor,
        file_hash: [32]u8,
        start: u64,
        end: u64,
    ) ![]u8 {
        if (start >= end) return self.allocator.alloc(u8, 0);

        var recon = try self.cas.getReconstruction(
            file_hash,
            .{ .start = start, .end = end - 1 },
        );
        defer recon.deinit();

        // Only allocate what the file actually has, not what was asked for.
        const available = recon.totalLength() -| recon.offset_into_first_range;
        const result_len = std.math.cast(usize, @min(end - start, available)) orelse return error.RangeTooLarge;
        const result = try self.allocator.alloc(u8, result_len);
        errdefer self.allocator.free(result);

        var pending_skip = std.math.cast(usize, recon.offset_into_first_range) orelse return error.OffsetTooLarge;
        var remaining = result_len;
        var result_offset: usize = 0;

        for (recon.terms) |term| {
            const chunk_data = try cas_client.fetchTerm(self.allocator, &self.cas.http_client, term);
            defer self.allocator.free(chunk_data);

            copyTermIntoRange(result, chunk_data, &pending_skip, &result_offset, &remaining);
            if (remaining == 0) break;
        }

        if (remaining != 0) return error.SizeMismatch;
        return result;
    }

    /// Stream reconstruction - reconstruct file and write to writer
    /// progress: Optional callback invoked after each term is written
    pub fn reconstructStream(
        self: *FileReconstructor,
        file_hash: [32]u8,
        writer: *std.Io.Writer,
        progress: ?ProgressCallback,
    ) !void {
        var recon = try self.cas.getReconstruction(file_hash, null);
        defer recon.deinit();

        const total = recon.totalLength();
        if (progress) |p| p.report(0, total);

        var completed: u64 = 0;
        for (recon.terms) |term| {
            const chunk_data = try cas_client.fetchTerm(self.allocator, &self.cas.http_client, term);
            defer self.allocator.free(chunk_data);

            try writer.writeAll(chunk_data);

            completed += chunk_data.len;
            if (progress) |p| p.report(completed, total);
        }
    }

    /// Parallel stream reconstruction - reconstruct file and write to writer using parallel fetching
    /// compute_hashes: Whether to compute hashes during fetching
    /// progress: Optional callback invoked as chunks finish fetching
    pub fn reconstructStreamParallel(
        self: *FileReconstructor,
        file_hash: [32]u8,
        writer: *std.Io.Writer,
        compute_hashes: bool,
        progress: ?ProgressCallback,
    ) !void {
        var recon = try self.cas.getReconstruction(file_hash, null);
        defer recon.deinit();

        var fetcher = parallel_fetcher.ParallelFetcher.init(
            self.allocator,
            &self.cas.http_client,
            compute_hashes,
        );

        try fetcher.fetchAndWrite(recon, writer, progress);
    }
} else struct {};

fn copyTermIntoRange(
    result: []u8,
    term_data: []const u8,
    pending_skip: *usize,
    result_offset: *usize,
    remaining: *usize,
) void {
    if (remaining.* == 0) return;

    var slice = term_data;
    if (pending_skip.* != 0) {
        const skip = @min(pending_skip.*, slice.len);
        slice = slice[skip..];
        pending_skip.* -= skip;
        if (slice.len == 0) return;
    }

    const to_copy = @min(slice.len, remaining.*);
    @memcpy(result[result_offset.*..][0..to_copy], slice[0..to_copy]);
    result_offset.* += to_copy;
    remaining.* -= to_copy;
}

test "copyTermIntoRange applies skip and truncation" {
    var buffer: [5]u8 = undefined;
    var result = buffer[0..];
    var pending_skip: usize = 3;
    var result_offset: usize = 0;
    var remaining: usize = result.len;

    const term_a = "abcdef";
    copyTermIntoRange(result, term_a, &pending_skip, &result_offset, &remaining);
    try std.testing.expectEqual(0, pending_skip);
    try std.testing.expectEqual(3, result_offset);
    try std.testing.expectEqual(2, remaining);
    try std.testing.expectEqualSlices(u8, "def", result[0..result_offset]);

    const term_b = "ghij";
    copyTermIntoRange(result, term_b, &pending_skip, &result_offset, &remaining);
    try std.testing.expectEqual(0, remaining);
    try std.testing.expectEqualSlices(u8, "defgh", result[0..result_offset]);
}
