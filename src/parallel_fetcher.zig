//! Parallel chunk fetcher using Io.Group
//!
//! This module provides parallel downloading, decompression, and hashing of chunks
//! using std.Io.Group.concurrent for true concurrent I/O operations.

const std = @import("std");
const Allocator = std.mem.Allocator;
const cas_client = @import("cas_client.zig");
const http_proxy = @import("http_proxy.zig");
const hashing = @import("hashing.zig");
const ProgressCallback = @import("progress.zig").ProgressCallback;

/// Result of chunk processing
pub const ChunkResult = struct {
    data: []u8,
    hash: ?hashing.Hash,
    index: usize,
    allocator: Allocator,

    pub fn deinit(self: *ChunkResult) void {
        self.allocator.free(self.data);
    }
};

/// Context for a single chunk fetch operation
const ChunkFetchContext = struct {
    allocator: Allocator,
    io: std.Io,
    http_client: *http_proxy.Client,
    term: cas_client.ReconstructionTerm,
    index: usize,
    compute_hashes: bool,
    results: []?ChunkResult,
    mutex: *std.Io.Mutex,
    error_occurred: *std.atomic.Value(bool),
    first_error: *?anyerror,
    error_mutex: *std.Io.Mutex,
    progress: ?ProgressCallback,
    /// Guarded by progress_mutex.
    completed_bytes: *u64,
    total_bytes: u64,
    progress_mutex: *std.Io.Mutex,
};

/// Process a single chunk - called concurrently via Io.Group
fn processChunk(ctx: *ChunkFetchContext) void {
    if (ctx.error_occurred.load(.acquire)) return;

    const chunk_data = cas_client.fetchTerm(ctx.allocator, ctx.http_client, ctx.term) catch |err| {
        ctx.error_mutex.lockUncancelable(ctx.io);
        defer ctx.error_mutex.unlock(ctx.io);

        if (ctx.first_error.* == null) {
            ctx.first_error.* = err;
        }
        ctx.error_occurred.store(true, .release);
        return;
    };

    const result: ChunkResult = .{
        .data = chunk_data,
        .hash = if (ctx.compute_hashes) hashing.computeDataHash(chunk_data) else null,
        .index = ctx.index,
        .allocator = ctx.allocator,
    };
    {
        ctx.mutex.lockUncancelable(ctx.io);
        defer ctx.mutex.unlock(ctx.io);
        ctx.results[ctx.index] = result;
    }

    if (ctx.progress) |p| {
        ctx.progress_mutex.lockUncancelable(ctx.io);
        defer ctx.progress_mutex.unlock(ctx.io);
        ctx.completed_bytes.* += chunk_data.len;
        p.report(ctx.completed_bytes.*, ctx.total_bytes);
    }
}

/// Parallel chunk fetcher using Io.Group
pub const ParallelFetcher = struct {
    allocator: Allocator,
    io: std.Io,
    http_client: *http_proxy.Client,
    compute_hashes: bool,

    pub fn init(
        allocator: Allocator,
        http_client: *http_proxy.Client,
        compute_hashes: bool,
    ) ParallelFetcher {
        return .{
            .allocator = allocator,
            .io = http_client.io,
            .http_client = http_client,
            .compute_hashes = compute_hashes,
        };
    }

    /// Fetch all chunks in parallel and return results in order
    /// progress: Optional callback invoked as chunks finish fetching
    pub fn fetchAll(
        self: *ParallelFetcher,
        recon: cas_client.ReconstructionResponse,
        progress: ?ProgressCallback,
    ) ![]ChunkResult {
        const terms = recon.terms;
        if (terms.len == 0) {
            return &[_]ChunkResult{};
        }

        const results = try self.allocator.alloc(?ChunkResult, terms.len);
        defer self.allocator.free(results);
        @memset(results, null);

        var mutex: std.Io.Mutex = .init;
        var error_occurred = std.atomic.Value(bool).init(false);
        var first_error: ?anyerror = null;
        var error_mutex: std.Io.Mutex = .init;

        const total_bytes = recon.totalLength();
        var completed_bytes: u64 = 0;
        var progress_mutex: std.Io.Mutex = .init;
        if (progress) |p| p.report(0, total_bytes);

        const contexts = try self.allocator.alloc(ChunkFetchContext, terms.len);
        defer self.allocator.free(contexts);

        for (terms, contexts, 0..) |term, *ctx, i| {
            ctx.* = .{
                .allocator = self.allocator,
                .io = self.io,
                .http_client = self.http_client,
                .term = term,
                .index = i,
                .compute_hashes = self.compute_hashes,
                .results = results,
                .mutex = &mutex,
                .error_occurred = &error_occurred,
                .first_error = &first_error,
                .error_mutex = &error_mutex,
                .progress = progress,
                .completed_bytes = &completed_bytes,
                .total_bytes = total_bytes,
                .progress_mutex = &progress_mutex,
            };
        }

        var group: std.Io.Group = .init;

        for (contexts) |*ctx| {
            group.concurrent(self.io, processChunk, .{ctx}) catch |err| {
                switch (err) {
                    error.ConcurrencyUnavailable => {
                        processChunk(ctx);
                    },
                }
            };
        }

        group.await(self.io) catch unreachable;

        if (error_occurred.load(.acquire)) {
            for (results) |*opt_result| {
                if (opt_result.*) |*result| {
                    result.deinit();
                }
            }
            return first_error orelse error.UnknownError;
        }

        errdefer for (results) |*opt_result| {
            if (opt_result.*) |*result| result.deinit();
        };

        const ordered_results = try self.allocator.alloc(ChunkResult, terms.len);
        errdefer self.allocator.free(ordered_results);

        for (results, ordered_results) |opt_result, *ordered| {
            ordered.* = opt_result orelse return error.MissingResult;
        }

        return ordered_results;
    }

    /// Fetch all chunks and write directly to writer
    /// progress: Optional callback invoked as chunks finish fetching
    pub fn fetchAndWrite(
        self: *ParallelFetcher,
        recon: cas_client.ReconstructionResponse,
        writer: *std.Io.Writer,
        progress: ?ProgressCallback,
    ) !void {
        const results = try self.fetchAll(recon, progress);
        defer {
            for (results) |*result| result.deinit();
            self.allocator.free(results);
        }

        for (results) |result| {
            try writer.writeAll(result.data);
        }
    }
};
