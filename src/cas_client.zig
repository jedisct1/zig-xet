//! HTTP client for the XET Content-Addressable Storage API:
//! authentication with Hugging Face Hub tokens, file reconstruction queries,
//! chunk deduplication queries, xorb and shard uploads, and classification
//! of errors as retryable or non-retryable.

const std = @import("std");
const Allocator = std.mem.Allocator;
const hashing = @import("hashing.zig");
const http_proxy = @import("http_proxy.zig");
const xorb = @import("xorb.zig");

/// Read a full HTTP response body, transparently decompressing gzip/deflate.
///
/// Zig's HTTP client advertises `accept-encoding: gzip` by default, so the Hub
/// may return a compressed body that `response.reader()` would hand back as-is;
/// reading text or JSON has to go through this path. `max_bytes` caps the result.
pub fn readBodyDecompressing(
    response: *std.http.Client.Response,
    allocator: Allocator,
    max_bytes: usize,
) ![]u8 {
    var transfer_buffer: [16 * 1024]u8 = undefined;
    var decompress_buffer: [std.compress.flate.max_window_len]u8 = undefined;
    var decompress: std.http.Decompress = undefined;
    var reader = response.readerDecompressing(&transfer_buffer, &decompress, &decompress_buffer);
    return reader.allocRemaining(allocator, std.Io.Limit.limited(max_bytes));
}

/// HTTP error classification
pub const ErrorClass = enum {
    retryable,
    non_retryable,
};

/// CAS API error types
pub const CasError = error{
    BadRequest, // 400
    Unauthorized, // 401
    Forbidden, // 403
    NotFound, // 404
    RangeNotSatisfiable, // 416
    TooManyRequests, // 429
    InternalServerError, // 500
    NotImplemented, // 501
    ServiceUnavailable, // 503
    GatewayTimeout, // 504
    NetworkError,
    InvalidResponse,
    OutOfMemory,
};

/// Classification of HTTP errors
pub fn classifyError(err: CasError) ErrorClass {
    return switch (err) {
        error.TooManyRequests,
        error.InternalServerError,
        error.ServiceUnavailable,
        error.GatewayTimeout,
        error.NetworkError,
        => .retryable,

        else => .non_retryable,
    };
}

/// Convert HTTP status code to CasError
fn statusToError(status: std.http.Status) CasError {
    return switch (status) {
        .bad_request => error.BadRequest,
        .unauthorized => error.Unauthorized,
        .forbidden => error.Forbidden,
        .not_found => error.NotFound,
        .range_not_satisfiable => error.RangeNotSatisfiable,
        .too_many_requests => error.TooManyRequests,
        .internal_server_error => error.InternalServerError,
        .not_implemented => error.NotImplemented,
        .service_unavailable => error.ServiceUnavailable,
        .gateway_timeout => error.GatewayTimeout,
        else => error.InvalidResponse,
    };
}

/// Chunk indices [start, end) within a xorb.
pub const ChunkRange = struct {
    start: u32,
    end: u32,
};

/// Inclusive byte range, as in an HTTP Range header.
pub const ByteRange = struct {
    start: u64,
    end: u64,

    /// The number of bytes in the range, or null if it is reversed or can't be requested.
    pub fn len(self: ByteRange) ?u64 {
        if (self.start > self.end or self.end == std.math.maxInt(u64)) return null;
        return self.end - self.start + 1;
    }

    /// Format as the value of a Range header.
    pub fn format(self: ByteRange, writer: *std.Io.Writer) std.Io.Writer.Error!void {
        try writer.print("bytes={d}-{d}", .{ self.start, self.end });
    }
};

/// Where to download a range of chunks of a xorb.
pub const FetchInfo = struct {
    range: ChunkRange,
    url: []const u8,
    url_range: ByteRange,
};

/// A run of chunks from one xorb, making up part of a file.
pub const ReconstructionTerm = struct {
    hash: hashing.Hash,
    unpacked_length: u32,
    range: ChunkRange,
    /// Where to download the chunks from. It covers at least `range`.
    fetch_info: FetchInfo,
};

const ReconstructionJson = struct {
    offset_into_first_range: u64 = 0,
    terms: []const struct { hash: []const u8, unpacked_length: u32, range: ChunkRange },
    /// Sent by version 1 of the API, with one URL per range.
    fetch_info: std.json.ArrayHashMap([]const FetchInfo) = .{},
    /// Sent by version 2, where several ranges can share a URL.
    xorbs: std.json.ArrayHashMap([]const struct {
        url: []const u8,
        ranges: []const struct { chunks: ChunkRange, bytes: ByteRange },
    }) = .{},
};

pub const ReconstructionResponse = struct {
    /// Bytes to skip at the start of the first term, for range queries.
    offset_into_first_range: u64,
    terms: []const ReconstructionTerm,
    json: std.json.Parsed(ReconstructionJson),

    pub fn deinit(self: *ReconstructionResponse) void {
        self.json.deinit();
    }

    pub fn totalLength(self: ReconstructionResponse) u64 {
        var total: u64 = 0;
        for (self.terms) |term| total += term.unpacked_length;
        return total;
    }
};

/// Parse a JSON response, ignoring fields we don't use.
/// Anything missing, mistyped or out of range is reported as error.InvalidResponse.
pub fn parseJson(comptime T: type, allocator: Allocator, body: []const u8) !std.json.Parsed(T) {
    return std.json.parseFromSlice(T, allocator, body, .{
        .ignore_unknown_fields = true,
        .allocate = .alloc_always,
    }) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => error.InvalidResponse,
    };
}

fn parseReconstruction(allocator: Allocator, body: []const u8) !ReconstructionResponse {
    var json = try parseJson(ReconstructionJson, allocator, body);
    errdefer json.deinit();

    const arena = json.arena.allocator();
    for (json.value.xorbs.map.keys(), json.value.xorbs.map.values()) |key, fetches| {
        var infos: std.ArrayList(FetchInfo) = .empty;
        for (fetches) |fetch| {
            for (fetch.ranges) |range| {
                try infos.append(arena, .{ .range = range.chunks, .url = fetch.url, .url_range = range.bytes });
            }
        }
        try json.value.fetch_info.map.put(arena, key, infos.items);
    }

    // Keys are xorb hashes in hex, decoded here so that their case doesn't matter.
    var fetch_infos: std.AutoHashMapUnmanaged(hashing.Hash, []const FetchInfo) = .empty;
    defer fetch_infos.deinit(allocator);
    for (json.value.fetch_info.map.keys(), json.value.fetch_info.map.values()) |key, infos| {
        for (infos) |info| {
            if (info.range.start >= info.range.end or info.url_range.len() == null) return error.InvalidResponse;
        }
        try fetch_infos.put(allocator, hashing.hexToHash(key) catch return error.InvalidResponse, infos);
    }

    const terms = try arena.alloc(ReconstructionTerm, json.value.terms.len);
    for (json.value.terms, terms) |json_term, *term| {
        const range = json_term.range;
        if (range.start >= range.end) return error.InvalidResponse;
        const hash = hashing.hexToHash(json_term.hash) catch return error.InvalidResponse;
        const candidates = fetch_infos.get(hash) orelse return error.InvalidResponse;
        const fetch_info = for (candidates) |info| {
            if (info.range.start <= range.start and range.end <= info.range.end) break info;
        } else return error.InvalidResponse;

        term.* = .{
            .hash = hash,
            .unpacked_length = json_term.unpacked_length,
            .range = range,
            .fetch_info = fetch_info,
        };
    }

    const offset = json.value.offset_into_first_range;
    if (offset != 0 and (terms.len == 0 or offset >= terms[0].unpacked_length)) return error.InvalidResponse;

    return .{
        .offset_into_first_range = offset,
        .terms = terms,
        .json = json,
    };
}

/// Download `url`, or just `byte_range` of it.
///
/// Some servers answer a range request with a plain 200, sending either the requested bytes or the whole object.
/// In the second case the requested part is cut out, so the caller always gets exactly what it asked for.
pub fn fetchUrl(
    allocator: Allocator,
    http_client: *http_proxy.Client,
    url: []const u8,
    byte_range: ?ByteRange,
) ![]u8 {
    var range_header_buf: [64]u8 = undefined;
    var extra_headers_storage: [1]std.http.Header = undefined;
    var extra_headers_count: usize = 0;

    if (byte_range) |r| {
        if (r.len() == null) return error.InvalidRange;
        extra_headers_storage[0] = .{ .name = "Range", .value = try std.fmt.bufPrint(&range_header_buf, "{f}", .{r}) };
        extra_headers_count = 1;
    }

    const uri = try std.Uri.parse(url);
    var req = try http_client.request(.GET, uri, .{
        .extra_headers = extra_headers_storage[0..extra_headers_count],
    });
    defer req.deinit();

    try req.sendBodiless();
    var response = try req.receiveHead(&.{});

    const status = response.head.status;
    if (status != .ok and status != .partial_content) return statusToError(status);

    // A xorb is at most 64 MiB of chunk data, plus chunk headers and the footer.
    var reader = response.reader(&.{});
    const body = try reader.allocRemaining(allocator, .limited(80 * 1024 * 1024));

    const r = byte_range orelse return body;
    errdefer allocator.free(body);
    const len = std.math.cast(usize, r.len().?) orelse return error.InvalidResponse;
    if (body.len == len) return body;
    if (status == .partial_content) return error.InvalidResponse;

    const start = std.math.cast(usize, r.start) orelse return error.InvalidResponse;
    if (body.len < start or body.len - start < len) return error.InvalidResponse;
    const part = try allocator.dupe(u8, body[start..][0..len]);
    allocator.free(body);
    return part;
}

/// Download and decode the chunks of one reconstruction term.
/// A 403 usually means the presigned URL expired, and the reconstruction should be requested again.
pub fn fetchTerm(allocator: Allocator, http_client: *http_proxy.Client, term: ReconstructionTerm) ![]u8 {
    const info = term.fetch_info;
    const data = try fetchUrl(allocator, http_client, info.url, info.url_range);
    defer allocator.free(data);

    var reader = xorb.XorbReader.init(allocator, data);
    return reader.extractChunkRange(term.range.start - info.range.start, term.range.end - info.range.start, term.unpacked_length);
}

/// Xorb upload response
pub const XorbUploadResponse = struct {
    was_inserted: bool,
};

/// Shard upload response
pub const ShardUploadResponse = struct {
    /// 0 if the shard was already known, 1 if it was registered.
    /// Version 2 of the API doesn't say, so it's always 1 there.
    result: u8,
};

const ShardUploadEvent = struct {
    type: []const u8,
    retryable: bool = false,
};

/// The server says 200 before it even looks at the shard, so we have to wait for the last event to know if it was accepted.
fn readShardUploadEvents(allocator: Allocator, reader: *std.Io.Reader) !void {
    while (try reader.takeDelimiter('\n')) |line| {
        if (line.len == 0) continue;
        const event = try parseJson(ShardUploadEvent, allocator, line);
        defer event.deinit();

        if (std.mem.eql(u8, event.value.type, "result")) return;
        if (std.mem.eql(u8, event.value.type, "error")) {
            return if (event.value.retryable) error.InternalServerError else error.BadRequest;
        }
    }
    return error.InvalidResponse;
}

const ApiVersion = enum { v1, v2 };

/// CAS Client
pub const CasClient = struct {
    allocator: Allocator,
    cas_url: []const u8,
    access_token: []const u8,
    http_client: http_proxy.Client,

    pub fn init(
        allocator: Allocator,
        io: std.Io,
        environ: std.process.Environ,
        cas_url: []const u8,
        access_token: []const u8,
    ) !CasClient {
        const cas_url_owned = try allocator.dupe(u8, cas_url);
        errdefer allocator.free(cas_url_owned);
        const access_token_owned = try allocator.dupe(u8, access_token);
        errdefer allocator.free(access_token_owned);

        return CasClient{
            .allocator = allocator,
            .cas_url = cas_url_owned,
            .access_token = access_token_owned,
            .http_client = try http_proxy.Client.init(allocator, io, environ),
        };
    }

    pub fn deinit(self: *CasClient) void {
        self.allocator.free(self.cas_url);
        self.allocator.free(self.access_token);
        self.http_client.deinit();
    }

    fn makeAuthHeader(self: *CasClient) ![]u8 {
        return try std.fmt.allocPrint(self.allocator, "Bearer {s}", .{self.access_token});
    }

    /// Ask which xorb chunks make up a file, or just `range` of it.
    pub fn getReconstruction(
        self: *CasClient,
        file_hash: [32]u8,
        range: ?ByteRange,
    ) !ReconstructionResponse {
        return self.requestReconstruction(.v2, file_hash, range) catch |err| switch (err) {
            // Either the file doesn't exist, or the server only knows version 1.
            error.NotFound, error.NotImplemented => self.requestReconstruction(.v1, file_hash, range),
            else => err,
        };
    }

    fn requestReconstruction(
        self: *CasClient,
        version: ApiVersion,
        file_hash: [32]u8,
        range: ?ByteRange,
    ) !ReconstructionResponse {
        const hash_hex = hashing.hashToHex(file_hash);

        const url = try std.fmt.allocPrint(
            self.allocator,
            "{s}/{t}/reconstructions/{s}",
            .{ self.cas_url, version, &hash_hex },
        );
        defer self.allocator.free(url);

        const auth_header = try self.makeAuthHeader();
        defer self.allocator.free(auth_header);

        var range_header_buf: [64]u8 = undefined;
        var extra_headers_storage: [2]std.http.Header = undefined;
        var extra_headers_count: usize = 1;
        extra_headers_storage[0] = .{ .name = "Authorization", .value = auth_header };

        if (range) |r| {
            if (r.len() == null) return error.InvalidRange;
            extra_headers_storage[1] = .{ .name = "Range", .value = try std.fmt.bufPrint(&range_header_buf, "{f}", .{r}) };
            extra_headers_count = 2;
        }

        const uri = try std.Uri.parse(url);
        var req = try self.http_client.request(.GET, uri, .{
            .extra_headers = extra_headers_storage[0..extra_headers_count],
        });
        defer req.deinit();

        try req.sendBodiless();
        var response = try req.receiveHead(&.{});

        if (response.head.status != .ok) {
            return statusToError(response.head.status);
        }

        const body = try readBodyDecompressing(&response, self.allocator, 10 * 1024 * 1024);
        defer self.allocator.free(body);

        return parseReconstruction(self.allocator, body);
    }

    /// Look up a chunk in the global deduplication index.
    /// Returns a shard listing xorbs that contain it (see shard.ShardReader), or null if the server doesn't know the chunk.
    ///
    /// Only the first chunk of a file and chunks that pass hashing.isGlobalDedupEligible are worth asking about.
    pub fn queryChunkDedupe(
        self: *CasClient,
        chunk_hash: [32]u8,
    ) !?[]u8 {
        const hash_hex = hashing.hashToHex(chunk_hash);

        const url = try std.fmt.allocPrint(
            self.allocator,
            "{s}/v1/chunks/default/{s}",
            .{ self.cas_url, &hash_hex },
        );
        defer self.allocator.free(url);

        const auth_header = try self.makeAuthHeader();
        defer self.allocator.free(auth_header);

        const extra_headers = [_]std.http.Header{
            .{ .name = "Authorization", .value = auth_header },
        };

        const uri = try std.Uri.parse(url);
        var req = try self.http_client.request(.GET, uri, .{
            .extra_headers = &extra_headers,
        });
        defer req.deinit();

        try req.sendBodiless();
        var response = try req.receiveHead(&.{});

        if (response.head.status == .not_found) return null;
        if (response.head.status != .ok) {
            return statusToError(response.head.status);
        }

        var reader = response.reader(&.{});
        // Use 80 MB limit to allow for protocol overhead while still protecting against excessive memory usage
        // The protocol specifies 64 MiB max for content, but we need headroom for HTTP headers/overhead
        const shard_data = try reader.allocRemaining(self.allocator, .limited(80 * 1024 * 1024));
        return shard_data;
    }

    /// Upload Xorb to CAS
    pub fn uploadXorb(
        self: *CasClient,
        xorb_hash: [32]u8,
        xorb_data: []const u8,
    ) !XorbUploadResponse {
        const hash_hex = hashing.hashToHex(xorb_hash);

        const url = try std.fmt.allocPrint(
            self.allocator,
            "{s}/v1/xorbs/default/{s}",
            .{ self.cas_url, &hash_hex },
        );
        defer self.allocator.free(url);

        const auth_header = try self.makeAuthHeader();
        defer self.allocator.free(auth_header);

        const extra_headers = [_]std.http.Header{
            .{ .name = "Authorization", .value = auth_header },
        };

        const uri = try std.Uri.parse(url);
        var req = try self.http_client.request(.POST, uri, .{
            .extra_headers = &extra_headers,
            .headers = .{
                .content_type = .{ .override = "application/octet-stream" },
            },
        });
        defer req.deinit();
        // The server may have hung up, and trying again on the same connection would fail too.
        errdefer if (req.connection) |connection| {
            connection.closing = true;
        };

        req.transfer_encoding = .{ .content_length = xorb_data.len };
        var req_body = try req.sendBodyUnflushed(&.{});
        try req_body.writer.writeAll(xorb_data);
        try req_body.end();
        try req.connection.?.flush();
        var response = try req.receiveHead(&.{});

        if (response.head.status != .ok) {
            return statusToError(response.head.status);
        }

        var reader = response.reader(&.{});
        const body = try reader.allocRemaining(self.allocator, .limited(1024));
        defer self.allocator.free(body);

        const parsed = try parseJson(XorbUploadResponse, self.allocator, body);
        defer parsed.deinit();
        return parsed.value;
    }

    /// Upload Shard to CAS
    pub fn uploadShard(
        self: *CasClient,
        shard_data: []const u8,
    ) !ShardUploadResponse {
        return self.sendShard(.v2, shard_data) catch |err| switch (err) {
            // Servers that only know version 1 may also hang up in the middle of a large shard.
            error.NotFound, error.NotImplemented, error.WriteFailed => self.sendShard(.v1, shard_data),
            else => err,
        };
    }

    fn sendShard(
        self: *CasClient,
        version: ApiVersion,
        shard_data: []const u8,
    ) !ShardUploadResponse {
        const url = try std.fmt.allocPrint(
            self.allocator,
            "{s}/{t}/shards",
            .{ self.cas_url, version },
        );
        defer self.allocator.free(url);

        const auth_header = try self.makeAuthHeader();
        defer self.allocator.free(auth_header);

        const extra_headers = [_]std.http.Header{
            .{ .name = "Authorization", .value = auth_header },
        };

        const uri = try std.Uri.parse(url);
        var req = try self.http_client.request(.POST, uri, .{
            .extra_headers = &extra_headers,
            .headers = .{
                .accept_encoding = .{ .override = "identity" }, // So that we can read events as they come.
                .content_type = .{ .override = "application/octet-stream" },
            },
        });
        defer req.deinit();
        // The server may have hung up, and trying version 1 on the same connection would fail too.
        errdefer if (req.connection) |connection| {
            connection.closing = true;
        };

        req.transfer_encoding = .{ .content_length = shard_data.len };
        var req_body = try req.sendBodyUnflushed(&.{});
        try req_body.writer.writeAll(shard_data);
        try req_body.end();
        try req.connection.?.flush();
        var response = try req.receiveHead(&.{});

        if (response.head.status != .ok) {
            return statusToError(response.head.status);
        }

        if (version == .v2) {
            const buffer = try self.allocator.alloc(u8, 1024 * 1024); // For a single event, same limit as xet-core.
            defer self.allocator.free(buffer);
            try readShardUploadEvents(self.allocator, response.reader(buffer));
            return .{ .result = 1 };
        }

        var reader = response.reader(&.{});
        const body = try reader.allocRemaining(self.allocator, .limited(1024));
        defer self.allocator.free(body);

        const parsed = try parseJson(ShardUploadResponse, self.allocator, body);
        defer parsed.deinit();
        return parsed.value;
    }
};

test "parseReconstruction extracts terms and finds their fetch info" {
    const allocator = std.testing.allocator;

    // Keys are matched by hash value, whatever the case of their hex.
    const body =
        \\{
        \\  "offset_into_first_range": 42,
        \\  "terms": [
        \\    {
        \\      "hash": "cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6",
        \\      "unpacked_length": 1000,
        \\      "range": { "start": 2, "end": 5 }
        \\    }
        \\  ],
        \\  "fetch_info": {
        \\    "CFC5D07F6F03C29BBF424132963FE08D19A37D5757AAF520BF08119F05CD56D6": [
        \\      { "range": { "start": 0, "end": 2 }, "url": "https://example.com/a", "url_range": { "start": 0, "end": 499 } },
        \\      { "range": { "start": 2, "end": 6 }, "url": "https://example.com/b", "url_range": { "start": 500, "end": 999 } }
        \\    ]
        \\  }
        \\}
    ;

    var recon = try parseReconstruction(allocator, body);
    defer recon.deinit();

    try std.testing.expectEqual(42, recon.offset_into_first_range);
    try std.testing.expectEqual(1, recon.terms.len);
    const term = recon.terms[0];
    try std.testing.expectEqual(1000, term.unpacked_length);
    try std.testing.expectEqual(ChunkRange{ .start = 2, .end = 5 }, term.range);
    try std.testing.expectEqualSlices(u8, &try hashing.hexToHash("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6"), &term.hash);
    try std.testing.expectEqualStrings("https://example.com/b", term.fetch_info.url);
    try std.testing.expectEqual(ByteRange{ .start = 500, .end = 999 }, term.fetch_info.url_range);
}

test "parseReconstruction understands version 2 responses" {
    const body =
        \\{
        \\  "terms": [
        \\    { "hash": "cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6", "unpacked_length": 1000, "range": { "start": 2, "end": 5 } },
        \\    { "hash": "cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6", "unpacked_length": 500, "range": { "start": 9, "end": 10 } }
        \\  ],
        \\  "xorbs": {
        \\    "cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6": [
        \\      { "url": "a", "ranges": [
        \\        { "chunks": { "start": 0, "end": 1 }, "bytes": { "start": 0, "end": 99 } },
        \\        { "chunks": { "start": 2, "end": 6 }, "bytes": { "start": 500, "end": 999 } }
        \\      ] },
        \\      { "url": "b", "ranges": [{ "chunks": { "start": 9, "end": 10 }, "bytes": { "start": 2000, "end": 2499 } }] }
        \\    ]
        \\  }
        \\}
    ;
    var recon = try parseReconstruction(std.testing.allocator, body);
    defer recon.deinit();

    const a: FetchInfo = .{ .range = .{ .start = 2, .end = 6 }, .url = "a", .url_range = .{ .start = 500, .end = 999 } };
    const b: FetchInfo = .{ .range = .{ .start = 9, .end = 10 }, .url = "b", .url_range = .{ .start = 2000, .end = 2499 } };
    try std.testing.expectEqualDeep(a, recon.terms[0].fetch_info);
    try std.testing.expectEqualDeep(b, recon.terms[1].fetch_info);
}

test "parseReconstruction rejects malformed responses" {
    const hash = "\"cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6\"";
    const term = "{\"hash\": " ++ hash ++ ", \"unpacked_length\": 10, \"range\": {\"start\": 0, \"end\": 2}}";
    const fetch_info = "\"fetch_info\": {" ++ hash ++ ": [{\"range\": {\"start\": 0, \"end\": 2}, \"url\": \"u\", \"url_range\": {\"start\": 0, \"end\": 9}}]}";
    const bodies = [_][]const u8{
        "[]",
        "{}",
        "{\"terms\": 5}",
        "{\"terms\": [{\"hash\": " ++ hash ++ ", \"unpacked_length\": -1, \"range\": {\"start\": 0, \"end\": 1}}]}",
        "{\"terms\": [{\"hash\": " ++ hash ++ ", \"unpacked_length\": 4294967296, \"range\": {\"start\": 0, \"end\": 1}}]}",
        "{\"terms\": [{\"hash\": \"abcd\", \"unpacked_length\": 1, \"range\": {\"start\": 0, \"end\": 1}}], " ++ fetch_info ++ "}",
        "{\"terms\": [{\"hash\": " ++ hash ++ ", \"unpacked_length\": 1, \"range\": {\"start\": 1, \"end\": 1}}], " ++ fetch_info ++ "}",
        // No fetch info for the term's xorb, or none that covers its chunks.
        "{\"terms\": [" ++ term ++ "]}",
        "{\"terms\": [{\"hash\": " ++ hash ++ ", \"unpacked_length\": 10, \"range\": {\"start\": 1, \"end\": 3}}], " ++ fetch_info ++ "}",
        // Reversed or unrequestable byte ranges.
        "{\"terms\": [], \"fetch_info\": {" ++ hash ++ ": [{\"range\": {\"start\": 0, \"end\": 1}, \"url\": \"u\", \"url_range\": {\"start\": 9, \"end\": 1}}]}}",
        "{\"terms\": [], \"fetch_info\": {" ++ hash ++ ": [{\"range\": {\"start\": 0, \"end\": 1}, \"url\": \"u\", \"url_range\": {\"start\": 0, \"end\": 18446744073709551615}}]}}",
        // Version 2 ranges get the same checks.
        "{\"terms\": [" ++ term ++ "], \"xorbs\": {" ++ hash ++ ": [{\"url\": \"u\", \"ranges\": [{\"chunks\": {\"start\": 0, \"end\": 2}, \"bytes\": {\"start\": 9, \"end\": 1}}]}]}}",
        // An offset past the first term.
        "{\"offset_into_first_range\": 10, \"terms\": [" ++ term ++ "], " ++ fetch_info ++ "}",
        "{\"offset_into_first_range\": 1, \"terms\": []}",
    };
    for (bodies) |body| {
        try std.testing.expectError(error.InvalidResponse, parseReconstruction(std.testing.allocator, body));
    }

    // The same pieces, put together correctly.
    var recon = try parseReconstruction(std.testing.allocator, "{\"offset_into_first_range\": 9, \"terms\": [" ++ term ++ "], " ++ fetch_info ++ "}");
    recon.deinit();
}

test "the last event of a shard upload decides the outcome" {
    const progress =
        \\{"type":"validating","verified":0,"total":1}
        \\
        \\{"type":"something new"}
        \\
    ;
    const cases = [_]struct { []const u8, anyerror!void }{
        .{ progress ++ "{\"type\":\"result\"}", {} },
        .{ progress ++ "{\"type\":\"error\",\"message\":\"m\",\"retryable\":true}\n", error.InternalServerError },
        .{ progress ++ "{\"type\":\"error\",\"message\":\"m\"}\n", error.BadRequest },
        .{ progress ++ "{\"type\":\"res", error.InvalidResponse },
        .{ progress, error.InvalidResponse },
    };
    for (cases) |case| {
        var reader: std.Io.Reader = .fixed(case[0]);
        try std.testing.expectEqual(case[1], readShardUploadEvents(std.testing.allocator, &reader));
    }
}

test "error classification" {
    const testing = std.testing;

    // Non-retryable errors
    try testing.expectEqual(ErrorClass.non_retryable, classifyError(error.BadRequest));
    try testing.expectEqual(ErrorClass.non_retryable, classifyError(error.Unauthorized));
    try testing.expectEqual(ErrorClass.non_retryable, classifyError(error.Forbidden));
    try testing.expectEqual(ErrorClass.non_retryable, classifyError(error.NotFound));
    try testing.expectEqual(ErrorClass.non_retryable, classifyError(error.RangeNotSatisfiable));

    // Retryable errors
    try testing.expectEqual(ErrorClass.retryable, classifyError(error.TooManyRequests));
    try testing.expectEqual(ErrorClass.retryable, classifyError(error.InternalServerError));
    try testing.expectEqual(ErrorClass.retryable, classifyError(error.ServiceUnavailable));
    try testing.expectEqual(ErrorClass.retryable, classifyError(error.GatewayTimeout));
    try testing.expectEqual(ErrorClass.retryable, classifyError(error.NetworkError));
}
