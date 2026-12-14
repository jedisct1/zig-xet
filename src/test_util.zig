//! Helpers shared by tests.

const std = @import("std");

/// Deterministic pseudo-random bytes, derived from `seed`.
pub fn randomBytes(allocator: std.mem.Allocator, seed: []const u8, len: usize) ![]u8 {
    const data = try allocator.alloc(u8, len);
    std.crypto.hash.Blake3.hash(seed, data, .{});
    return data;
}

/// Decode a little-endian extern struct from the start of `bytes`.
pub fn readStruct(comptime T: type, bytes: []const u8) !T {
    var reader: std.Io.Reader = .fixed(bytes);
    return reader.takeStruct(T, .little);
}

/// Encode `value` as a little-endian extern struct at the start of `bytes`.
pub fn writeStruct(bytes: []u8, value: anytype) !void {
    var writer: std.Io.Writer = .fixed(bytes);
    try writer.writeStruct(value, .little);
}
