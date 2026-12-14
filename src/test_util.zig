//! Helpers shared by tests.

const std = @import("std");

/// Deterministic pseudo-random bytes, derived from `seed`.
pub fn randomBytes(allocator: std.mem.Allocator, seed: []const u8, len: usize) ![]u8 {
    const data = try allocator.alloc(u8, len);
    std.crypto.hash.Blake3.hash(seed, data, .{});
    return data;
}
