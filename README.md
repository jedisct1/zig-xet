# zig-xet

<p align="center">
  <img src=".media/logo.jpg" />
</p>

A Zig library for XET, the storage protocol Hugging Face uses for models and datasets.

With it you can download files from the Hub, upload files to Hugging Face buckets, or just use the chunking, hashing and xorb/shard code on its own.

It produces the same chunks, hashes and formats as xet-core, the official Rust client, so whatever you upload can be deduplicated against everybody else's data.

You need Zig 0.16 or newer.

## Adding it to your project

```sh
zig fetch --save git+https://github.com/jedisct1/zig-xet
```

Then in your `build.zig`:

```zig
const xet = b.dependency("xet", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("xet", xet.module("xet"));
```

## Downloading a file from the Hub

Everything that talks to the Hub needs a token.

Grab one at https://huggingface.co/settings/tokens and put it in `HF_TOKEN`.

When a function takes an optional `hf_token`, passing `null` makes it read that variable.

```zig
const std = @import("std");
const xet = @import("xet");

pub fn main(init: std.process.Init) !void {
    const allocator = init.gpa;
    const io = init.io;
    const environ = init.minimal.environ;
    const repo = "unsloth/Llama-3.2-1B-Instruct";

    const hash = try xet.model_download.getFileXetHash(allocator, io, environ, repo, "main", "tokenizer.json", null);
    defer allocator.free(hash);

    try xet.model_download.downloadModelToFileParallel(allocator, io, environ, .{
        .repo_id = repo,
        .file_hash_hex = hash,
    }, "tokenizer.json", false);
}
```

`downloadModelToFile()` does the same thing one piece at a time, if you'd rather not hammer the network.

There are also `...ToWriter` variants if you want the data somewhere other than a file, and `downloadModel()` to get it in memory.

To see what's in a repository, `listFiles()` returns every file with its path, size and XET hash.

Files that aren't stored with XET (small text files, mostly) have a null hash and can't be fetched this way.

For datasets or spaces, set `.repo_type` in the config.

To show a progress bar, set `.progress` to a callback that receives the completed and total byte counts.

## Uploading to a bucket

```zig
const hf_token = init.environ_map.get("HF_TOKEN") orelse return error.MissingToken;
const bucket = "your-name/your-bucket";

try xet.bucket_api.ensureBucket(allocator, io, environ, bucket, hf_token);

var connection = try xet.bucket_api.getXetToken(allocator, io, environ, bucket, hf_token, "write");
defer connection.deinit();

var cas = try xet.cas_client.CasClient.init(allocator, io, environ, connection.cas_url, connection.access_token);
defer cas.deinit();

const result = try xet.upload.uploadData(allocator, &cas, data);
try xet.bucket_api.registerFile(allocator, io, environ, bucket, hf_token, "models/data.bin", &result.file_hash_hex);
```

`uploadDataWithCompression()` lets you pick the compression.

`.byte_grouping_4_lz4` usually does better than plain LZ4 on float weights.

If you want to see what an upload would send without sending anything, `xet.upload.planUpload()` gives you the xorbs, the shard and the file hash.

## Command-line examples

The repository comes with small programs that double as usage examples:

```sh
# List the XET files of a repository, then download one, or all of them
zig build run-example-download -- unsloth/Llama-3.2-1B-Instruct
zig build run-example-parallel -- unsloth/Llama-3.2-1B-Instruct tokenizer.json
zig build run-example-parallel -- unsloth/Llama-3.2-1B-Instruct all

# Upload a file to a bucket, optionally under another name and with BG4 compression
zig build run-example-upload -- your-name/your-bucket model.safetensors -r models/model.safetensors -c bg4

# Turn a local file into xorbs, without any network access
zig build run-file-to-xorb -- model.safetensors
```

The upload example also has `-c fbs` and `-k ultracdc`.

Those are experiments that aren't part of the protocol: other clients won't deduplicate against data chunked with UltraCDC, and servers built on xet-core refuse `fbs` xorbs.

## Proxies

The usual `https_proxy`, `http_proxy` and `all_proxy` variables are honored, in lower or upper case, and credentials in the proxy URL work too:

```sh
https_proxy=http://user:password@proxy.example.com:3128 zig build run-example-parallel -- org/model
```

HTTPS goes through a CONNECT tunnel, so the proxy never sees your traffic in clear.

## WebAssembly

The library builds for WASI too, minus the networking parts (downloads, uploads, the bucket API).

Chunking, hashing, compression and the xorb and shard formats all work there.

## More

- [The XET protocol specification](https://jedisct1.github.io/draft-denis-xet/draft-denis-xet.html)
- [Hugging Face's XET documentation](https://huggingface.co/docs/xet/index)
