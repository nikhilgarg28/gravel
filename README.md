# Gravel

Gravel is an experimental Rust key-value store. It maps a byte key and a
64-bit ordinal to a byte value. Use ordinal zero for a plain key-value
lookup, or scan a range of ordinals within one key.

Immutable tables group records by key hash, key and ordinal. A compact
Elias–Fano index locates groups. Fingerprints filter candidates before
Gravel reads a compressed group and checks the full key and ordinal.

## Status

The immutable table reader and writer, ordinal scans, write-ahead log and
manifest have component tests. Database flush and recovery are incomplete.
In particular, the database still opens a legacy table format while the
flush path writes separate data and index files. **Use disposable data only.**

The [design notes](src/DESIGN.md) describe both existing components and
planned work, including linking and physical compaction.

## Development

Use stable Rust with edition 2024 support, rustfmt and a C compiler for
Zstandard. Run from the repository root.

```sh
cargo fmt --all -- --check
cargo test --locked
cargo test --locked --release
```

Ordinary builds use the checked-in Rust bindings. After changing
[`schema/manifest.fbs`](schema/manifest.fbs), install
[flatc 24.12.23](https://github.com/google/flatbuffers/releases/tag/v24.12.23),
run `./scripts/generate-manifest.sh`, and commit the generated changes
with the schema. CI checks that regeneration reproduces the bindings.

## Origin and license

The first eight commits preserve the history of the `gravel/` directory
from `nikhilgarg28/nugi` through `5b20459e02d03426e200cb8be1d6a88f77401971`.
Moving that directory to the repository root changed the commit IDs.

[MIT](LICENSE)
