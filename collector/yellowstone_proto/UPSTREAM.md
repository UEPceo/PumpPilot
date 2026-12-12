# Yellowstone protocol pin

The checked-in protocol definitions are copied from the official
[rpcpool/yellowstone-grpc](https://github.com/rpcpool/yellowstone-grpc)
repository at tag `v17.0.3+solana.4.4.2`, matching the Agave version pinned
by this repository's collector deployment.

- `geyser.proto` blob: `d0f96616d515c978a07b16e6409c7706f4429a5a`
- `solana-storage.proto` blob: `8731b3a2092698bd341ca5ac31673217db5b2186`

Do not update one file independently. Update both files and this pin together,
regenerate the Python bindings with `python -m collector.generate_yellowstone_proto`,
and run the Yellowstone converter/stream tests.
