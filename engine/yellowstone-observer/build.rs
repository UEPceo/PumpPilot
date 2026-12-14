use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc);
    let proto_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../collector/yellowstone_proto");
    let geyser = proto_dir.join("geyser.proto");
    let storage = proto_dir.join("solana-storage.proto");
    tonic_build::configure()
        .build_server(false)
        .compile_protos(&[geyser, storage], &[proto_dir])?;
    println!("cargo:rerun-if-changed=../../collector/yellowstone_proto/geyser.proto");
    println!("cargo:rerun-if-changed=../../collector/yellowstone_proto/solana-storage.proto");
    Ok(())
}
