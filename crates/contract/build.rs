use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The proto is vendored from the canonical contract; see
    // docs/CONTRACT_PROVENANCE.md. proto3 fields use no optional keyword here, so
    // no protoc flags are needed.
    let proto_root: PathBuf = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("contracts")
        .join("proto");
    let proto_file: PathBuf = proto_root.join("aegis/shipment/v1/shipment.proto");

    println!("cargo:rerun-if-changed={}", proto_file.display());

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&[proto_file], &[proto_root])?;

    Ok(())
}
