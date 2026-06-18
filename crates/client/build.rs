fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Use the bundled protoc from protobuf-src for a vendored, reproducible build.
    // This avoids a hard dependency on a system-installed protoc.
    // SAFETY: build scripts are single-threaded, so setting an env var here is safe.
    unsafe { std::env::set_var("PROTOC", protobuf_src::protoc()) };

    // The vendored contract lives at the workspace root.
    let proto = "../../proto/supervisor.proto";
    let dir = "../../proto";
    tonic_build::configure()
        .build_server(true) // server side is needed by the in-process fake supervisor
        .build_client(true)
        .compile_protos(&[proto], &[dir])?;
    println!("cargo:rerun-if-changed={proto}");
    Ok(())
}
