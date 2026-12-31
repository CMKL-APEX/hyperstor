//! Compiles CSI's protocol with protox (no protoc needed) and generates
//! its messages with prost and its gRPC servers with tonic (D401).

fn main() {
    println!("cargo:rerun-if-changed=proto");
    let fds = protox::compile(["csi/v1/csi.proto"], ["proto"]).unwrap_or_else(|e| {
        eprintln!("csi.proto: {e}");
        std::process::exit(1)
    });
    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_fds(fds)
        .unwrap_or_else(|e| {
            eprintln!("csi.proto: {e}");
            std::process::exit(1)
        });
}
