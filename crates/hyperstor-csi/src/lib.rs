//! The Kubernetes CSI driver for hyperstor volumes (31-csi.md §34, HS21).
//!
//! One binary, `hyperstor-csi`, in controller and node modes (D391). The
//! controller calls the cluster API as a management client bound to
//! realms (D393); CSI's gRPC is served with tonic on tokio, over a Unix
//! socket (D401).

pub mod api;
pub mod client;
pub mod controller;
pub mod host;
pub mod id;
pub mod identities;
pub mod join;
pub mod kube;
pub mod node;

/// CSI's messages and services, generated from `proto/csi/v1/csi.proto`
/// (version 1.11.0).
#[allow(clippy::all, missing_docs)]
pub mod pb {
    tonic::include_proto!("csi.v1");
}

/// The Unix socket path in a CSI endpoint: `unix:///path` or a bare path.
pub fn socket_path(endpoint: &str) -> Result<std::path::PathBuf, String> {
    let p = endpoint.strip_prefix("unix://").unwrap_or(endpoint);
    if !p.starts_with('/') {
        return Err(format!("{endpoint}: a unix:///absolute/path endpoint"));
    }
    Ok(p.into())
}

/// Serves `router` on the Unix socket at `path`, made anew, until
/// SIGTERM or SIGINT.
pub async fn serve(
    router: tonic::transport::server::Router,
    path: &std::path::Path,
) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("{}: {e}", path.display())),
    }
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    let listener =
        tokio::net::UnixListener::bind(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let incoming = tokio_stream::wrappers::UnixListenerStream::new(listener);
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|e| format!("SIGTERM: {e}"))?;
    let (tx, stopping) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        let _ = tx.send(true);
    });
    let mut s2 = stopping.clone();
    let served = router.serve_with_incoming_shutdown(incoming, async move {
        let _ = s2.wait_for(|s| *s).await;
    });
    // A graceful stop waits for every connection to close, and the
    // sidecars keep theirs open: calls in flight get STOP_GRACE.
    let mut s3 = stopping;
    tokio::select! {
        r = served => r.map_err(|e| e.to_string()),
        _ = async {
            let _ = s3.wait_for(|s| *s).await;
            tokio::time::sleep(STOP_GRACE).await;
        } => Ok(()),
    }
}

/// How long calls in flight may finish after SIGTERM.
pub const STOP_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// A gRPC channel to a CSI endpoint's Unix socket, as Kubernetes'
/// sidecars open one; for tests and tools.
pub async fn connect(path: &std::path::Path) -> Result<tonic::transport::Channel, String> {
    let path = path.to_path_buf();
    tonic::transport::Endpoint::from_static("http://csi.invalid")
        .connect_with_connector(tower::service_fn(move |_: http::Uri| {
            let path = path.clone();
            async move {
                tokio::net::UnixStream::connect(path)
                    .await
                    .map(hyper_util::rt::TokioIo::new)
            }
        }))
        .await
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    #[test]
    fn endpoints_name_absolute_socket_paths() {
        assert_eq!(
            super::socket_path("unix:///csi/csi.sock").unwrap(),
            std::path::PathBuf::from("/csi/csi.sock")
        );
        assert_eq!(
            super::socket_path("/csi/csi.sock").unwrap(),
            std::path::PathBuf::from("/csi/csi.sock")
        );
        assert!(super::socket_path("unix://csi.sock").is_err());
        assert!(super::socket_path("tcp://1.2.3.4:5").is_err());
    }
}
