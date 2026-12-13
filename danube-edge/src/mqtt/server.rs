//! MQTT TCP server.
//!
//! Binds to the configured address (default `0.0.0.0:1883`) and accepts
//! incoming MQTT connections. Each connection is handed off to a dedicated
//! `session::run_session` task.
//!
//! Production features:
//! - **Max connections**: `Arc<Semaphore>` enforces a global connection limit.
//!   When full, new connections are accepted and immediately closed (avoids
//!   TCP backlog buildup).
//! - **Graceful shutdown**: Respects a `CancellationToken` — stops accepting
//!   new connections when signalled.

use std::sync::Arc;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio_rustls::TlsAcceptor;
use tracing::{debug, error, info, warn};

use crate::mqtt::metrics;
use crate::mqtt::session::{self, SessionEnv, CONNECT_TIMEOUT};

/// Start the MQTT listener.
///
/// Runs until the `shutdown` token is cancelled, accepting connections
/// and spawning session tasks (up to `max_connections` concurrently).
/// With `tls`, every connection is a TLS connection (MQTT over TLS, port
/// 8883); the handshake counts toward the CONNECT timeout.
/// After shutdown it returns once every session has finished (sessions get
/// the same signal and send their pending `PUBACK`s first).
pub async fn start_listener(
    addr: &str,
    env: Arc<SessionEnv>,
    tls: Option<TlsAcceptor>,
    max_connections: usize,
    mut shutdown: watch::Receiver<bool>,
) {
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => {
            info!(
                addr = %addr,
                tls = tls.is_some(),
                auth = env.auth.mode().as_str(),
                max_connections,
                max_payload_size = env.max_payload_size,
                "MQTT server listening"
            );
            l
        }
        Err(e) => {
            error!(addr = %addr, error = %e, "failed to bind MQTT listener");
            return;
        }
    };

    let semaphore = Arc::new(Semaphore::new(max_connections));

    loop {
        // Check shutdown before blocking on accept
        tokio::select! {
            biased;

            _ = shutdown.changed() => {
                info!("MQTT server: shutdown signal received, stopping accept loop");
                drop(listener);
                // Every session holds a permit until it ends.
                let all = u32::try_from(max_connections).unwrap_or(u32::MAX);
                let _ = semaphore.acquire_many(all).await;
                break;
            }

            result = listener.accept() => {
                match result {
                    Ok((socket, peer)) => {
                        // Try to acquire a connection permit
                        let permit = match semaphore.clone().try_acquire_owned() {
                            Ok(p) => p,
                            Err(_) => {
                                warn!(
                                    peer = %peer,
                                    max_connections,
                                    "max MQTT connections reached, rejecting"
                                );
                                metrics::connection_rejected();
                                // Accept + immediately drop to avoid TCP backlog
                                drop(socket);
                                continue;
                            }
                        };

                        let env = env.clone();
                        let tls = tls.clone();
                        let session_shutdown = shutdown.clone();
                        tokio::spawn(async move {
                            match tls {
                                None => session::run_session(socket, peer, None, env, session_shutdown).await,
                                Some(acceptor) => serve_tls(acceptor, socket, peer, env, session_shutdown).await,
                            }
                            // Permit drops here → frees the semaphore slot
                            drop(permit);
                        });
                    }
                    Err(e) => {
                        warn!(error = %e, "failed to accept MQTT connection");
                    }
                }
            }
        }
    }
}

/// TLS handshake (bounded by the CONNECT timeout and by shutdown), then the
/// MQTT session with the client certificate's identity.
pub(crate) async fn serve_tls(
    acceptor: TlsAcceptor,
    socket: TcpStream,
    peer: std::net::SocketAddr,
    env: Arc<SessionEnv>,
    mut shutdown: watch::Receiver<bool>,
) {
    let handshake = tokio::select! {
        r = tokio::time::timeout(CONNECT_TIMEOUT, acceptor.accept(socket)) => r,
        _ = session::shutdown_signal(&mut shutdown) => return,
    };
    let stream = match handshake {
        Ok(Ok(stream)) => stream,
        Ok(Err(e)) => {
            // Bad or missing client certificate, wrong CA, plain MQTT on the
            // TLS port: the device fixes its side.
            warn!(peer = %peer, error = %e, "MQTT TLS handshake failed");
            metrics::message_dropped(metrics::SESSION, "tls_handshake_failed");
            return;
        }
        Err(_) => {
            debug!(peer = %peer, "MQTT TLS handshake not finished in time, closing");
            metrics::message_dropped(metrics::SESSION, "connect_timeout");
            return;
        }
    };
    let cert_identity = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certs| certs.first())
        .and_then(|cert| crate::mqtt::tls::cert_identity(cert));
    session::run_session(stream, peer, cert_identity, env, shutdown).await;
}
