use tracing_subscriber::EnvFilter;

/// Filter used when `RUST_LOG` is unset: `info` for our crates, `warn` for every rvoip crate.
/// rvoip-media-core logs several lines per RTP frame at info, which cost about a third of a core at 25 calls.
/// `EnvFilter` matches a directive's target as a plain string prefix of the event's target, so
/// `rvoip` covers `rvoip_sip::...`, `rvoip_media_core::...` and any rvoip crate added later
/// (checked by `default_filter_drops_rvoip_info_from_every_crate`).
pub const DEFAULT_FILTER: &str = "info,rvoip=warn";

/// Always appended: tungstenite's client handshake dumps the whole upgrade request (path,
/// query, headers) at trace and the URL it dials at debug. Those can carry tokens (a fork
/// target's `?token=`), so they stay off whatever `RUST_LOG` says.
pub const REDACT_DIRECTIVES: [&str; 2] = [
    "tungstenite::handshake::client=debug",
    "tungstenite::client=info",
];

/// `RUST_LOG` when set and valid, else [`DEFAULT_FILTER`]; plus [`REDACT_DIRECTIVES`].
pub fn filter_from(rust_log: Option<&str>) -> EnvFilter {
    let mut f = rust_log
        .and_then(|s| EnvFilter::try_new(s).ok())
        .unwrap_or_else(|| EnvFilter::new(DEFAULT_FILTER));
    for d in REDACT_DIRECTIVES {
        if let Ok(d) = d.parse() {
            f = f.add_directive(d);
        }
    }
    f
}

/// Initialise JSON tracing to stdout. Honors `RUST_LOG`; unset means [`DEFAULT_FILTER`].
/// Safe to call more than once; later calls are no-ops.
pub fn init(service: &str) {
    let filter = filter_from(std::env::var("RUST_LOG").ok().as_deref());
    let _ = tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_current_span(false)
        .try_init();
    tracing::info!(service, "telemetry initialised");
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// What `filter` lets through, as text.
    fn emitted(filter: EnvFilter, emit: impl FnOnce()) -> String {
        let buf = Buf::default();
        let w = buf.clone();
        let sub = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(move || w.clone())
            .finish();
        tracing::subscriber::with_default(sub, emit);
        String::from_utf8(buf.0.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn default_filter_drops_rvoip_info_from_every_crate() {
        let out = emitted(filter_from(None), || {
            tracing::info!(target: "rvoip_media_core::relay::controller", "MEDIA_INFO");
            tracing::info!(target: "rvoip_sip::api::unified", "SIP_INFO");
            tracing::info!(target: "rvoip_sip_transport", "TRANSPORT_INFO");
            tracing::warn!(target: "rvoip_sip::api::unified", "SIP_WARN");
            tracing::info!(target: "media_engine::engine", "OUR_INFO");
            tracing::debug!(target: "media_engine::engine", "OUR_DEBUG");
        });
        assert!(!out.contains("MEDIA_INFO"), "{out}");
        assert!(!out.contains("SIP_INFO"), "{out}");
        assert!(!out.contains("TRANSPORT_INFO"), "{out}");
        assert!(out.contains("SIP_WARN"), "{out}");
        assert!(out.contains("OUR_INFO"), "{out}");
        assert!(!out.contains("OUR_DEBUG"), "{out}");
    }

    #[test]
    fn websocket_request_dumps_stay_off_even_at_trace() {
        for rust_log in [Some("trace"), Some("tungstenite=trace"), None] {
            let out = emitted(filter_from(rust_log), || {
                tracing::trace!(target: "tungstenite::handshake::client", "REQUEST_DUMP");
                tracing::debug!(target: "tungstenite::client", "DIAL_URI");
                tracing::debug!(target: "tungstenite::handshake::client", "HANDSHAKE_DONE");
            });
            assert!(!out.contains("REQUEST_DUMP"), "{rust_log:?}: {out}");
            assert!(!out.contains("DIAL_URI"), "{rust_log:?}: {out}");
            if rust_log.is_some() {
                assert!(out.contains("HANDSHAKE_DONE"), "{rust_log:?}: {out}");
            }
        }
    }

    #[test]
    fn rust_log_overrides_default() {
        let out = emitted(filter_from(Some("rvoip_media_core=debug")), || {
            tracing::debug!(target: "rvoip_media_core::relay", "MEDIA_DEBUG");
            tracing::info!(target: "media_engine", "OUR_INFO");
        });
        assert!(out.contains("MEDIA_DEBUG"), "{out}");
        assert!(!out.contains("OUR_INFO"), "only RUST_LOG applies: {out}");
    }

    #[test]
    fn invalid_rust_log_falls_back_to_default() {
        let out = emitted(filter_from(Some("=[=")), || {
            tracing::info!(target: "rvoip_sip::x", "SIP_INFO");
            tracing::info!(target: "media_engine", "OUR_INFO");
        });
        assert!(
            !out.contains("SIP_INFO") && out.contains("OUR_INFO"),
            "{out}"
        );
    }
}
