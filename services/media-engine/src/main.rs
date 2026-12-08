//! media-engine: answers SIP calls (rvoip), runs the call-app protocol (jambonz-compatible) and bridges the
//! call's audio to the application's listen stream. One process; no gRPC between components.

use engine_calls::service::Config;
use engine_common::{config::env_or, health, health::Metrics, telemetry};
use media_engine::anchor::{Anchor, AnchorConfig};
use media_engine::anchor_headers::{self as ah, HeaderNames, StripPrefixes, TrustedSources};
use media_engine::calls_api::{self, CallsApi};
use media_engine::engine::{Engine, MediaWatch, Served};
use media_engine::fork_token::{ForkVerifier, Hs256Verifier};
use media_engine::forks::{ForkDoor, ForkTable};
use media_engine::voip::{Voip, VoipConfig};
use media_engine::ws_fork::UrlAllowlist;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};

async fn shutdown_signal() {
    let term = signal(SignalKind::terminate());
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = async { match term { Ok(mut t) => { t.recv().await; } Err(_) => std::future::pending::<()>().await } } => {}
    }
    tracing::info!("shutdown signal received");
}

/// The health/metrics bind variable; `CALL_ENGINE_HEALTH` is its pre-rename name, still accepted (deprecated).
const HEALTH_ENV: &str = "MEDIA_ENGINE_HEALTH";
const HEALTH_ENV_LEGACY: &str = "CALL_ENGINE_HEALTH";

/// Health/metrics bind address: `MEDIA_ENGINE_HEALTH`, else the deprecated `CALL_ENGINE_HEALTH`, else `0.0.0.0:9001`.
/// Returns the address and the variable it was read from (`None` = the default). An unparsable value falls back to the
/// default with a warning (like `env_or`); an empty value counts as unset.
fn health_bind(get: impl Fn(&str) -> Option<String>) -> (SocketAddr, Option<&'static str>) {
    let default: SocketAddr = "0.0.0.0:9001".parse().unwrap();
    for key in [HEALTH_ENV, HEALTH_ENV_LEGACY] {
        let Some(v) = get(key).filter(|v| !v.trim().is_empty()) else {
            continue;
        };
        return match v.trim().parse() {
            Ok(a) => (a, Some(key)),
            Err(_) => {
                // Never log the value.
                tracing::warn!(key, "environment variable invalid, using default");
                (default, Some(key))
            }
        };
    }
    (default, None)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    telemetry::init("media-engine");
    let (health_addr, health_src) = health_bind(|k| std::env::var(k).ok());
    if health_src == Some(HEALTH_ENV_LEGACY) {
        tracing::warn!(
            "CALL_ENGINE_HEALTH is deprecated (the service is now media-engine): set MEDIA_ENGINE_HEALTH instead"
        );
    }
    let metrics = Arc::new(Metrics::default());
    // The OpenAPI document and its UI ride on the health port: reachable even with the Calls API off.
    let _health = health::serve_with(health_addr, metrics.clone(), calls_api::docs_router());
    tracing::info!(%health_addr, "media-engine health listening");

    let cfg = Config::from_env().map_err(|e| anyhow::anyhow!("invalid configuration: {e}"))?;
    tracing::info!(
        app_ack_timeout_ms = cfg.app_ack_timeout.as_millis() as u64,
        max_setups = cfg.max_setups,
        "media-engine starting"
    );
    let outbound = media_engine::outbound::OutboundConfig::from_env()
        .map_err(|e| anyhow::anyhow!("invalid configuration: {e}"))?;
    tracing::info!(
        "outbound: {}",
        match outbound.as_ref().map(|o| &o.mode) {
            None => "off",
            Some(media_engine::outbound::OutboundMode::Proxy(_)) => "proxy",
            Some(media_engine::outbound::OutboundMode::Direct) => "direct",
        }
    );
    let vcfg = VoipConfig::from_env()?;
    tracing::info!(
        sip_bind = %vcfg.sip_bind,
        advertise_ip = %vcfg.advertise_ip,
        media_bind_ip = %vcfg.media_bind_ip,
        rtp_ports = %format!("{}-{}", vcfg.rtp_port_min, vcfg.rtp_port_max),
        rtp_timeout_secs = vcfg.rtp_timeout_secs,
        "SIP/RTP"
    );
    let vad_cfg = media_engine::vad::VadConfig::from_env()
        .map_err(|e| anyhow::anyhow!("invalid configuration: {e}"))?;
    // Loading the models takes about 2 s (built in parallel): keep it off the async workers.
    // /healthz is already served meanwhile, before SIP binds.
    let vad_pool = tokio::task::spawn_blocking(move || media_engine::vad::start_pool(&vad_cfg))
        .await
        .map_err(|e| anyhow::anyhow!("VAD startup task failed: {e}"))?;
    let media_watch = MediaWatch::from_secs(vcfg.rtp_timeout_secs);
    let voip = Arc::new(Voip::start(vcfg).await?);
    // Anchor/fork/handover headers reach hosted apps only from ANCHOR_TRUSTED_SOURCES.
    let names = Arc::new(HeaderNames::from_env().map_err(|e| anyhow::anyhow!(e))?);
    let mut engine = Engine::new(cfg, metrics.clone())
        .with_media_watch(media_watch)
        .with_header_names(names.clone())
        .with_strip_prefixes(StripPrefixes::from_env())
        .with_trust(TrustedSources::from_env());
    if let Some(pool) = vad_pool {
        engine = engine.with_vad_pool(pool);
    }
    let outbound_on = outbound.is_some();
    if let Some(o) = outbound {
        engine = engine.with_outbound(o, voip.clone());
    }
    // Forks attach only to anchored calls: without anchoring the Calls API lists none.
    let mut forks = ForkTable::default();
    // Media anchoring is opt-in: without ANCHOR_NEXT_HOP_URI every INVITE takes the route path as always.
    if let Ok(uri) = std::env::var("ANCHOR_NEXT_HOP_URI") {
        let mut acfg = AnchorConfig::new(
            &uri,
            Arc::new({
                let names = names.clone();
                move |id: &str| ah::c_headers(&names, id)
            }),
        );
        acfg.media_watch = media_watch;
        let trust = TrustedSources::from_env();
        if trust.0.is_empty() {
            tracing::error!(
                "ANCHOR_NEXT_HOP_URI is set but ANCHOR_TRUSTED_SOURCES is empty: every anchor INVITE will be \
                 refused with 403; set ANCHOR_TRUSTED_SOURCES to the router's address(es)/CIDR(s)"
            );
        }
        tracing::info!(next_hop = %media_engine::anchor::sip_uri_for_log(&uri), trusted_sources = trust.0.len(), "media anchoring enabled");
        let anchor = Anchor::new(acfg, voip.clone(), metrics.clone());
        // Fork dial-in: tokens are verified with FORK_TOKEN_KEY (never logged), id claims named by
        // FORK_TOKEN_CLAIM_ANCHOR / FORK_TOKEN_CLAIM_FORK.
        // A key shorter than 32 bytes refuses to start (it could be brute-forced from a token).
        let verifier = Hs256Verifier::from_env().map_err(|e| anyhow::anyhow!(e))?;
        if !verifier.is_configured() {
            tracing::error!(
                "ANCHOR_NEXT_HOP_URI is set but FORK_TOKEN_KEY is empty: every fork dial-in will be \
                 refused with 503; set FORK_TOKEN_KEY to the token issuer's key"
            );
        }
        let door = Arc::new(ForkDoor::new(
            Arc::new(verifier),
            anchor.registry().clone(),
            metrics.clone(),
            names.clone(),
        ));
        forks = door.table();
        engine = engine.with_anchor(anchor, trust).with_forks(door);
    }

    // The Calls API (hosted and anchored calls) is on whenever CALLS_API_TOKEN is set. The token
    // is never logged.
    let api_token = std::env::var("CALLS_API_TOKEN").unwrap_or_default();
    match CallsApi::new(engine.directory(), forks, &api_token) {
        Some(api) => {
            // WebSocket push forks connect only where FORK_URL_ALLOWLIST allows (hostnames,
            // IPs, CIDRs); empty refuses every one with 403.
            let allow = UrlAllowlist::from_lookup(|k| std::env::var(k).ok());
            if allow.is_empty() {
                tracing::info!(
                    "FORK_URL_ALLOWLIST is empty: REST WebSocket forks are refused (403)"
                );
            } else {
                tracing::info!(entries = allow.len(), "REST WebSocket forks enabled");
            }
            let mut api = api.with_ws_forks(allow, metrics.clone());
            if outbound_on {
                api = api
                    .with_outbound(Arc::new(engine.clone()), (*names).clone())
                    .with_strip_prefixes(StripPrefixes::from_env());
            }
            let bind: SocketAddr =
                env_or("CALLS_API_BIND", calls_api::DEFAULT_BIND.parse().unwrap());
            calls_api::serve(bind, api);
        }
        None => tracing::info!("CALLS_API_TOKEN is unset: Calls API off"),
    }

    // On a signal: new INVITEs get 503, active calls are hung up (10 s), then the process exits.
    let served = engine
        .serve(voip, shutdown_signal(), Duration::from_secs(10))
        .await;
    tracing::info!(?served, "media-engine stopped");
    if served == Served::SipStopped {
        anyhow::bail!("the SIP stack stopped unexpectedly");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: std::collections::HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| m.get(k).cloned()
    }

    #[test]
    fn health_bind_prefers_the_new_name_and_falls_back_to_the_old_one() {
        let def: SocketAddr = "0.0.0.0:9001".parse().unwrap();
        assert_eq!(health_bind(env(&[])), (def, None));
        assert_eq!(
            health_bind(env(&[("CALL_ENGINE_HEALTH", "127.0.0.1:9101")])),
            (
                "127.0.0.1:9101".parse().unwrap(),
                Some("CALL_ENGINE_HEALTH")
            )
        );
        assert_eq!(
            health_bind(env(&[
                ("MEDIA_ENGINE_HEALTH", "127.0.0.1:9201"),
                ("CALL_ENGINE_HEALTH", "127.0.0.1:9101")
            ])),
            (
                "127.0.0.1:9201".parse().unwrap(),
                Some("MEDIA_ENGINE_HEALTH")
            )
        );
        assert_eq!(
            health_bind(env(&[
                ("MEDIA_ENGINE_HEALTH", " "),
                ("CALL_ENGINE_HEALTH", "127.0.0.1:9101")
            ]))
            .1,
            Some("CALL_ENGINE_HEALTH")
        );
        assert_eq!(
            health_bind(env(&[("MEDIA_ENGINE_HEALTH", "nope")])),
            (def, Some("MEDIA_ENGINE_HEALTH"))
        );
    }
}
