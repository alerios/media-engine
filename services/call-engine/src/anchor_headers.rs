//! Header configuration for anchoring: maps configurable SIP header names onto the generic
//! [`crate::anchor`] core.
//!
//! Everything that knows a header name or a trust rule lives here; the anchor core only knows
//! "an anchor id", "a fork allowlist" and "headers for leg C". Every name is configurable
//! (`SIP_HDR_*`) and defaults to a neutral one.
//!
//! Roles by incoming INVITE: the fork-auth header is a fork dial-in, the fork-allow header (with
//! the anchor-id header) is an anchored B leg, anything else takes the dialled number's route.

use crate::anchor::{ForkEntry, Streams};
use engine_common::health::Metrics;
use serde_json::Value;
use std::net::IpAddr;

/// The SIP header names the engine reads and writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaderNames {
    pub anchor_id: String,
    pub anchor_return: String,
    pub fork_allow: String,
    pub fork_auth: String,
    pub fork_id: String,
    pub fork_type: String,
    pub fork_streams: String,
    pub handover_seq: String,
    pub handover_id: String,
    pub handover_node: String,
}

impl Default for HeaderNames {
    fn default() -> Self {
        let s = |v: &str| v.to_string();
        HeaderNames {
            anchor_id: s("X-Anchor-Id"),
            anchor_return: s("X-Anchor-Return"),
            fork_allow: s("X-Fork-Allow"),
            fork_auth: s("X-Fork-Auth"),
            fork_id: s("X-Fork-Id"),
            fork_type: s("X-Fork-Type"),
            fork_streams: s("X-Fork-Streams"),
            handover_seq: s("X-Handover-Seq"),
            handover_id: s("X-Handover-Id"),
            handover_node: s("X-Handover-Node"),
        }
    }
}

/// RFC 3261 token characters.
fn is_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-.!%*_+`'~".contains(&b))
}

impl HeaderNames {
    /// Names from `SIP_HDR_*` variables read through `get`. Blank values keep the default.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<HeaderNames, String> {
        let mut n = HeaderNames::default();
        let fields: [(&str, &mut String); 10] = [
            ("SIP_HDR_ANCHOR_ID", &mut n.anchor_id),
            ("SIP_HDR_ANCHOR_RETURN", &mut n.anchor_return),
            ("SIP_HDR_FORK_ALLOW", &mut n.fork_allow),
            ("SIP_HDR_FORK_AUTH", &mut n.fork_auth),
            ("SIP_HDR_FORK_ID", &mut n.fork_id),
            ("SIP_HDR_FORK_TYPE", &mut n.fork_type),
            ("SIP_HDR_FORK_STREAMS", &mut n.fork_streams),
            ("SIP_HDR_HANDOVER_SEQ", &mut n.handover_seq),
            ("SIP_HDR_HANDOVER_ID", &mut n.handover_id),
            ("SIP_HDR_HANDOVER_NODE", &mut n.handover_node),
        ];
        for (var, slot) in fields {
            if let Some(v) = get(var) {
                let v = v.trim();
                if v.is_empty() {
                    continue;
                }
                if !is_token(v) {
                    return Err(format!("{var} is not a valid SIP header name"));
                }
                *slot = v.to_string();
            }
        }
        let roles = [
            ("SIP_HDR_ANCHOR_ID", &n.anchor_id),
            ("SIP_HDR_FORK_ALLOW", &n.fork_allow),
            ("SIP_HDR_FORK_AUTH", &n.fork_auth),
        ];
        for (i, (va, a)) in roles.iter().enumerate() {
            for (vb, b) in &roles[i + 1..] {
                if a.eq_ignore_ascii_case(b) {
                    return Err(format!(
                        "{va} and {vb} must be different header names (both are {a})"
                    ));
                }
            }
        }
        Ok(n)
    }

    pub fn from_env() -> Result<HeaderNames, String> {
        HeaderNames::from_lookup(|k| std::env::var(k).ok())
    }
}

/// Header prefixes removed from hosted INVITEs that come from an untrusted source
/// (`UNTRUSTED_STRIP_PREFIXES`, comma-separated).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StripPrefixes(pub Vec<String>);

impl Default for StripPrefixes {
    fn default() -> Self {
        StripPrefixes(
            ["X-Anchor-", "X-Fork-", "X-Handover-"]
                .map(String::from)
                .to_vec(),
        )
    }
}

impl StripPrefixes {
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> StripPrefixes {
        let parsed: Vec<String> = get("UNTRUSTED_STRIP_PREFIXES")
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if parsed.is_empty() {
            StripPrefixes::default()
        } else {
            StripPrefixes(parsed)
        }
    }

    pub fn from_env() -> StripPrefixes {
        StripPrefixes::from_lookup(|k| std::env::var(k).ok())
    }

    /// [`StripPrefixes::strip`] plus every configured role/handover header name (exact,
    /// case-insensitive), so custom `SIP_HDR_*` names are covered whatever the prefixes are.
    pub fn strip_untrusted(
        &self,
        headers: Vec<(String, String)>,
        names: &HeaderNames,
    ) -> Vec<(String, String)> {
        let n = [
            &names.anchor_id,
            &names.anchor_return,
            &names.fork_allow,
            &names.fork_auth,
            &names.fork_id,
            &names.fork_type,
            &names.fork_streams,
            &names.handover_seq,
            &names.handover_id,
            &names.handover_node,
        ];
        self.strip(headers)
            .into_iter()
            .filter(|(k, _)| !n.iter().any(|x| k.eq_ignore_ascii_case(x)))
            .collect()
    }

    /// `headers` without any header whose name starts with a configured prefix (case-insensitive).
    /// Applied to hosted INVITEs from a source outside `ANCHOR_TRUSTED_SOURCES`: a caller that
    /// reaches the SIP port directly must not be able to hand the hosted app another call's
    /// anchor id (which the app would act on, e.g. a handover).
    pub fn strip(&self, headers: Vec<(String, String)>) -> Vec<(String, String)> {
        headers
            .into_iter()
            .filter(|(k, _)| {
                !self
                    .0
                    .iter()
                    .any(|p| k.get(..p.len()).is_some_and(|h| h.eq_ignore_ascii_case(p)))
            })
            .collect()
    }
}

/// Headers that carry credentials and never reach the hosted application (besides the
/// configured fork-auth header).
const SECRET_HEADERS: [&str; 2] = ["Authorization", "Proxy-Authorization"];

/// First header named `name` (case-insensitive).
pub fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// What an incoming INVITE is, by its configured headers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Role {
    /// The fork-auth header: a fork attaching to an anchored call.
    Fork,
    /// Fork-allow + anchor-id headers: leg B of an anchored call.
    /// `allow` is the fork allowlist (empty when the header was invalid).
    Anchor {
        anchor_id: String,
        allow: Vec<ForkEntry>,
    },
    /// Anchor headers that do not add up (a fork allowlist without an anchor id).
    Invalid,
    /// No anchoring role: the dialled number's route.
    Hosted,
}

/// Classify an INVITE. An unparseable fork-allow header is counted
/// (`anchor_fork_allow_invalid_total`) and means "no forks allowed"; the call proceeds.
pub fn classify(headers: &[(String, String)], names: &HeaderNames, metrics: &Metrics) -> Role {
    if header(headers, &names.fork_auth).is_some() {
        return Role::Fork;
    }
    let Some(raw) = header(headers, &names.fork_allow) else {
        return Role::Hosted;
    };
    let Some(anchor_id) = header(headers, &names.anchor_id).filter(|i| !i.is_empty()) else {
        return Role::Invalid;
    };
    let allow = parse_fork_allow(raw).unwrap_or_else(|| {
        metrics.inc("anchor_fork_allow_invalid_total");
        tracing::warn!(
            event = "voice.anchor.fork_allow_invalid",
            anchor_id,
            "the fork-allow header is not a valid fork list: no forks allowed"
        );
        Vec::new()
    });
    Role::Anchor {
        anchor_id: anchor_id.to_string(),
        allow,
    }
}

/// Parse `[{"id","type","streams":"dual"|"mono","expected_source"}]`. `None` if it is not
/// valid JSON of that shape.
pub fn parse_fork_allow(raw: &str) -> Option<Vec<ForkEntry>> {
    let v: Value = serde_json::from_str(raw).ok()?;
    let mut out = Vec::new();
    for e in v.as_array()? {
        let s = |k: &str| e.get(k).and_then(Value::as_str);
        let streams = match s("streams")? {
            "dual" => Streams::Dual,
            "mono" => Streams::Mono,
            _ => return None,
        };
        out.push(ForkEntry {
            id: s("id").filter(|i| !i.is_empty())?.to_string(),
            kind: s("type")?.to_string(),
            streams,
            expected_source: s("expected_source")?.to_string(),
        });
    }
    Some(out)
}

/// Headers for the outbound leg C of anchored call `anchor_id`.
pub fn c_headers(names: &HeaderNames, anchor_id: &str) -> Vec<(String, String)> {
    vec![
        (names.anchor_id.clone(), anchor_id.to_string()),
        (names.anchor_return.clone(), anchor_id.to_string()),
    ]
}

/// The INVITE's headers as the hosted application may see them (`session:new`
/// `data.sip.headers`): the fork-auth header, `Authorization` and `Proxy-Authorization` removed.
pub fn strip_secret_headers(
    headers: Vec<(String, String)>,
    names: &HeaderNames,
) -> Vec<(String, String)> {
    headers
        .into_iter()
        .filter(|(k, _)| {
            !k.eq_ignore_ascii_case(&names.fork_auth)
                && !SECRET_HEADERS.iter().any(|s| k.eq_ignore_ascii_case(s))
        })
        .collect()
}

/// Is `spec` a well-formed address or IPv4/IPv6 CIDR (what [`source_matches`] understands)?
pub fn source_spec_valid(spec: &str) -> bool {
    match spec.split_once('/') {
        None => spec.parse::<IpAddr>().is_ok(),
        Some((net, len)) => match (net.parse::<IpAddr>(), len.parse::<u32>()) {
            (Ok(IpAddr::V4(_)), Ok(l)) => l <= 32,
            (Ok(IpAddr::V6(_)), Ok(l)) => l <= 128,
            _ => false,
        },
    }
}

/// Does `ip` match `spec`, an address or an IPv4/IPv6 CIDR? An unparseable spec matches nothing.
pub fn source_matches(spec: &str, ip: IpAddr) -> bool {
    let Some((net, len)) = spec.split_once('/') else {
        return spec.parse::<IpAddr>().is_ok_and(|a| a == ip);
    };
    let (Ok(net), Ok(len)) = (net.parse::<IpAddr>(), len.parse::<u32>()) else {
        return false;
    };
    match (net, ip) {
        (IpAddr::V4(n), IpAddr::V4(a)) if len <= 32 => {
            let mask = if len == 0 { 0 } else { u32::MAX << (32 - len) };
            u32::from(n) & mask == u32::from(a) & mask
        }
        (IpAddr::V6(n), IpAddr::V6(a)) if len <= 128 => {
            let mask = if len == 0 {
                0
            } else {
                u128::MAX << (128 - len)
            };
            u128::from(n) & mask == u128::from(a) & mask
        }
        _ => false,
    }
}

/// The new handler announced by a handover re-INVITE on leg C.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HandlerChange {
    pub seq: Option<u64>,
    pub id: Option<String>,
    pub node: Option<String>,
}

impl HandlerChange {
    pub fn from_headers(headers: &[(String, String)], names: &HeaderNames) -> HandlerChange {
        HandlerChange {
            seq: header(headers, &names.handover_seq).and_then(|v| v.trim().parse().ok()),
            id: header(headers, &names.handover_id).map(str::to_string),
            node: header(headers, &names.handover_node).map(str::to_string),
        }
    }
}

/// Trusted INVITE sources for anchored B legs (`ANCHOR_TRUSTED_SOURCES`, comma-separated addresses
/// or CIDRs). Fails closed: an empty list trusts nobody, so every anchored B leg is refused (403).
#[derive(Debug, Clone, Default)]
pub struct TrustedSources(pub Vec<String>);

impl TrustedSources {
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> TrustedSources {
        TrustedSources(
            get("ANCHOR_TRUSTED_SOURCES")
                .unwrap_or_default()
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
        )
    }
    pub fn from_env() -> TrustedSources {
        TrustedSources::from_lookup(|k| std::env::var(k).ok())
    }
    pub fn allows(&self, ip: IpAddr) -> bool {
        self.0.iter().any(|s| source_matches(s, ip))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| m.get(k).cloned()
    }
    fn h(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }
    fn acme() -> HeaderNames {
        HeaderNames::from_lookup(lookup(&[
            ("SIP_HDR_ANCHOR_ID", "X-Acme-Call"),
            ("SIP_HDR_FORK_ALLOW", "X-Acme-Allow"),
            ("SIP_HDR_FORK_AUTH", "X-Acme-Auth"),
            ("SIP_HDR_HANDOVER_SEQ", "X-Acme-Seq"),
            ("SIP_HDR_HANDOVER_ID", "X-Acme-Hid"),
            ("SIP_HDR_HANDOVER_NODE", "X-Acme-Node"),
        ]))
        .unwrap()
    }

    #[test]
    fn defaults_are_neutral() {
        let d = HeaderNames::default();
        assert_eq!(d.anchor_id, "X-Anchor-Id");
        assert_eq!(d.anchor_return, "X-Anchor-Return");
        assert_eq!(d.fork_allow, "X-Fork-Allow");
        assert_eq!(d.fork_auth, "X-Fork-Auth");
        assert_eq!(d.fork_id, "X-Fork-Id");
        assert_eq!(d.fork_type, "X-Fork-Type");
        assert_eq!(d.fork_streams, "X-Fork-Streams");
        assert_eq!(d.handover_seq, "X-Handover-Seq");
        assert_eq!(d.handover_id, "X-Handover-Id");
        assert_eq!(d.handover_node, "X-Handover-Node");
    }

    #[test]
    fn from_lookup_overrides_each_name() {
        let n = HeaderNames::from_lookup(lookup(&[
            ("SIP_HDR_ANCHOR_ID", "X-Acme-Call"),
            ("SIP_HDR_ANCHOR_RETURN", "X-Acme-Return"),
            ("SIP_HDR_FORK_ALLOW", "X-Acme-Allow"),
            ("SIP_HDR_FORK_AUTH", "X-Acme-Auth"),
            ("SIP_HDR_FORK_ID", "X-Acme-Fid"),
            ("SIP_HDR_FORK_TYPE", "X-Acme-Ftype"),
            ("SIP_HDR_FORK_STREAMS", "X-Acme-Fstreams"),
            ("SIP_HDR_HANDOVER_SEQ", "X-Acme-Seq"),
            ("SIP_HDR_HANDOVER_ID", "X-Acme-Hid"),
            ("SIP_HDR_HANDOVER_NODE", "X-Acme-Node"),
        ]))
        .unwrap();
        assert_eq!(n.anchor_id, "X-Acme-Call");
        assert_eq!(n.anchor_return, "X-Acme-Return");
        assert_eq!(n.fork_allow, "X-Acme-Allow");
        assert_eq!(n.fork_auth, "X-Acme-Auth");
        assert_eq!(n.fork_id, "X-Acme-Fid");
        assert_eq!(n.fork_type, "X-Acme-Ftype");
        assert_eq!(n.fork_streams, "X-Acme-Fstreams");
        assert_eq!(n.handover_seq, "X-Acme-Seq");
        assert_eq!(n.handover_id, "X-Acme-Hid");
        assert_eq!(n.handover_node, "X-Acme-Node");
    }

    #[test]
    fn blank_value_falls_back_to_default() {
        let n = HeaderNames::from_lookup(lookup(&[("SIP_HDR_ANCHOR_ID", "  ")])).unwrap();
        assert_eq!(n, HeaderNames::default());
    }

    #[test]
    fn invalid_token_rejected_names_var() {
        let e = HeaderNames::from_lookup(lookup(&[("SIP_HDR_FORK_AUTH", "X Bad")])).unwrap_err();
        assert!(e.contains("SIP_HDR_FORK_AUTH"), "{e}");
    }

    #[test]
    fn role_headers_must_differ() {
        let e = HeaderNames::from_lookup(lookup(&[
            ("SIP_HDR_ANCHOR_ID", "X-Same"),
            ("SIP_HDR_FORK_ALLOW", "x-same"),
        ]))
        .unwrap_err();
        assert!(
            e.contains("SIP_HDR_ANCHOR_ID") && e.contains("SIP_HDR_FORK_ALLOW"),
            "{e}"
        );
    }

    #[test]
    fn classify_is_case_insensitive_with_custom_names() {
        let n = acme();
        let m = Metrics::default();
        assert_eq!(
            classify(&h(&[("x-acme-call", "i1"), ("x-acme-allow", "[]")]), &n, &m),
            Role::Anchor {
                anchor_id: "i1".into(),
                allow: vec![]
            }
        );
        assert_eq!(classify(&h(&[("X-ACME-AUTH", "t")]), &n, &m), Role::Fork);
        // fork auth wins over anchor headers
        assert_eq!(
            classify(
                &h(&[
                    ("X-ACME-AUTH", "t"),
                    ("x-acme-call", "i"),
                    ("x-acme-allow", "[]")
                ]),
                &n,
                &m
            ),
            Role::Fork
        );
    }

    #[test]
    fn classify_hosted_without_role_headers() {
        let n = HeaderNames::default();
        let m = Metrics::default();
        assert_eq!(classify(&h(&[]), &n, &m), Role::Hosted);
        assert_eq!(classify(&h(&[("X-Anchor-Id", "i")]), &n, &m), Role::Hosted);
    }

    #[test]
    fn classify_invalid_allow_without_anchor_id() {
        let n = HeaderNames::default();
        let m = Metrics::default();
        assert_eq!(
            classify(&h(&[("X-Fork-Allow", "[]")]), &n, &m),
            Role::Invalid
        );
    }

    #[test]
    fn invalid_allow_counts_metric() {
        let n = HeaderNames::default();
        let m = Metrics::default();
        let r = classify(
            &h(&[("X-Anchor-Id", "i"), ("X-Fork-Allow", "{not json")]),
            &n,
            &m,
        );
        assert!(matches!(r, Role::Anchor { ref allow, .. } if allow.is_empty()));
        assert!(
            m.render()
                .lines()
                .any(|l| l == "anchor_fork_allow_invalid_total 1")
        );
    }

    #[test]
    fn strip_prefixes_case_insensitive() {
        let out = StripPrefixes::default().strip(h(&[
            ("x-fork-auth", "a"),
            ("X-ANCHOR-ID", "b"),
            ("X-Other", "c"),
        ]));
        assert_eq!(out, h(&[("X-Other", "c")]));
        let custom =
            StripPrefixes::from_lookup(lookup(&[("UNTRUSTED_STRIP_PREFIXES", "X-A-, X-B-")]));
        assert_eq!(custom.0, vec!["X-A-".to_string(), "X-B-".to_string()]);
    }

    #[test]
    fn untrusted_strip_removes_custom_named_headers() {
        let out = StripPrefixes::default().strip_untrusted(
            h(&[
                ("x-acme-call", "i"),
                ("X-Acme-Allow", "[]"),
                ("X-Other", "1"),
            ]),
            &acme(),
        );
        assert_eq!(out, h(&[("X-Other", "1")]));
    }

    #[test]
    fn comma_only_prefixes_fall_back_to_default() {
        let p = StripPrefixes::from_lookup(lookup(&[("UNTRUSTED_STRIP_PREFIXES", ",")]));
        assert_eq!(p, StripPrefixes::default());
    }

    #[test]
    fn strip_secret_uses_configured_auth_name() {
        let n = acme();
        let out = strip_secret_headers(
            h(&[
                ("x-acme-auth", "j"),
                ("Authorization", "b"),
                ("proxy-authorization", "p"),
                ("X-Fork-Auth", "keep"),
                ("X-Other", "o"),
            ]),
            &n,
        );
        assert_eq!(out, h(&[("X-Fork-Auth", "keep"), ("X-Other", "o")]));
    }

    #[test]
    fn c_headers_use_configured_names() {
        let n = HeaderNames::from_lookup(lookup(&[
            ("SIP_HDR_ANCHOR_ID", "X-Acme-Call"),
            ("SIP_HDR_ANCHOR_RETURN", "X-Acme-Return"),
        ]))
        .unwrap();
        assert_eq!(
            c_headers(&n, "i9"),
            h(&[("X-Acme-Call", "i9"), ("X-Acme-Return", "i9")])
        );
    }

    #[test]
    fn handler_change_reads_configured_names() {
        let c = HandlerChange::from_headers(
            &h(&[
                ("x-acme-seq", " 3 "),
                ("X-Acme-Hid", "bot"),
                ("X-Acme-Node", "n1"),
            ]),
            &acme(),
        );
        assert_eq!(
            c,
            HandlerChange {
                seq: Some(3),
                id: Some("bot".into()),
                node: Some("n1".into())
            }
        );
    }

    #[test]
    fn trusted_sources_reads_anchor_env() {
        let t = TrustedSources::from_lookup(lookup(&[(
            "ANCHOR_TRUSTED_SOURCES",
            "10.0.0.0/8, 192.0.2.1",
        )]));
        assert!(t.allows("10.1.1.1".parse().unwrap()));
        assert!(t.allows("192.0.2.1".parse().unwrap()));
        assert!(!t.allows("11.0.0.1".parse().unwrap()));
        assert!(!TrustedSources::default().allows("127.0.0.1".parse().unwrap()));
    }
}
