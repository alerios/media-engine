//! Outbound calling: configuration (`OUTBOUND_*`).
//!
//! Outbound is ON when `OUTBOUND_PROXY_URI` or `OUTBOUND_TO_ALLOW` is set. With a proxy, every
//! INVITE goes to it; with only the allowlist the INVITE goes straight to the `to` host (direct
//! mode). The allowlist, when set, applies in both modes. Both unset: outbound is off.

use crate::anchor_headers::{source_matches, source_spec_valid};
use std::net::IpAddr;

const DEFAULT_MAX_CONCURRENT: usize = 100;
const DEFAULT_CPS: u32 = 10;

/// Where outbound INVITEs go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundMode {
    /// Every INVITE goes to this SIP URI.
    Proxy(String),
    /// The INVITE goes to the `to` host, which must be in the allowlist.
    Direct,
}

/// Destination addresses or CIDRs outbound calls may reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowList(Vec<String>);

impl AllowList {
    pub fn contains(&self, ip: IpAddr) -> bool {
        self.0.iter().any(|s| source_matches(s, ip))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundConfig {
    pub mode: OutboundMode,
    pub allow: Option<AllowList>,
    pub max_concurrent: usize,
    pub cps: u32,
}

fn positive<T: std::str::FromStr + PartialOrd + Default>(
    get: &dyn Fn(&str) -> Option<String>,
    var: &str,
    default: T,
) -> Result<T, String> {
    match get(var)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
    {
        None => Ok(default),
        Some(v) => match v.parse::<T>() {
            Ok(n) if n > T::default() => Ok(n),
            _ => Err(format!("{var} must be a positive integer")),
        },
    }
}

impl OutboundConfig {
    /// `Ok(None)` when outbound is off (neither proxy nor allowlist set).
    pub fn from_lookup(
        get: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Option<OutboundConfig>, String> {
        let set = |var: &str| {
            get(var)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let proxy = set("OUTBOUND_PROXY_URI");
        let allow_raw = set("OUTBOUND_TO_ALLOW");
        if let Some(p) = &proxy
            && !p.starts_with("sip:")
        {
            return Err("OUTBOUND_PROXY_URI must be a SIP URI starting with sip:".into());
        }
        let allow = match allow_raw {
            None => None,
            Some(raw) => {
                let specs: Vec<String> = raw
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if specs.is_empty() || !specs.iter().all(|s| source_spec_valid(s)) {
                    return Err(
                        "OUTBOUND_TO_ALLOW must be comma-separated IP addresses or CIDRs".into(),
                    );
                }
                Some(AllowList(specs))
            }
        };
        let max_concurrent = positive(get, "OUTBOUND_MAX_CONCURRENT", DEFAULT_MAX_CONCURRENT)?;
        let cps = positive(get, "OUTBOUND_CPS", DEFAULT_CPS)?;
        let mode = match proxy {
            Some(uri) => OutboundMode::Proxy(uri),
            None if allow.is_some() => OutboundMode::Direct,
            None => return Ok(None),
        };
        Ok(Some(OutboundConfig {
            mode,
            allow,
            max_concurrent,
            cps,
        }))
    }

    pub fn from_env() -> Result<Option<OutboundConfig>, String> {
        OutboundConfig::from_lookup(&|k| std::env::var(k).ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn cfg(pairs: &[(&str, &str)]) -> Result<Option<OutboundConfig>, String> {
        let m: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        OutboundConfig::from_lookup(&|k| m.get(k).cloned())
    }

    #[test]
    fn off_when_both_unset() {
        assert_eq!(cfg(&[]), Ok(None));
    }

    #[test]
    fn proxy_mode() {
        let c = cfg(&[("OUTBOUND_PROXY_URI", "sip:10.0.0.5:5060")])
            .unwrap()
            .unwrap();
        assert_eq!(c.mode, OutboundMode::Proxy("sip:10.0.0.5:5060".into()));
        assert_eq!(c.max_concurrent, 100);
        assert_eq!(c.cps, 10);
        assert!(c.allow.is_none());
    }

    #[test]
    fn direct_mode_needs_allowlist() {
        let c = cfg(&[("OUTBOUND_TO_ALLOW", "10.1.0.0/16,127.0.0.1")])
            .unwrap()
            .unwrap();
        assert_eq!(c.mode, OutboundMode::Direct);
        let a = c.allow.unwrap();
        assert!(a.contains("10.1.2.3".parse().unwrap()));
        assert!(!a.contains("10.2.0.1".parse().unwrap()));
        assert!(a.contains("127.0.0.1".parse().unwrap()));
    }

    #[test]
    fn rejects_bad_values() {
        assert!(
            cfg(&[
                ("OUTBOUND_TO_ALLOW", "127.0.0.1"),
                ("OUTBOUND_MAX_CONCURRENT", "0")
            ])
            .is_err()
        );
        assert!(cfg(&[("OUTBOUND_TO_ALLOW", "127.0.0.1"), ("OUTBOUND_CPS", "abc")]).is_err());
        assert!(cfg(&[("OUTBOUND_PROXY_URI", "http://x")]).is_err());
        assert!(cfg(&[("OUTBOUND_TO_ALLOW", "not-an-ip")]).is_err());
        assert!(cfg(&[("OUTBOUND_TO_ALLOW", "10.0.0.0/33")]).is_err());
    }

    #[test]
    fn allowlist_applies_with_proxy() {
        let c = cfg(&[
            ("OUTBOUND_PROXY_URI", "sip:p:5060"),
            ("OUTBOUND_TO_ALLOW", "10.0.0.0/8"),
        ])
        .unwrap()
        .unwrap();
        assert!(matches!(c.mode, OutboundMode::Proxy(_)));
        assert!(c.allow.unwrap().contains("10.9.9.9".parse().unwrap()));
    }
}
