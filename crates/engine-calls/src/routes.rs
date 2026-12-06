//! Maps the dialled number to an application URL (`APP_ROUTES`).

use std::collections::HashMap;

pub const DEFAULT_ROUTES: &str = r#"{"*":"ws://127.0.0.1:8100/app"}"#;

#[derive(Debug, Clone, Default)]
pub struct Routes {
    map: HashMap<String, String>,
}

/// Host and port only: URLs may carry tokens in the path or query.
pub fn redact(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(u) => format!(
            "{}://{}",
            u.scheme(),
            match u.port() {
                Some(p) => format!("{}:{p}", u.host_str().unwrap_or("?")),
                None => u.host_str().unwrap_or("?").to_string(),
            }
        ),
        Err(_) => "<invalid url>".into(),
    }
}

impl Routes {
    /// Parse a JSON object `{"<number>": "ws://host:port/path", "*": "..."}`.
    /// Entries that are not ws:// URLs (wss:// is not supported yet) are dropped.
    pub fn from_json(s: &str) -> Result<Routes, String> {
        let raw: HashMap<String, serde_json::Value> =
            serde_json::from_str(s).map_err(|_| "APP_ROUTES is not a JSON object".to_string())?;
        let mut map = HashMap::new();
        for (k, v) in raw {
            match v.as_str().map(|u| (u, url::Url::parse(u))) {
                Some((u, Ok(p))) if p.scheme() == "ws" => {
                    map.insert(k, u.to_string());
                }
                // wss:// would only ever produce 503s until TLS lands (EN5).
                _ => tracing::warn!(route = %k, "APP_ROUTES entry ignored: not a ws:// url"),
            }
        }
        Ok(Routes { map })
    }

    /// `APP_ROUTES`, or the default `{"*":"ws://127.0.0.1:8100/app"}` when unset.
    /// Invalid JSON is a startup error (it would otherwise turn every call into a 404).
    pub fn from_env() -> Result<Routes, String> {
        Self::from_value(std::env::var("APP_ROUTES").ok().as_deref())
    }

    /// [`Routes::from_env`] for a given `APP_ROUTES` value (`None` = unset).
    pub fn from_value(v: Option<&str>) -> Result<Routes, String> {
        match v {
            None => {
                tracing::info!("APP_ROUTES not set, using default route * -> 127.0.0.1:8100");
                Self::from_json(DEFAULT_ROUTES)
            }
            Some(s) => {
                Self::from_json(s).map_err(|e| format!("{e} (APP_ROUTES={:?})", redact_routes(s)))
            }
        }
    }

    pub fn with_default(url: &str) -> Routes {
        let mut map = HashMap::new();
        map.insert("*".to_string(), url.to_string());
        Routes { map }
    }

    /// The application URL for an INVITE: the user part of the Request-URI first (the standard way to pick the
    /// resource, and what a B2BUA retargets), then the To user part, then `"*"`.
    /// An exact route for the Request-URI user wins over an exact route for the To user.
    pub fn resolve_call(&self, request_uri: &str, to: &str) -> Option<&str> {
        if let Some(user) = request_uri_user(request_uri)
            && let Some(u) = self.map.get(user)
        {
            return Some(u.as_str());
        }
        self.resolve(to)
    }

    /// The application URL registered under exactly `key` (`"*"` included); no wildcard fallback.
    pub fn get_key(&self, key: &str) -> Option<&str> {
        self.map.get(key).map(String::as_str)
    }

    /// The application URL for a SIP `to` value, falling back to `"*"`.
    pub fn resolve(&self, to: &str) -> Option<&str> {
        let user = user_part(to);
        self.map
            .get(user)
            .or_else(|| self.map.get("*"))
            .map(String::as_str)
    }
}

/// An invalid `APP_ROUTES` value for an error message: its length only, since route URLs may
/// carry tokens.
fn redact_routes(s: &str) -> String {
    format!("<{} bytes>", s.len())
}

/// The user part of a Request-URI, or `None` when it has no user (`sip:host:5060`, empty): a bare host is
/// not a route key, so the caller falls back to the To user instead of looking the host up.
pub fn request_uri_user(uri: &str) -> Option<&str> {
    let mut s = uri.trim();
    if let (Some(a), Some(b)) = (s.find('<'), s.find('>'))
        && a < b
    {
        s = &s[a + 1..b];
    }
    for scheme in ["sips:", "sip:", "tel:"] {
        if let Some(rest) = s.strip_prefix(scheme) {
            s = rest;
            break;
        }
    }
    let (user, _host) = s.split_once('@')?;
    let user = user.split(';').next().unwrap_or(user).trim();
    (!user.is_empty()).then_some(user)
}

/// User part of a SIP URI such as `"Name" <sip:+15551234@host>;tag=x` or `sip:1234@host`.
pub fn user_part(to: &str) -> &str {
    let mut s = to.trim();
    if let (Some(a), Some(b)) = (s.find('<'), s.find('>'))
        && a < b
    {
        s = &s[a + 1..b];
    }
    for scheme in ["sips:", "sip:", "tel:"] {
        if let Some(rest) = s.strip_prefix(scheme) {
            s = rest;
            break;
        }
    }
    let s = s.split('@').next().unwrap_or(s);
    s.split(';').next().unwrap_or(s).trim()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_key_exact_only() {
        let r = Routes::from_json(r#"{"*":"ws://any"}"#).unwrap();
        assert_eq!(r.get_key("*"), Some("ws://any"));
        assert_eq!(r.get_key("1234"), None);
    }

    #[test]
    fn request_uri_user_wins_then_to_then_wildcard() {
        let r = Routes::from_json(
            r#"{"+15550001001":"ws://bot","+15550001002":"ws://dialled","*":"ws://any"}"#,
        )
        .unwrap();
        // A B2BUA retry leg: the Request-URI names the target, To is still the dialled number.
        assert_eq!(
            r.resolve_call(
                "sip:+15550001001@198.51.100.1:15060",
                "<sip:+15550001002@198.51.100.10:5060>"
            ),
            Some("ws://bot")
        );
        // no route for the R-URI user: the To user, then the wildcard
        assert_eq!(
            r.resolve_call("sip:nobody@h", "<sip:+15550001002@h>"),
            Some("ws://dialled")
        );
        assert_eq!(
            r.resolve_call("sip:nobody@h", "<sip:other@h>"),
            Some("ws://any")
        );
        // unknown Request-URI: today's behaviour (To, then "*")
        assert_eq!(
            r.resolve_call("", "<sip:+15550001002@h>"),
            Some("ws://dialled")
        );
        let strict = Routes::from_json(r#"{"+15550001001":"ws://bot"}"#).unwrap();
        assert_eq!(
            strict.resolve_call("sip:+15550001002@h", "<sip:+15550001002@h>"),
            None
        );
        assert_eq!(
            strict.resolve_call("sip:+15550001001@h", "<sip:+15550001002@h>"),
            Some("ws://bot")
        );
    }

    #[test]
    fn request_uri_user_extraction() {
        assert_eq!(
            request_uri_user("sip:+15550001001@198.51.100.1:15060"),
            Some("+15550001001")
        );
        assert_eq!(request_uri_user("<sip:bot@h;transport=udp>"), Some("bot"));
        assert_eq!(request_uri_user("sips:alice;ph=1@h"), Some("alice"));
        // no user: a bare host (and port) is not a route key
        assert_eq!(request_uri_user("sip:198.51.100.1:15060"), None);
        assert_eq!(request_uri_user("sip:host"), None);
        assert_eq!(request_uri_user("sip:@host"), None);
        assert_eq!(request_uri_user(""), None);
        assert_eq!(request_uri_user("   "), None);
        // a route table that happens to hold the host must not match it: fall back to the To user
        let r = Routes::from_json(r#"{"198.51.100.1:15060":"ws://host","+1555":"ws://dialled"}"#)
            .unwrap();
        assert_eq!(
            r.resolve_call("sip:198.51.100.1:15060", "<sip:+1555@h>"),
            Some("ws://dialled")
        );
        assert_eq!(r.resolve_call("", "<sip:+1555@h>"), Some("ws://dialled"));
    }

    #[test]
    fn extracts_user_part() {
        assert_eq!(
            user_part("\"Name\" <sip:+15551234@host>;tag=abc"),
            "+15551234"
        );
        assert_eq!(user_part("sip:1234@host"), "1234");
        assert_eq!(user_part("<sip:1234@host:5060;transport=udp>"), "1234");
        assert_eq!(user_part("sips:bob@h"), "bob");
        assert_eq!(user_part("tel:+4930123"), "+4930123");
        assert_eq!(user_part("sip:1234;phone-context=x@host"), "1234");
        assert_eq!(user_part("sip:host"), "host");
    }

    #[test]
    fn resolves_with_default() {
        let r = Routes::from_json(
            r#"{"1234":"ws://a:1/x","*":"ws://b:2/y","bad":"http://c","sec":"wss://c:1/x","n":5}"#,
        )
        .unwrap();
        assert_eq!(r.resolve("sip:1234@h"), Some("ws://a:1/x"));
        assert_eq!(r.resolve("sip:9999@h"), Some("ws://b:2/y"));
        assert_eq!(r.resolve("sip:bad@h"), Some("ws://b:2/y"));
        assert_eq!(
            r.resolve("sip:sec@h"),
            Some("ws://b:2/y"),
            "wss route dropped"
        );
        let none = Routes::from_json(r#"{"1234":"ws://a:1/x"}"#).unwrap();
        assert_eq!(none.resolve("sip:9@h"), None);
        assert!(Routes::from_json("not json").is_err());
        assert!(Routes::from_json("[1]").is_err());
    }

    #[test]
    fn invalid_app_routes_is_an_error_not_an_empty_table() {
        let e = Routes::from_value(Some("{not json")).unwrap_err();
        assert!(e.contains("APP_ROUTES"), "{e}");
        assert!(!e.contains("not json"), "value not echoed: {e}");
        assert!(Routes::from_value(Some("[1]")).is_err());
        let d = Routes::from_value(None).unwrap();
        assert_eq!(d.resolve("sip:1@h"), Some("ws://127.0.0.1:8100/app"));
        let ok = Routes::from_value(Some(r#"{"1":"ws://a:1/x"}"#)).unwrap();
        assert_eq!(ok.resolve("sip:1@h"), Some("ws://a:1/x"));
    }

    #[test]
    fn redaction_keeps_host_and_port_only() {
        assert_eq!(redact("ws://h:81/media/SECRET?token=x"), "ws://h:81");
        assert_eq!(redact("garbage"), "<invalid url>");
    }
}
