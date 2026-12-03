//! Call-app verbs (jambonz-compatible) as returned by the application (`ack` data and `command: redirect`).
//!
//! Both wire forms parse: `{"verb":"listen", ...}` and the short form `{"listen":{...}}`.

use serde_json::{Map, Value};

/// Most actions accepted from one message; the rest are dropped.
pub const MAX_ACTIONS: usize = 64;
/// Sample rate used when the listen action gives none.
pub const DEFAULT_SAMPLE_RATE: u32 = 8000;

#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    Answer,
    Listen(ListenAction),
    Hangup,
    Pause {
        length: u32,
    },
    /// A verb this engine does not implement (its name).
    Unsupported(String),
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Bidirectional {
    pub enabled: bool,
    pub streaming: bool,
    pub sample_rate: Option<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ListenAction {
    pub url: String,
    pub sample_rate: u32,
    pub mix_type: Option<String>,
    pub bidirectional: Bidirectional,
    pub pass_dtmf: bool,
    pub action_hook: Option<String>,
    pub metadata: Map<String, Value>,
}

impl ListenAction {
    /// Checks that the engine can run this action.
    pub fn validate(&self) -> Result<(), String> {
        let url = url::Url::parse(&self.url).map_err(|_| "listen url is not a valid URL")?;
        match url.scheme() {
            "ws" => {}
            "wss" => return Err("wss:// listen urls are not supported yet".into()),
            _ => return Err("listen url must be ws://".into()),
        }
        if self.sample_rate == 0 {
            return Err("listen sampleRate must not be 0".into());
        }
        Ok(())
    }
}

/// Parse an `ack` data array (or a single action object). Anything else is an empty list.
pub fn parse_actions(v: &Value) -> Vec<Action> {
    match v {
        Value::Array(a) => a.iter().take(MAX_ACTIONS).map(parse_action).collect(),
        Value::Object(_) => vec![parse_action(v)],
        _ => vec![],
    }
}

fn parse_action(v: &Value) -> Action {
    let Some(obj) = v.as_object() else {
        return Action::Unsupported("<invalid>".into());
    };
    let (verb, params): (String, Value) = if let Some(Value::String(verb)) = obj.get("verb") {
        (verb.clone(), v.clone())
    } else if obj.len() == 1 {
        let (k, p) = obj.iter().next().expect("len 1");
        (k.clone(), p.clone())
    } else {
        return Action::Unsupported("<invalid>".into());
    };
    let p = params.as_object().cloned().unwrap_or_default();
    match verb.as_str() {
        "answer" => Action::Answer,
        "hangup" => Action::Hangup,
        "pause" => match p.get("length").and_then(Value::as_u64) {
            Some(n) => Action::Pause {
                length: u32::try_from(n).unwrap_or(u32::MAX),
            },
            None => Action::Unsupported("pause".into()),
        },
        "listen" => Action::Listen(parse_listen(&p)),
        _ => Action::Unsupported(verb.chars().take(40).collect()),
    }
}

fn u32_of(v: Option<&Value>) -> Option<u32> {
    // A present but malformed number becomes 0, which validation rejects.
    v.map(|v| v.as_u64().and_then(|n| u32::try_from(n).ok()).unwrap_or(0))
}

fn parse_listen(p: &Map<String, Value>) -> ListenAction {
    let bidi = p.get("bidirectionalAudio").and_then(Value::as_object);
    let bidirectional = Bidirectional {
        enabled: bidi
            .and_then(|b| b.get("enabled"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        streaming: bidi
            .and_then(|b| b.get("streaming"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        sample_rate: u32_of(bidi.and_then(|b| b.get("sampleRate"))),
    };
    let sample_rate = u32_of(p.get("sampleRate"))
        .or(bidirectional.sample_rate)
        .unwrap_or(DEFAULT_SAMPLE_RATE);
    let action_hook = match p.get("actionHook") {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        Some(Value::Object(o)) => o.get("url").and_then(Value::as_str).map(str::to_string),
        _ => None,
    };
    ListenAction {
        url: p
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        sample_rate,
        mix_type: p.get("mixType").and_then(Value::as_str).map(str::to_string),
        bidirectional,
        pass_dtmf: p.get("passDtmf").and_then(Value::as_bool).unwrap_or(false),
        action_hook,
        metadata: p
            .get("metadata")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn long_and_short_forms() {
        let a = parse_actions(&json!([
            {"verb":"listen","url":"ws://h:1/m","sampleRate":16000,
             "bidirectionalAudio":{"enabled":true,"streaming":true,"sampleRate":16000},
             "passDtmf":true,"actionHook":"voicejev","metadata":{"k":1}},
            {"listen":{"url":"ws://h:1/m"}},
            {"hangup":{}}, {"verb":"answer"}, {"pause":{"length":2}},
            {"say":{"text":"x"}}, {"verb":"gather"}, 5, {"a":1,"b":2}
        ]));
        let Action::Listen(l) = &a[0] else { panic!() };
        assert_eq!(l.sample_rate, 16000);
        assert!(l.bidirectional.enabled && l.pass_dtmf);
        assert_eq!(l.action_hook.as_deref(), Some("voicejev"));
        assert_eq!(l.metadata["k"], 1);
        let Action::Listen(l2) = &a[1] else { panic!() };
        assert_eq!(l2.sample_rate, 8000);
        assert!(!l2.bidirectional.enabled);
        assert_eq!(a[2], Action::Hangup);
        assert_eq!(a[3], Action::Answer);
        assert_eq!(a[4], Action::Pause { length: 2 });
        assert_eq!(a[5], Action::Unsupported("say".into()));
        assert_eq!(a[6], Action::Unsupported("gather".into()));
        assert_eq!(a[7], Action::Unsupported("<invalid>".into()));
        assert_eq!(a[8], Action::Unsupported("<invalid>".into()));
    }

    #[test]
    fn list_is_capped_and_garbage_is_empty() {
        let many: Vec<Value> = (0..200).map(|_| json!({"verb":"answer"})).collect();
        assert_eq!(parse_actions(&Value::Array(many)).len(), MAX_ACTIONS);
        assert!(parse_actions(&json!("x")).is_empty());
        assert!(parse_actions(&Value::Null).is_empty());
    }

    #[test]
    fn listen_validation() {
        let mk = |url: &str, rate: Value| {
            let Action::Listen(l) =
                parse_action(&json!({"verb":"listen","url":url,"sampleRate":rate}))
            else {
                panic!()
            };
            l
        };
        assert!(mk("ws://a:1/x", json!(16000)).validate().is_ok());
        assert!(mk("wss://a:1/x", json!(16000)).validate().is_err());
        assert!(mk("http://a/x", json!(16000)).validate().is_err());
        assert!(mk("nonsense", json!(16000)).validate().is_err());
        assert!(mk("ws://a:1/x", json!(0)).validate().is_err());
        assert!(mk("ws://a:1/x", json!("fast")).validate().is_err());
    }
}
