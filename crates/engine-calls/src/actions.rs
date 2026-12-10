//! Call-app verbs (jambonz-compatible) as returned by the application (`ack` data and `command: redirect`).
//!
//! Both wire forms parse: `{"verb":"listen", ...}` and the short form `{"listen":{...}}`.

use engine_vad::{VadParams, validate_params};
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
    /// Playout buffer cap in ms (`bidirectionalAudio.maxBufferMs`), range 2000..=60000.
    pub max_buffer_ms: Option<u32>,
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
    /// Engine VAD settings: `Some` only when `vad.enabled` is true (every field defaulted and range-checked).
    pub vad: Option<VadParams>,
    /// A wrongly typed or out-of-range field found while parsing; `validate` reports it.
    parse_error: Option<String>,
}

impl ListenAction {
    /// Checks that the engine can run this action.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(e) = &self.parse_error {
            return Err(e.clone());
        }
        if self.vad.is_some() && engine_vad::VadRate::from_hz(self.sample_rate).is_none() {
            return Err("listen vad needs sampleRate 8000 or 16000".into());
        }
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

/// A field that is absent or null is `None`; present with the wrong type or outside `range` is an error.
fn typed_u32(
    v: Option<&Value>,
    name: &str,
    range: std::ops::RangeInclusive<u32>,
) -> Result<Option<u32>, String> {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let n = v
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| format!("listen {name} must be a whole number"))?;
    if range.contains(&n) {
        Ok(Some(n))
    } else {
        Err(format!(
            "listen {name} must be {}..={}, got {n}",
            range.start(),
            range.end()
        ))
    }
}

fn typed_f32(v: Option<&Value>, name: &str) -> Result<Option<f32>, String> {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    v.as_f64()
        .map(|f| Some(f as f32))
        .ok_or_else(|| format!("listen {name} must be a number"))
}

fn typed_bool(v: Option<&Value>, name: &str) -> Result<bool, String> {
    match v.filter(|v| !v.is_null()) {
        None => Ok(false),
        Some(v) => v
            .as_bool()
            .ok_or_else(|| format!("listen {name} must be true or false")),
    }
}

/// The `vad` block: `None` unless `enabled` is true. Omitted fields take the defaults.
fn parse_vad(v: Option<&Value>) -> Result<Option<VadParams>, String> {
    let Some(v) = v.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let Some(o) = v.as_object() else {
        return Err("listen vad must be an object".into());
    };
    if !typed_bool(o.get("enabled"), "vad.enabled")? {
        return Ok(None);
    }
    let d = VadParams::default();
    let end_silence_ms = typed_u32(o.get("endSilenceMs"), "vad.endSilenceMs", 0..=10000)?
        .unwrap_or(d.end_silence_ms);
    let params = VadParams {
        threshold: typed_f32(o.get("threshold"), "vad.threshold")?.unwrap_or(d.threshold),
        start_ms: typed_u32(o.get("startMs"), "vad.startMs", 0..=u32::MAX)?.unwrap_or(d.start_ms),
        end_silence_ms,
        pre_roll_ms: typed_u32(o.get("preRollMs"), "vad.preRollMs", 0..=u32::MAX)?
            .unwrap_or(d.pre_roll_ms),
        max_utterance_ms: typed_u32(o.get("maxUtteranceMs"), "vad.maxUtteranceMs", 0..=u32::MAX)?
            .unwrap_or(d.max_utterance_ms),
        trailing_ms: typed_u32(o.get("trailingMs"), "vad.trailingMs", 0..=u32::MAX)?
            .unwrap_or(end_silence_ms),
        progress_ms: typed_u32(o.get("progressMs"), "vad.progressMs", 0..=u32::MAX)?
            .unwrap_or(d.progress_ms),
    };
    validate_params(&params)?;
    Ok(Some(params))
}

/// The strict (new) fields of a listen action: `maxBufferMs` and the `vad` block.
fn parse_strict(p: &Map<String, Value>) -> Result<(Option<u32>, Option<VadParams>), String> {
    let bidi = p.get("bidirectionalAudio").and_then(Value::as_object);
    let max_buffer_ms = typed_u32(
        bidi.and_then(|b| b.get("maxBufferMs")),
        "bidirectionalAudio.maxBufferMs",
        2000..=60000,
    )?;
    Ok((max_buffer_ms, parse_vad(p.get("vad"))?))
}

fn parse_listen(p: &Map<String, Value>) -> ListenAction {
    let bidi = p.get("bidirectionalAudio").and_then(Value::as_object);
    let (max_buffer_ms, vad, parse_error) = match parse_strict(p) {
        Ok((m, v)) => (m, v, None),
        Err(e) => (None, None, Some(e)),
    };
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
        max_buffer_ms,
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
        vad,
        parse_error,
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

    /// A listen action built from the base form merged with `extra` (object keys override).
    fn listen(extra: Value) -> ListenAction {
        let mut v = json!({"verb":"listen","url":"ws://a:1/x","sampleRate":16000});
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let Action::Listen(l) = parse_action(&v) else {
            panic!()
        };
        l
    }

    #[test]
    fn listen_without_vad_has_none() {
        let l = listen(json!({}));
        assert_eq!(l.vad, None);
        assert_eq!(l.bidirectional.max_buffer_ms, None);
        assert!(l.validate().is_ok());
    }

    #[test]
    fn listen_vad_enabled_false_is_none() {
        let l = listen(json!({"vad": {"enabled": false, "startMs": 1}}));
        assert_eq!(l.vad, None);
        assert!(l.validate().is_ok());
        // Without `enabled` the block is off, and its other fields are not checked.
        let l = listen(json!({"vad": {"startMs": 1}}));
        assert_eq!(l.vad, None);
        assert!(l.validate().is_ok());
    }

    #[test]
    fn listen_vad_defaults() {
        let l = listen(json!({"vad": {"enabled": true}}));
        assert_eq!(l.vad, Some(VadParams::default()));
        assert!(l.validate().is_ok());
        // trailingMs follows an explicit endSilenceMs when omitted.
        let v = listen(json!({"vad": {"enabled": true, "endSilenceMs": 300}}))
            .vad
            .unwrap();
        assert_eq!((v.end_silence_ms, v.trailing_ms), (300, 300));
    }

    #[test]
    fn listen_vad_overrides() {
        let l = listen(
            json!({"vad": {"enabled": true, "threshold": 0.7, "startMs": 320,
            "endSilenceMs": 800, "preRollMs": 150, "maxUtteranceMs": 9000,
            "trailingMs": 400, "progressMs": 64}}),
        );
        assert_eq!(
            l.vad,
            Some(VadParams {
                threshold: 0.7,
                start_ms: 320,
                end_silence_ms: 800,
                pre_roll_ms: 150,
                max_utterance_ms: 9000,
                trailing_ms: 400,
                progress_ms: 64,
            })
        );
        assert!(l.validate().is_ok());
    }

    #[test]
    fn listen_vad_rejects_out_of_range() {
        let cases = [
            ("threshold", json!(0)),
            ("threshold", json!(1)),
            ("startMs", json!(31)),
            ("startMs", json!(2001)),
            ("endSilenceMs", json!(16)),
            ("endSilenceMs", json!(10001)),
            ("preRollMs", json!(1001)),
            ("maxUtteranceMs", json!(499)),
            ("maxUtteranceMs", json!(30001)),
            ("progressMs", json!(31)),
            ("progressMs", json!(1001)),
            ("trailingMs", json!(601)),
        ];
        for (field, value) in cases {
            let l = listen(json!({"vad": {"enabled": true, field: value}}));
            assert!(l.validate().is_err(), "{field}={value} must be rejected");
        }
    }

    #[test]
    fn listen_vad_accepts_range_edges() {
        let cases = [
            ("threshold", json!(0.01)),
            ("startMs", json!(32)),
            ("startMs", json!(2000)),
            ("endSilenceMs", json!(0)),
            ("endSilenceMs", json!(10000)),
            ("preRollMs", json!(0)),
            ("preRollMs", json!(1000)),
            ("maxUtteranceMs", json!(500)),
            ("maxUtteranceMs", json!(30000)),
            ("progressMs", json!(32)),
            ("progressMs", json!(1000)),
        ];
        for (field, value) in cases {
            let l = listen(json!({"vad": {"enabled": true, field: value}}));
            assert!(l.validate().is_ok(), "{field}={value} must be accepted");
        }
    }

    #[test]
    fn listen_vad_runs_at_8k_or_16k() {
        let l = listen(json!({"sampleRate": 8000, "vad": {"enabled": true}}));
        assert!(l.validate().is_ok());
        let l = listen(json!({"sampleRate": 16000, "vad": {"enabled": true}}));
        assert!(l.validate().is_ok());
        for rate in [24000, 32000, 48000] {
            let l = listen(json!({"sampleRate": rate, "vad": {"enabled": true}}));
            assert_eq!(
                l.validate(),
                Err("listen vad needs sampleRate 8000 or 16000".into())
            );
            let l = listen(json!({"sampleRate": rate, "vad": {"enabled": false}}));
            assert!(l.validate().is_ok());
        }
    }

    #[test]
    fn listen_vad_trailing_above_end_silence_rejected() {
        let l = listen(json!({"vad": {"enabled": true, "endSilenceMs": 600, "trailingMs": 601}}));
        assert!(l.validate().is_err());
        let l = listen(json!({"vad": {"enabled": true, "endSilenceMs": 600, "trailingMs": 600}}));
        assert!(l.validate().is_ok());
        // Omitted endSilenceMs means 600, so trailingMs 601 is still too large.
        let l = listen(json!({"vad": {"enabled": true, "trailingMs": 601}}));
        assert!(l.validate().is_err());
    }

    #[test]
    fn listen_vad_wrong_types_rejected() {
        let cases = [
            json!({"enabled": "yes"}),
            json!({"enabled": true, "startMs": "200"}),
            json!({"enabled": true, "threshold": "0.5"}),
            json!({"enabled": true, "trailingMs": "0"}),
            json!({"enabled": true, "endSilenceMs": -1}),
        ];
        for vad in cases {
            let l = listen(json!({ "vad": vad.clone() }));
            assert!(l.validate().is_err(), "{vad} must be rejected");
        }
        let l = listen(json!({"vad": "on"}));
        assert!(l.validate().is_err());
    }

    #[test]
    fn max_buffer_ms_parsed_and_ranged() {
        let with_buffer =
            |v: Value| listen(json!({"bidirectionalAudio": {"enabled": true, "maxBufferMs": v}}));
        assert_eq!(listen(json!({})).bidirectional.max_buffer_ms, None);
        assert_eq!(
            with_buffer(json!(2000)).bidirectional.max_buffer_ms,
            Some(2000)
        );
        assert!(with_buffer(json!(2000)).validate().is_ok());
        assert!(with_buffer(json!(60000)).validate().is_ok());
        assert!(with_buffer(json!(1999)).validate().is_err());
        assert!(with_buffer(json!(60001)).validate().is_err());
        assert!(with_buffer(json!("2000")).validate().is_err());
    }
}
