"""Checks for docs/api: the AsyncAPI documents, the SIP header reference and the docs index.

Run: python3 -I -m unittest discover -s tests/docs   (needs PyYAML; else
     uv run --with pyyaml python -I -m unittest discover -s tests/docs)
"""

import pathlib
import re
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[2]
API = ROOT / "docs" / "api"

CALL_APP = API / "call-app-protocol.asyncapi.yaml"
MEDIA = API / "media-stream.asyncapi.yaml"
SIP_HEADERS = API / "sip-headers.md"
README = API / "README.md"

DEFAULT_HEADERS = [
    "X-Anchor-Id", "X-Anchor-Return", "X-Fork-Allow", "X-Fork-Auth", "X-Fork-Id",
    "X-Fork-Type", "X-Fork-Streams", "X-Handover-Seq", "X-Handover-Id", "X-Handover-Node",
]
HEADER_VARS = [
    "SIP_HDR_ANCHOR_ID", "SIP_HDR_ANCHOR_RETURN", "SIP_HDR_FORK_ALLOW", "SIP_HDR_FORK_AUTH",
    "SIP_HDR_FORK_ID", "SIP_HDR_FORK_TYPE", "SIP_HDR_FORK_STREAMS",
    "SIP_HDR_HANDOVER_SEQ", "SIP_HDR_HANDOVER_ID", "SIP_HDR_HANDOVER_NODE",
]


def load(path):
    return yaml.safe_load(path.read_text())


def messages(doc):
    """Every message object of a document: the component messages (`$ref`s are not followed
    twice, channels only point at components)."""
    return doc["components"]["messages"]


def examples_of(msg):
    return [e["payload"] for e in msg.get("examples", [])]


def string_literals(*dirs):
    """Every double-quoted string literal in the Rust sources under `dirs` that looks like a
    protocol message type: lower/camel case words, optionally `:`-separated (`session:new`,
    `ack`, `killAudio`, `jambonz:error`). Over-matching is fine, the test is a subset check;
    the regex is deliberately simple and does not parse Rust."""
    lit = re.compile(r'"([A-Za-z][A-Za-z]*(?::[A-Za-z]+)?)"')
    out = set()
    for d in dirs:
        for f in pathlib.Path(d).rglob("*.rs"):
            out.update(lit.findall(f.read_text()))
    return out


class AsyncApiDocs(unittest.TestCase):
    def test_asyncapi_version_and_channels(self):
        for path, channels in ((CALL_APP, {"app"}), (MEDIA, {"listen", "fork"})):
            doc = load(path)
            self.assertEqual(doc["asyncapi"], "3.0.0", path.name)
            self.assertEqual(set(doc["channels"]), channels, path.name)
        self.assertEqual(load(CALL_APP)["channels"]["app"]["address"], "/app")
        # listen is two-way (the app sends audio back); fork is one-way (receive only).
        ops = load(MEDIA)["operations"]
        self.assertEqual({o["action"] for o in ops.values() if o["channel"]["$ref"].endswith("/listen")},
                         {"send", "receive"})
        self.assertEqual({o["action"] for o in ops.values() if o["channel"]["$ref"].endswith("/fork")},
                         {"send"})

    def test_every_message_has_example(self):
        for path in (CALL_APP, MEDIA):
            msgs = messages(load(path))
            self.assertTrue(msgs, path.name)
            for name, m in msgs.items():
                self.assertTrue(examples_of(m), f"{path.name}: message {name} has no example")

    def test_channel_messages_resolve(self):
        for path in (CALL_APP, MEDIA):
            doc = load(path)
            names = set(messages(doc))
            for ch in doc["channels"].values():
                for ref in ch["messages"].values():
                    self.assertIn(ref["$ref"].rsplit("/", 1)[1], names, path.name)

    def test_call_app_message_types_match_engine(self):
        doc = load(CALL_APP)
        types = {p["type"] for m in messages(doc).values() for p in examples_of(m)}
        # The call-app protocol is implemented by engine-calls; killAudio (media socket) by engine-stream.
        engine = string_literals(ROOT / "crates/engine-calls/src")
        self.assertLessEqual(types, engine, f"not in engine-calls/src: {types - engine}")
        for required in ("session:new", "verb:hook", "ack", "call:status"):
            self.assertIn(required, types)
        media = load(MEDIA)
        # Engine events carry `event` (and for vad their own `type`, a subtype); the rest are app messages.
        mtypes = {p["type"] for m in messages(media).values() for p in examples_of(m)
                  if isinstance(p, dict) and "type" in p and "event" not in p}
        self.assertLessEqual(mtypes, string_literals(ROOT / "crates/engine-stream/src"))
        self.assertIn("killAudio", mtypes)
        self.assertLessEqual({"mark", "vad"}, mtypes)

    def test_envelope_examples(self):
        for m in messages(load(CALL_APP)).values():
            for p in examples_of(m):
                # An ack answers by msgid alone; every other message names the call.
                need = {"type", "msgid"} if p["type"] == "ack" else {"type", "msgid", "call_sid"}
                self.assertLessEqual(need, set(p))
                self.assertLessEqual(set(p), {"type", "msgid", "call_sid", "hook", "data", "command", "queueCommand"})

    def test_dtmf_on_listen(self):
        dtmf = [p for m in messages(load(MEDIA)).values() for p in examples_of(m)
                if isinstance(p, dict) and p.get("event") == "dtmf"]
        self.assertTrue(dtmf)

    def test_listen_vad_and_marks_messages(self):
        msgs = messages(load(MEDIA))
        for name in ("mark", "vadControl", "markEvent", "vadEvent", "utterance"):
            self.assertIn(name, msgs)
            self.assertIn(f"#/components/messages/{name}",
                          [r["$ref"] for r in load(MEDIA)["channels"]["listen"]["messages"].values()])
        ev = {p["type"]: p for p in examples_of(msgs["vadEvent"])}
        self.assertEqual(set(ev), {"speechStart", "speaking", "speechEnd"})
        self.assertEqual(set(ev["speechEnd"]), {"event", "type", "reason", "ms", "durationMs", "bytes"})
        self.assertEqual(ev["speechEnd"]["bytes"], ev["speechEnd"]["durationMs"] * 32)
        self.assertEqual({p["state"] for p in examples_of(msgs["markEvent"])}, {"played", "cleared"})
        caps = [p["capabilities"] for p in examples_of(msgs["listenMetadata"]) if "capabilities" in p]
        self.assertEqual(set(caps[0]), {"vad", "marks", "maxBufferMs"})

    def test_listen_vad_fields_match_engine(self):
        # Every vad field and bound the docs name must exist in the engine's parser.
        src = (ROOT / "crates/engine-calls/src/actions.rs").read_text()
        text = re.sub(r"\s+", " ", CALL_APP.read_text())
        for f in ("enabled", "threshold", "startMs", "endSilenceMs", "preRollMs",
                  "maxUtteranceMs", "trailingMs", "progressMs"):
            self.assertIn(f'"vad.{f}"', src)
            self.assertIn(f"| `{f}` |", text)
        self.assertIn("maxBufferMs", src)

    def test_fork_metadata_example_keys(self):
        ex = examples_of(messages(load(MEDIA))["forkMetadata"])[0]
        self.assertEqual(set(ex), {"callId", "forkId", "anchorId", "streams", "sampleRate",
                                   "encoding", "channels", "metadata"})
        self.assertEqual(ex["encoding"], "L16")


class AckTimeouts(unittest.TestCase):
    def test_ack_deadlines_match_engine(self):
        svc = (ROOT / "crates/engine-calls/src/service.rs").read_text()
        app = (ROOT / "crates/engine-calls/src/app_socket.rs").read_text()
        default = int(re.search(r'env_or\("APP_ACK_TIMEOUT_MS",\s*(\d+)u64', svc).group(1))
        cap = int(re.search(r"const MAX_ACK_TIMEOUT_MS: u64 = (\d+);", svc).group(1))
        hook = int(re.search(r"ACK_TIMEOUT: Duration = Duration::from_secs\((\d+)\)", app).group(1))
        phrase = re.compile(rf"APP_ACK_TIMEOUT_MS[(,]? ?(?:\(?default|, default) {default} ms,? (?:max|at most) {cap} ms")
        for path in (CALL_APP, README):
            text = re.sub(r"\s+", " ", path.read_text()).replace("`", "")
            self.assertRegex(text, phrase, path.name)
        text = re.sub(r"\s+", " ", CALL_APP.read_text())
        self.assertIn(f"`verb:hook` ack within {hook} s", text)
        # no stale claim that both acks share one deadline
        self.assertNotIn("session:new` and `verb:hook` need an `ack` carrying the same `msgid` within", text)


class SipHeaderDoc(unittest.TestCase):
    def test_sip_headers_doc_lists_every_default(self):
        text = SIP_HEADERS.read_text()
        for h in DEFAULT_HEADERS:
            self.assertIn(h, text)
        for v in HEADER_VARS + ["UNTRUSTED_STRIP_PREFIXES", "ANCHOR_TRUSTED_SOURCES",
                                "ANCHOR_NEXT_HOP_URI", "FORK_TOKEN_KEY", "FORK_TOKEN_CLAIM_ANCHOR",
                                "FORK_TOKEN_CLAIM_FORK", "FORK_URL_ALLOWLIST"]:
            self.assertIn(v, text)
        self.assertIn("X-Anchor-,X-Fork-,X-Handover-", text)

    def test_header_table_has_a_row_per_header(self):
        rows = [l for l in SIP_HEADERS.read_text().splitlines() if l.startswith("| `X-")]
        self.assertEqual(len(rows), 10)
        for r in rows:
            self.assertEqual(len(r.strip("|").split("|")), 5, r)

    def test_denial_reasons_and_metrics(self):
        text = SIP_HEADERS.read_text()
        for r in ("bad_token", "not_recvonly", "unknown_anchor", "fork_not_allowed", "wrong_source",
                  "rate_limited", "replayed", "not_configured", "draining"):
            self.assertIn(f"fork_denied_total{{reason=\"{r}\"}}", text)
        for m in ("anchor_fork_allow_invalid_total", "fork_attached_total", "fork_detached_total"):
            self.assertIn(m, text)

    def test_reasons_match_engine(self):
        src = (ROOT / "services/media-engine/src/forks.rs").read_text()
        # "other" is the engine's catch-all for an unlisted reason, not a documented one.
        for r in set(re.findall(r'fork_denied_total\{reason=\\"(\w+)\\"\}', src)) - {"other"}:
            self.assertIn(f'fork_denied_total{{reason="{r}"}}', SIP_HEADERS.read_text())


class ApiReadme(unittest.TestCase):
    def test_no_dead_links_in_api_readme(self):
        text = README.read_text()
        links = re.findall(r"\]\(([^)#\s]+)(?:#[^)]*)?\)", text)
        self.assertTrue(links)
        for l in links:
            if re.match(r"[a-z]+://", l):
                continue
            self.assertTrue((API / l).resolve().exists(), f"dead link {l}")
        for needed in ("call-app-protocol.asyncapi.yaml", "media-stream.asyncapi.yaml",
                       "sip-headers.md", "openapi.json"):
            self.assertIn(needed, text)
        self.assertIn("http://<host>:9001/docs", text)


class OnlyDocumentedHeaders(unittest.TestCase):
    def test_no_undocumented_x_headers(self):
        # The docs name only the ten default headers and the three strip prefixes; any other X- header
        # would be an undocumented part of the contract.
        allowed = set(DEFAULT_HEADERS) | {"X-Anchor-", "X-Fork-", "X-Handover-"}
        pat = re.compile(r"(?<![A-Za-z0-9-])X-[A-Za-z0-9-]+")
        for p in [CALL_APP, MEDIA, SIP_HEADERS, README, API / "openapi.json", ROOT / "README.md"]:
            for n, line in enumerate(p.read_text().splitlines(), 1):
                for h in pat.findall(line):
                    self.assertIn(h, allowed, f"{p.name}:{n}: {line}")


if __name__ == "__main__":
    unittest.main()
