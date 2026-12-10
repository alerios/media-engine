"""Draws the isometric architecture diagrams of media-engine, voice-jev and the self-hosted decision server.

    python3 docs/assets/isometric/diagrams.py            # docs/assets/media-engine-isometric.svg
    python3 docs/assets/isometric/diagrams.py OUT_DIR    # all three into OUT_DIR

The voice-jev and decision-server diagrams are copied into voice-jev
(docs/assets/voice-jev-isometric.svg and infra/aws-gpu/decision-aws-server-isometric.svg).
"""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parent))
from iso import new  # noqa: E402

OUT = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path(__file__).resolve().parent.parent
OUT.mkdir(parents=True, exist_ok=True)
EXT = 220


def sx(x):
    return x + (1 if x >= 11 else 0) + (2 if x >= 20.5 else 0)


def sy(y):
    return y + (1.5 if y >= 5.5 else 0) + (1.5 if y >= 14 else 0)


class Spaced:
    """Same layout, wider aisles and lower blocks so the flows between them stay visible."""

    def __init__(self, iso):
        self.i = iso

    def platform(self, x, y, z, w, d, h, *a, **k):
        self.i.platform(sx(x), sy(y), z, sx(x + w) - sx(x), sy(y + d) - sy(y), h, *a, **k)

    def block(self, x, y, z, w, d, h, *a, external=False, **k):
        h = min(h, 2.6) * .7 if external else h * .72
        self.i.block(sx(x), sy(y), z, sx(x + w) - sx(x), sy(y + d) - sy(y), h, *a, external=external, **k)

    def flow(self, path, z, *a, lpos=None, **k):
        self.i.flow([(sx(px), sy(py)) for px, py in path], z, *a, lpos=None if lpos is None else (sx(lpos[0]), sy(lpos[1])), **k)

    def note(self, x, y, z, *a, **k):
        self.i.note(sx(x), sy(y), z, *a, **k)

    def render(self, *a, **k):
        return self.i.render(*a, **k)


def media_engine():
    d = Spaced(new("me"))
    d.platform(-1, -1, 0, 32, 24, 1, "MEDIA-ENGINE · ONE RUST PROCESS · LINUX", hue=195, sub="EDITION 2024 · ENGINE-* CRATES")
    z = 1
    d.block(2, 15, z, 8, 7, 2.2, "rvoip SIP + RTP core", ["rvoip-sip 0.5.1 (pinned fork)", "UAS + UAC · RFC 4028 timers", "PCMU/PCMA 8 kHz · DTMF PT 101"], hue=172, tag="voip.rs")
    d.block(12, 15, z, 7, 7, 1.8, "Call control", ["CallControl trait", "RTP watchdog, hold-aware", "SIGTERM drain ≤ 10 s"], hue=252, tag="engine.rs")
    d.block(21, 15, z, 8, 7, 1.8, "engine-calls", ["app socket client (WS)", "APP_ROUTES: R-URI → To → *", "verbs: listen · hangup · pause"], hue=285, tag="in-process")
    d.block(2, 6, z, 8, 7, 1.8, "Media bridge", ["bridge.rs · media_io.rs", "resample 8k ↔ 16k (rubato)", "20 ms pacing · silence fill"], hue=200, tag="engine-media")
    d.block(12, 6, z, 7, 7, 1.8, "engine-vad", ["Silero v5 · tract (pure Rust)", "VadPool · 32 ms batches", "one clip per utterance"], hue=38, tag="opt-in")
    d.block(21, 6, z, 8, 7, 1.8, "engine-stream", ["listen stream · event queue", "playout buffer 2–60 s", "marks · killAudio · DTMF"], hue=210)
    d.block(2, 0, z, 8, 4.5, 1.3, "Anchor & forks", ["B/C relay · handover", "fork_token HS256"], hue=330)
    d.block(12, 0, z, 7, 4.5, 1.3, "Calls API", ["/v1/calls · outbound", "CPS + concurrency caps"], hue=140)
    d.block(21, 0, z, 8, 4.5, 1.3, "engine-common", ["health · metrics · docs", "config · telemetry"], hue=160)

    d.block(-11, 15, 0, 8, 7, 3, "SBC / SIP router", ["OpenSIPS · Kamailio · carrier", "routing · NAT · filtering"], hue=EXT, external=True)
    d.block(33, 6, 0, 8, 16, 3.4, "Your call app", ["e.g. voice-jev voice-app", "/app + /media WebSockets", "any language"], hue=290, external=True)
    d.block(2, -11, 0, 8, 7, 2.4, "Recorders · analytics", ["read-only media forks"], hue=330, external=True)
    d.block(12, -11, 0, 7, 7, 2.4, "Operator / CRM", ["places and ends calls"], hue=140, external=True)
    d.block(21, -11, 0, 8, 7, 2.4, "Prometheus", ["scrape · Swagger UI"], hue=160, external=True)

    d.flow([(-3, 18.5), (2, 18.5)], z, "SIP :5060 · RTP\n20000–20999", hue=172)
    d.flow([(10, 18.5), (12, 18.5)], z, hue=252)
    d.flow([(19, 18.5), (21, 18.5)], z, hue=285)
    d.flow([(29, 18.5), (33, 18.5)], z, "app socket · JSON\nsession:new · ack · verb:hook", hue=285, lpos=(31, 20.6))
    d.flow([(6, 15), (6, 13)], z, "AudioFrame 8 kHz", hue=200, lpos=(6, 14))
    d.flow([(10, 9.5), (12, 9.5)], z, hue=38)
    d.flow([(19, 9.5), (21, 9.5)], z, hue=38)
    d.flow([(29, 9.5), (33, 9.5)], z, "media socket · WS\nL16 PCM · DTMF · VAD clips", hue=200, lpos=(31, 11.6))
    d.flow([(2, 2.6), (0.4, 2.6), (0.4, 16.8), (2, 16.8)], z, "legs B/C relay", hue=330, lpos=(0.4, 5.5))
    d.flow([(12, 3.4), (11, 3.4), (11, 16.4), (12, 16.4)], z, "originate", hue=140, lpos=(11, 14.2))
    d.flow([(6, 0), (6, -4)], z, "forks: SIP dial-in · WS", hue=330, lpos=(6, -2.2))
    d.flow([(15.5, -4), (15.5, 0)], z, "REST :9080 · bearer", hue=140, lpos=(15.5, -2.2))
    d.flow([(25, 0), (25, -4)], z, ":9001 /metrics", hue=160, lpos=(25, -2.2))
    foot = "measured: ~0.007 vCPU per call (p95) · 240 MB + ~1 MB per call\n2,000 concurrent calls on one c7i.8xlarge at 56% CPU p95"
    return d.render("media-engine", "SIP + RTP in, a WebSocket call-app API out · one process, no media server behind it",
                    [(172, "SIP & RTP"), (252, "call control"), (285, "app socket"), (200, "audio path"), (38, "engine VAD"),
                     (330, "anchor & forks"), (140, "REST & ops"), (EXT, "outside the engine (dashed)")], foot=foot)


def voice_jev():
    d = Spaced(new("vj"))
    d.platform(-1, -1, 0, 32, 24, 1, "VOICE-APP · PYTHON · FASTAPI", hue=285, sub="NO STT · NO LLM")
    d.platform(35, 3, 0, 23, 20, 1, "DECISION ENGINE · :8088", hue=38, sub="ONE ENDPOINT")
    z = 1
    d.block(2, 15, z, 8, 7, 1.8, "Call socket", ["/app · CallRegistry", "session:new → listen", "transfer webhook"], hue=285, tag="app.py")
    d.block(12, 15, z, 7, 7, 2.2, "Dialogue runner", ["YAML nodes · Runner", "u2_inbound · outbound_amd", "CallLog"], hue=262, tag="runtime/")
    d.block(21, 15, z, 8, 7, 1.8, "DecideClient", ["audio + closed questions", "→ POST /v1/decide", "thresholds live here"], hue=38, tag="decide.py")
    d.block(2, 6, z, 8, 7, 1.8, "Media socket", ["/media/{token} · WsMedia", "L16 in · prompts out", "engine VAD clips"], hue=200, tag="app.py")
    d.block(12, 6, z, 7, 7, 1.8, "TurnEngine", ["listen → decide → act", "Pacer · EnginePlayout", "marks · barge-in"], hue=230, tag="turns.py")
    d.block(21, 6, z, 8, 7, 1.8, "VadBatcher", ["Silero (Python), 32 ms", "fallback when the engine", "offers no VAD"], hue=45, tag="vad_batch.py")
    d.block(2, 0, z, 8, 4.5, 1.3, "serve.py workers", [":8100 SO_REUSEPORT", "media :8200 + k"], hue=300)
    d.block(12, 0, z, 7, 4.5, 1.3, "CachedTts", ["Gemini · Cloudflare · mock"], hue=180)
    d.block(21, 0, z, 8, 4.5, 1.3, "Metrics", ["/metrics · PlayoutClock"], hue=160)

    d.block(37, 15, z, 9, 7, 1.8, "FastAPI /v1/decide", ["one endpoint", "profile → provider", "404 · 422 · 502"], hue=38, tag="api.py")
    d.block(48, 15, z, 8, 7, 2.2, "Pipeline", ["decode 16 kHz mono", "checks → emulate → chunk", "parallel → normalize"], hue=28, tag="service.py")
    d.block(37, 5, z, 9, 7, 1.5, "profiles.yaml", ["name → kind · model · params", "questions/amd.yaml", "no thresholds"], hue=50)
    d.block(48, 5, z, 8, 7, 1.8, "Providers", ["clef_omni · gemini · hume", "duplexjev · qwen_audio_jev", "http_generic · mock"], hue=18, tag="providers/")

    d.block(-11, 6, 0, 8, 16, 3.4, "media-engine", ["SIP + RTP, Rust", "engine VAD · playout", "marks"], hue=195, external=True)
    d.block(12, -11, 0, 7, 7, 2.4, "TTS vendors", ["Gemini · Cloudflare Aura"], hue=180, external=True)
    d.block(61, 5, 0, 8, 7, 2.6, "Hosted models", ["Gemini · Hume", "HF Spaces"], hue=18, external=True)
    d.block(48, -9, 0, 8, 7, 2.6, "Clef GPU servers", ["self-hosted on AWS", "one per GPU"], hue=140, external=True)

    d.flow([(-3, 18.5), (2, 18.5)], z, "app socket\nsession:new · ack", hue=285, lpos=(-0.5, 20.4))
    d.flow([(-3, 9.5), (2, 9.5)], z, "media socket\nL16 · VAD events", hue=200, lpos=(-0.5, 11.4))
    d.flow([(10, 18.5), (12, 18.5)], z, hue=262)
    d.flow([(19, 18.5), (21, 18.5)], z, hue=38)
    d.flow([(29, 18.5), (37, 18.5)], z, "POST /v1/decide\naudio + questions → probabilities", hue=38, lpos=(33, 20.8))
    d.flow([(10, 9.5), (12, 9.5)], z, hue=200)
    d.flow([(15.5, 13), (15.5, 15)], z, hue=230)
    d.flow([(19, 9.5), (21, 9.5)], z, hue=45)
    d.flow([(15.5, 4.5), (15.5, 6)], z, hue=180)
    d.flow([(15.5, -4), (15.5, 0)], z, "speech synthesis", hue=180, lpos=(15.5, -2.2))
    d.flow([(46, 18.5), (48, 18.5)], z, hue=28)
    d.flow([(52, 15), (52, 12)], z, hue=18)
    d.flow([(41.5, 12), (41.5, 15)], z, hue=50)
    d.flow([(56, 8.5), (61, 8.5)], z, "vendor APIs", hue=18, lpos=(58.5, 10))
    d.flow([(52, 5), (52, -2)], z, "HTTP · least in-flight", hue=140, lpos=(52, 1.6))
    foot = "audio decision models only: audio + closed questions in, a probability per option out\nno speech-to-text, no LLM, no realtime speech model anywhere"
    return d.render("voice-jev", "voice-app runs the dialogue, the Decision Engine asks audio models closed questions",
                    [(285, "call sockets"), (230, "turns & dialogue"), (38, "decisions"), (180, "TTS"), (18, "model providers"),
                     (EXT, "outside (dashed)")], foot=foot)


def decision_aws():
    d = new("aw")
    d.platform(-1, -1, 0, 43, 28, .6, "VPC · PRIVATE SUBNETS · ONE SELF-REFERENCING SG · NO INBOUND", hue=205, sub="US-WEST-2 · ONE AZ")
    d.platform(1, 7, .6, 12, 19, .7, "c7i APP BOX", hue=285, grid=False)
    d.platform(16, 3, .6, 23, 23, .7, "g7e.48xlarge · 8 × RTX PRO 6000 96 GB", hue=140, grid=False)
    z = 1.3
    d.block(2, 8, z, 10, 4.5, 1.3, "voice-app", ["W workers · dialogue"], hue=285)
    d.block(2, 14, z, 10, 4.5, 1.5, "Decision Engine", ["profile clef-omni-rig"], hue=38)
    d.block(2, 20, z, 10, 4.5, 1.3, "UrlPool", ["http_generic · least in-flight", "fail over once on connect"], hue=50)
    for i in range(8):
        col, row = i % 4, i // 4
        d.block(17.5 + col * 5, 5 + row * 6, z, 4, 4, 2.2, f"GPU {i}", [f"clef_server :{8000 + i}", "Clef-omni bf16", "lock · ~165 ms"], hue=140 + (i % 2) * 8,
                tag=f"CUDA {i}")
    d.block(17.5, 18, z, 10, 6, .9, "NVMe weights", ["downloaded once per box", "62.6 GB GPU memory per copy"], hue=170)
    d.block(29.5, 18, z, 7.5, 6, .9, "On-box TTL", ["shutdown -h +120", "→ terminate, disk too"], hue=0)

    d.block(-12, 8, 0, 8, 4.5, 2.6, "media-engine", ["c7i.8xlarge"], hue=195, external=True)
    d.block(-12, -9, 0, 8, 6, 2.4, "Operator laptop", ["aws ssm start-session"], hue=205, external=True)
    d.block(21, -12, 0, 8, 6, 2.4, "CloudWatch alarm", ["idle 45 min (< 2% CPU)"], hue=0, external=True)
    d.block(31, -12, 0, 8, 6, 2.4, "EventBridge rule", ["24 h backstop reaper"], hue=0, external=True)
    d.block(44, 17, 0, 8, 8, 2.6, "Hugging Face", ["Clef-omni weights"], hue=205, external=True)

    d.flow([(-4, 10.25), (2, 10.25)], z, "app + media sockets", hue=285, lpos=(-1, 12))
    d.flow([(7, 12.5), (7, 14)], z, hue=38)
    d.flow([(7, 18.5), (7, 20)], z, hue=50)
    d.flow([(12, 22.25), (14.5, 22.25), (14.5, 10), (37.5, 10)], z, "HTTP :8000+i\n16 kHz audio · questions", hue=140, lpos=(14.5, 15.5))
    d.flow([(-4, -6), (18.5, -6), (18.5, 3)], .6, "SSM tunnel · no open ports", hue=205, lpos=(7, -6))
    d.flow([(25, -6), (25, 3)], .6, "terminate", hue=0, lpos=(25, -1.5))
    d.flow([(35, -6), (35, 3)], .6, "terminate", hue=0, lpos=(35, -1.5))
    d.flow([(44, 21), (39, 21)], .6, "egress: weights", hue=205, lpos=(41.5, 22.6))
    foot = ("lock mode (default): one request per GPU at a time · ~165 ms GPU per decision · 5.5–6 decisions/s per GPU\n"
                      "batch mode (opt-in, CLEF_BATCH_MAX=8, 15 ms wait): up to 14.9/s per GPU, p95 720 ms at 15/s\n"
                      "g7e.4xlarge = the same stack with 1 GPU · three independent off-switches: TTL, idle alarm, 24 h reaper")
    return d.render("decision server on AWS", "self-hosted Clef-omni behind the Decision Engine · one server process per GPU",
                    [(285, "app box"), (140, "GPU servers"), (0, "off-switches"), (205, "access & egress"), (EXT, "outside the VPC (dashed)")], foot=foot)


ALL = (("media-engine", media_engine), ("voice-jev", voice_jev), ("decision-aws-server", decision_aws))
for name, fn in ALL if len(sys.argv) > 1 else ALL[:1]:
    (OUT / f"{name}-isometric.svg").write_text(fn())
    print("wrote", OUT / f"{name}-isometric.svg")
