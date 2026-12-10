"""Minimal listen-only call app for media-engine: records each call to a WAV file.

A starting point for a recorder, a real-time transcription bot or call analytics: the engine streams the
caller's audio here as 16-bit PCM; this app never sends audio back.

    pip install -r requirements.txt && python listener.py      # listens on :8090
    APP_ROUTES='{"*":"ws://127.0.0.1:8090/app"}'               # in the engine's environment

Options (environment):
    PORT          default 8090
    PUBLIC_HOST   the host the ENGINE uses to reach this app (default 127.0.0.1)
    MAX_SECONDS   hang up after this many seconds (default 0: record until the caller hangs up)
    ENGINE_VAD=1  ask the engine for voice activity detection: instead of continuous audio, one clip per
                  utterance (needs the engine's VAD model; otherwise the first frame says capabilities.vad=false
                  and the stream stays continuous)

Recordings go to ./recordings/<callId>.wav (continuous) or ./recordings/<callId>-<n>.wav (one per utterance).
"""
import asyncio
import json
import os
import pathlib
import wave

from websockets.asyncio.server import serve

PORT = int(os.environ.get("PORT", "8090"))
PUBLIC_HOST = os.environ.get("PUBLIC_HOST", "127.0.0.1")
MAX_SECONDS = float(os.environ.get("MAX_SECONDS", "0"))
ENGINE_VAD = os.environ.get("ENGINE_VAD") == "1"
RATE = 8000  # the phone leg's own rate: nothing is resampled (engine VAD runs at 8000 or 16000)
OUT = pathlib.Path("recordings")


async def app_socket(ws):
    """The call-app socket: one connection per call, JSON messages {type, msgid, call_sid, hook?, data}."""
    async for raw in ws:
        msg = json.loads(raw)
        data = msg.get("data") or {}
        kind = msg.get("type")
        if kind == "session:new":
            print(f"session:new {data.get('direction')} call_id={data.get('call_id')} from={data.get('from')}", flush=True)
            listen = {
                "verb": "listen",
                "url": f"ws://{PUBLIC_HOST}:{PORT}/media/{msg['call_sid']}",
                "sampleRate": RATE,
                "actionHook": "listener-done",
            }
            if ENGINE_VAD:
                listen["vad"] = {"enabled": True, "endSilenceMs": 600}
            await ws.send(json.dumps({"type": "ack", "msgid": msg["msgid"], "data": [listen]}))
        elif kind == "verb:hook":
            # The media socket closed (we hung up, or the engine stopped the stream): end the call.
            print(f"verb:hook {msg.get('hook')} reason={data.get('reason')}", flush=True)
            await ws.send(json.dumps({"type": "ack", "msgid": msg["msgid"], "data": [{"verb": "hangup"}]}))
        elif kind == "call:status":
            print(f"call:status {data.get('call_status')} call_id={data.get('call_id')}", flush=True)
        elif kind == "jambonz:error":
            print(f"engine error: {data.get('message')}", flush=True)


async def media_socket(ws):
    """The media socket: a JSON metadata frame, then binary L16 frames (or VAD events and clips)."""
    meta = json.loads(await ws.recv())
    call_id = "".join(c if c.isalnum() or c in "-_" else "_" for c in str(meta.get("callId", "call")))[:80]
    vad = bool((meta.get("capabilities") or {}).get("vad"))
    print(f"media open callId={meta.get('callId')} sampleRate={meta.get('sampleRate')} vad={vad}", flush=True)
    OUT.mkdir(exist_ok=True)
    rate = int(meta.get("sampleRate", RATE))
    continuous = None if vad else open_wav(OUT / f"{call_id}.wav", rate)
    n_frames, n_utt, frames_seconds = 0, 0, 0.0

    async def stop_later():
        await asyncio.sleep(MAX_SECONDS)
        await ws.close(1000, "max seconds")  # -> verb:hook on the app socket -> hangup

    timer = asyncio.create_task(stop_later()) if MAX_SECONDS > 0 else None
    try:
        async for m in ws:
            if isinstance(m, bytes):
                if continuous:
                    continuous.writeframes(m)  # 20 ms of audio per frame
                    n_frames += 1
                    frames_seconds += len(m) / 2 / rate
                else:  # VAD mode: the binary right after a speechEnd event is the whole utterance
                    n_utt += 1
                    with open_wav(OUT / f"{call_id}-{n_utt}.wav", rate) as w:
                        w.writeframes(m)
                    print(f"utterance {n_utt}: {len(m) / 2 / rate:.2f} s", flush=True)
            else:
                ev = json.loads(m)
                if ev.get("event") == "dtmf":
                    print(f"dtmf {ev.get('dtmf')}", flush=True)
                elif ev.get("event") == "vad":
                    print(f"vad {ev.get('type')} ms={ev.get('ms')}", flush=True)
    finally:
        if timer:
            timer.cancel()
        if continuous:
            continuous.close()
            print(f"recorded {frames_seconds:.2f} s ({n_frames} frames) to {OUT / (call_id + '.wav')}", flush=True)


def open_wav(path, rate):
    w = wave.open(str(path), "wb")
    w.setnchannels(1)
    w.setsampwidth(2)
    w.setframerate(rate)
    return w


async def router(ws):
    path = ws.request.path
    if path == "/app":
        await app_socket(ws)
    elif path.startswith("/media/"):
        await media_socket(ws)
    else:
        await ws.close(1008, "unknown path")


def accept_jambonz(connection, offered):
    return "ws.jambonz.org" if "ws.jambonz.org" in offered else None


async def main():
    # The engine offers the ws.jambonz.org subprotocol on the app socket (accept it, or it reconnects without);
    # the media socket offers none.
    async with serve(router, "0.0.0.0", PORT, max_size=2**20, select_subprotocol=accept_jambonz):
        print(f"python-listener on :{PORT} (engine reaches it at ws://{PUBLIC_HOST}:{PORT}/app)", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
