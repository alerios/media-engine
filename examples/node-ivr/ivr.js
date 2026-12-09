// Minimal IVR for media-engine: plays a prompt, collects DTMF digits until '#', then plays one beep per digit and hangs up.
// Works for inbound calls (a caller dials the engine) and outbound calls (placed with POST /v1/calls).
//
//   npm install && node ivr.js            # listens on :8080; set APP_ROUTES='{"*":"ws://127.0.0.1:8080/app"}'
//
// Two WebSocket endpoints on one port:
//   /app            the call-app socket: session:new -> ack with a `listen` verb; verb:hook -> ack with `hangup`
//   /media/<sid>    the media socket the `listen` verb points at: L16 audio both ways, DTMF and marks as text
// The app makes its own audio (here: tones). media-engine has no play/say verb; you send L16 PCM.

const http = require("node:http");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const PUBLIC_HOST = process.env.PUBLIC_HOST || "127.0.0.1"; // the host the ENGINE uses to reach this app
const RATE = 8000; // L16 sample rate for both directions; must be a multiple of 50
const MAX_DIGITS = 8;

const server = http.createServer((req, res) => {
  res.writeHead(req.url === "/healthz" ? 200 : 404).end();
});
// The engine offers the "ws.jambonz.org" subprotocol on the app socket; ws accepts the first offered one.
const appWss = new WebSocketServer({ noServer: true });
const mediaWss = new WebSocketServer({ noServer: true });
server.on("upgrade", (req, sock, head) => {
  const wss = req.url === "/app" ? appWss : req.url.startsWith("/media/") ? mediaWss : null;
  if (!wss) return sock.destroy();
  wss.handleUpgrade(req, sock, head, (ws) => wss.emit("connection", ws, req));
});

// ---- the call-app socket ---------------------------------------------------------------------------------------
appWss.on("connection", (ws) => {
  ws.on("message", (raw) => {
    const msg = JSON.parse(raw.toString());
    const d = msg.data || {};
    switch (msg.type) {
      case "session:new":
        console.log(`session:new ${d.direction} call_id=${d.call_id} from=${d.from} to=${d.to}`);
        reply(ws, msg.msgid, [
          {
            verb: "listen",
            url: `ws://${PUBLIC_HOST}:${PORT}/media/${msg.call_sid}`,
            sampleRate: RATE,
            bidirectionalAudio: { enabled: true, streaming: true, sampleRate: RATE, maxBufferMs: 10000 },
            passDtmf: true, // DTMF arrives on the media socket as {"event":"dtmf","dtmf":"5",...}
            actionHook: "ivr-done", // fired as verb:hook when the media socket closes
            metadata: { app: "node-ivr" }, // echoed in the first media frame
          },
        ]);
        break;
      case "verb:hook": // our media socket closed: decide what happens next
        console.log(`verb:hook ${msg.hook} reason=${d.reason}`);
        reply(ws, msg.msgid, [{ verb: "hangup" }]);
        break;
      case "call:status":
        console.log(`call:status ${d.call_status} call_id=${d.call_id}`);
        break;
      case "jambonz:error":
        console.error(`engine error: ${d.message}`);
        break;
    }
  });
});

function reply(ws, msgid, verbs) {
  ws.send(JSON.stringify({ type: "ack", msgid, data: verbs }));
}

// ---- the media socket ------------------------------------------------------------------------------------------
mediaWss.on("connection", (ws) => {
  let digits = "";
  let done = false;
  ws.on("message", (raw, isBinary) => {
    if (isBinary) return; // caller audio, 20 ms L16 frames; an IVR can ignore it
    const m = JSON.parse(raw.toString());
    if (m.callSid) {
      // first frame: metadata
      console.log(`media open callId=${m.callId} sampleRate=${m.sampleRate}`);
      ws.send(chime()); // the "prompt": send the whole thing at once, the engine paces it at 20 ms
      ws.send(JSON.stringify({ type: "mark", name: "prompt" }));
    } else if (m.event === "dtmf" && !done) {
      console.log(`dtmf ${m.dtmf}`);
      ws.send(JSON.stringify({ type: "killAudio" })); // barge-in: stop the prompt on the first key
      if (m.dtmf !== "#") digits += m.dtmf;
      if (m.dtmf === "#" || digits.length >= MAX_DIGITS) {
        done = true;
        console.log(`collected digits "${digits}"`);
        ws.send(beeps(Math.max(1, digits.length)));
        ws.send(JSON.stringify({ type: "mark", name: "bye" }));
      }
    } else if (m.event === "mark") {
      console.log(`mark ${m.name} ${m.state}`);
      if (m.name === "bye" && m.state === "played") ws.close(1000, "done"); // -> verb:hook -> hangup
    }
  });
});

// ---- audio helpers: 16-bit little-endian PCM at RATE ------------------------------------------------------------
function tone(hz, ms, gain = 0.3) {
  const n = Math.round((RATE * ms) / 1000);
  const buf = Buffer.alloc(n * 2);
  for (let i = 0; i < n; i++) buf.writeInt16LE(Math.round(Math.sin((2 * Math.PI * hz * i) / RATE) * gain * 32767), i * 2);
  return buf;
}
const silence = (ms) => Buffer.alloc(Math.round((RATE * ms) / 1000) * 2);
const chime = () => Buffer.concat([tone(660, 200), tone(880, 200), tone(990, 300), silence(200)]);
const beeps = (n) => Buffer.concat(Array.from({ length: n }, () => Buffer.concat([tone(1000, 150), silence(150)])));

server.listen(PORT, () => console.log(`node-ivr on :${PORT} (engine reaches it at ws://${PUBLIC_HOST}:${PORT}/app)`));
