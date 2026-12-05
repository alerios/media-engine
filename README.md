# media-engine

A Linux media engine written in Rust: it answers SIP calls and streams their audio to a call
app over WebSockets (the call-app protocol, see the compatibility note in [docs/api](docs/api/call-app-protocol.asyncapi.yaml)), and can anchor calls so media
forks (recorders, analytics) receive a read-only copy of the audio.

## Demo

[Three recorded AI phone calls](https://alerios.github.io/media-engine/demo/) through media-engine and
[voice-jev](https://github.com/alerios/voice-jev), with a real Gemini decision and Cloudflare TTS: videos, audio, SIP
ladders and timings. The page source is in [docs/demo](docs/demo/index.html).

## API

* Calls REST API: Swagger UI at `http://<host>:9001/docs` once the engine runs.
* Call-app protocol, media stream and SIP headers: see [docs/api/README.md](docs/api/README.md).

See [AGENTS.md](AGENTS.md) for setup, commands and constraints.

## License

Apache License 2.0. See [LICENSE](LICENSE).
