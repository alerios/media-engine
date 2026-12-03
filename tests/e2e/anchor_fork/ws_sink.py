#!/usr/bin/env python3
"""Minimal WebSocket sink for the anchor/fork e2e (stdlib only).

Accepts connections from the engine's WebSocket fork, records what arrives and writes it as JSON
to the state file after every event:
  {"path": "/x?token=t", "text": [<text frames>], "first": "text"|"binary" (kind of the first message), "binary": <count>, "close_code": <int|null>}
usage: ws_sink.py <port> <state-file>
"""
import asyncio
import base64
import hashlib
import json
import struct
import sys

GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
state = {"first": None, "path": None, "text": [], "binary": 0, "close_code": None}


def save(path):
    with open(path, "w") as f:
        json.dump(state, f)


async def read_frame(reader):
    h = await reader.readexactly(2)
    fin, opcode = h[0] >> 7, h[0] & 0x0F
    masked, n = h[1] >> 7, h[1] & 0x7F
    if n == 126:
        n = struct.unpack(">H", await reader.readexactly(2))[0]
    elif n == 127:
        n = struct.unpack(">Q", await reader.readexactly(8))[0]
    mask = await reader.readexactly(4) if masked else b""
    data = await reader.readexactly(n)
    if masked:
        data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
    return fin, opcode, data


async def handle(reader, writer, out):
    try:
        head = await reader.readuntil(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        state["path"] = lines[0].split(" ")[1]
        hdrs = {k.strip().lower(): v.strip() for k, v in (l.split(":", 1) for l in lines[1:] if ":" in l)}
        accept = base64.b64encode(hashlib.sha1(hdrs["sec-websocket-key"].encode() + GUID).digest()).decode()
        writer.write(
            ("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
             f"Sec-WebSocket-Accept: {accept}\r\n\r\n").encode())
        await writer.drain()
        save(out)
        kind, buf = None, b""
        while True:
            fin, op, data = await read_frame(reader)
            if op == 8:
                state["close_code"] = struct.unpack(">H", data[:2])[0] if len(data) >= 2 else 1005
                save(out)
                writer.write(b"\x88\x02" + struct.pack(">H", state["close_code"]))
                await writer.drain()
                break
            if op == 9:
                writer.write(b"\x8a" + bytes([len(data)]) + data[:125])
                continue
            if op in (1, 2):
                kind, buf = op, data
            elif op == 0:
                buf += data
            if op in (0, 1, 2) and fin:
                if state["first"] is None:
                    state["first"] = "text" if kind == 1 else "binary"
                if kind == 1:
                    state["text"].append(buf.decode("utf-8", "replace"))
                else:
                    state["binary"] += 1
                    if state["binary"] % 10 and state["binary"] > 1:
                        continue  # save every 10th binary frame: the file stays cheap
                save(out)
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        save(out)
        writer.close()


async def main():
    port, out = int(sys.argv[1]), sys.argv[2]
    save(out)
    server = await asyncio.start_server(lambda r, w: handle(r, w, out), "127.0.0.1", port)
    async with server:
        await server.serve_forever()


asyncio.run(main())
