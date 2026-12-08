#!/usr/bin/env python3
"""Stdlib-only: append mu-law silence to an RTP pcap made by make_tone_pcap.py / make_clip_pcap.py.

usage: pad_pcap.py <in.pcap> <out.pcap> <seconds>
OUT = IN unchanged, then SECONDS * 50 packets of 160 bytes of 0xFF (PCMU silence), PT 0, same SSRC, continuing the last
packet's RTP sequence number and timestamp (+1 / +160) and its pcap timestamp (+20 ms), so the engine keeps seeing RTP
after the clip (its RTP timeout stays on) and the caller can stay up for the whole hold.
"""
import os, struct, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from make_tone_pcap import frame  # noqa: E402

RTP_OFF = 14 + 20 + 8   # ethernet + IPv4 (no options) + UDP, as written by make_tone_pcap.frame()
STEP_US = 20000


def read_pcap(data):
    """-> (global header bytes, [(sec, usec, frame bytes)]); little-endian microsecond pcap only (what we write)."""
    if len(data) < 24 or struct.unpack("<I", data[:4])[0] != 0xA1B2C3D4:
        raise ValueError("not a little-endian microsecond pcap")
    recs, off = [], 24
    while off < len(data):
        sec, usec, incl, _orig = struct.unpack("<IIII", data[off:off + 16])
        off += 16
        recs.append((sec, usec, data[off:off + incl]))
        off += incl
    return data[:24], recs


def pad(data, seconds):
    head, recs = read_pcap(data)
    if not recs:
        raise ValueError("pcap has no packets")
    sec, usec, last = recs[-1]
    v, pt, seq, ts, ssrc = struct.unpack("!BBHII", last[RTP_OFF:RTP_OFF + 12])
    out = bytearray(data)
    t_us = sec * 1000000 + usec
    for n in range(1, int(round(seconds * 50)) + 1):
        t_us += STEP_US
        rtp = struct.pack("!BBHII", 0x80, 0, (seq + n) & 0xFFFF, (ts + n * 160) & 0xFFFFFFFF, ssrc) + b"\xff" * 160
        fr = frame(rtp)
        out += struct.pack("<IIII", t_us // 1000000, t_us % 1000000, len(fr), len(fr)) + fr
    return bytes(out)


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    try:
        secs = float(sys.argv[3])
        if secs < 0:
            raise ValueError
        with open(sys.argv[1], "rb") as f:
            res = pad(f.read(), secs)
    except (ValueError, OSError) as e:
        sys.exit(f"pad_pcap: {e or 'SECONDS must be a number >= 0'}")
    with open(sys.argv[2], "wb") as f:
        f.write(res)
