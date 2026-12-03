#!/usr/bin/env python3
"""Deterministic stdlib-only RTP/UDP pcap writer for a raw 8 kHz mono mu-law file.

usage: make_clip_pcap.py <in.ulaw> <out.pcap>
Make the input with: sox clip.wav -r 8000 -c 1 -t ul clip.ulaw
20 ms packets of 160 bytes, PT 0, seq/ts increments, same 5-tuple as make_tone_pcap.py.
The last packet is padded with mu-law silence (0xFF), then TAIL_MS of silence packets follow: a real
caller keeps sending RTP after speaking, and voice-app needs that silence to detect the end of the utterance.
"""
import os, struct, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from make_tone_pcap import write_pcap  # noqa: E402


TAIL_MS = 2000


def clip_packets(ulaw):
    ulaw = ulaw + b"\xff" * (TAIL_MS // 20 * 160)
    pkts = []
    for n, off in enumerate(range(0, len(ulaw), 160)):
        pl = ulaw[off:off + 160].ljust(160, b"\xff")
        pkts.append(struct.pack("!BBHII", 0x80, 0, n, n * 160, 0x11223344) + pl)
    return pkts


if __name__ == "__main__":
    src, dst = sys.argv[1], sys.argv[2]
    with open(src, "rb") as f:
        pk = clip_packets(f.read())
    write_pcap(os.path.abspath(dst), pk)
