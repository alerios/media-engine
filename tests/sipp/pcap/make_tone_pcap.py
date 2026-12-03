#!/usr/bin/env python3
"""Deterministic stdlib-only generator for the SIPp RTP media files.

tone_1khz_pcmu.pcap : 5 s of a 1 kHz tone, PCMU (PT 0), 20 ms packets.
handover_target_tone_pcmu.pcap : 40 s of a 1 kHz tone, PCMU, own SSRC, for the handover target scenario;
                      written to tests/sipp/.gen (gitignored).
dtmf_hash_2833.pcap : RFC 4733 event 11 ('#'), PT 101: start, continuations, 3 end retransmits.
"""
import math, os, struct

HERE = os.path.dirname(os.path.abspath(__file__))


def linear_to_ulaw(s):
    BIAS, CLIP = 0x84, 32635
    sign = 0x80 if s < 0 else 0
    s = min(abs(s), CLIP) + BIAS
    exp = 7
    mask = 0x4000
    while exp > 0 and not (s & mask):
        exp -= 1
        mask >>= 1
    return ~(sign | (exp << 4) | ((s >> (exp + 3)) & 0x0F)) & 0xFF


def cksum(b):
    if len(b) % 2:
        b += b"\0"
    t = sum(struct.unpack("!%dH" % (len(b) // 2), b))
    while t >> 16:
        t = (t & 0xFFFF) + (t >> 16)
    return ~t & 0xFFFF


def frame(rtp):
    udp_len = 8 + len(rtp)
    udp = struct.pack("!HHHH", 6000, 6000, udp_len, 0) + rtp
    ip = struct.pack("!BBHHHBBH4s4s", 0x45, 0, 20 + udp_len, 0, 0, 64, 17, 0,
                     bytes([127, 0, 0, 1]), bytes([127, 0, 0, 1]))
    ip = ip[:10] + struct.pack("!H", cksum(ip)) + ip[12:]
    return b"\x00" * 5 + b"\x01" + b"\x00" * 5 + b"\x02" + b"\x08\x00" + ip + udp


def write_pcap(name, packets):
    with open(os.path.join(HERE, name), "wb") as f:
        f.write(struct.pack("<IHHiIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 1))
        for i, rtp in enumerate(packets):
            data = frame(rtp)
            us = i * 20000
            f.write(struct.pack("<IIII", us // 1000000, us % 1000000, len(data), len(data)))
            f.write(data)


def tone():
    pkts = []
    for n in range(250):
        pl = bytes(linear_to_ulaw(int(8000 * math.sin(2 * math.pi * 1000 * (n * 160 + i) / 8000)))
                   for i in range(160))
        pkts.append(struct.pack("!BBHII", 0x80, 0, n, n * 160, 0x11223344) + pl)
    write_pcap("tone_1khz_pcmu.pcap", pkts)


def handover_tone(secs=40):
    pkts = []
    for n in range(int(secs * 50)):
        pl = bytes(linear_to_ulaw(int(8000 * math.sin(2 * math.pi * 1000 * (n * 160 + i) / 8000)))
                   for i in range(160))
        pkts.append(struct.pack("!BBHII", 0x80, 0, n & 0xFFFF, (n * 160) & 0xFFFFFFFF, 0x55667788) + pl)
    gen = os.path.join(HERE, "..", ".gen")
    os.makedirs(gen, exist_ok=True)
    write_pcap(os.path.join("..", ".gen", "handover_target_tone_pcmu.pcap"), pkts)


def dtmf():
    pkts = []
    ts = 0
    seq = 0
    # start + 9 continuations (duration grows 160 per packet), then 3 end-bit retransmits
    for k in range(10):
        marker = 0x80 if k == 0 else 0
        pay = struct.pack("!BBH", 11, 10, 160 * (k + 1))
        pkts.append(struct.pack("!BBHII", 0x80, marker | 101, seq, ts, 0x11223344) + pay)
        seq += 1
    for _ in range(3):
        pay = struct.pack("!BBH", 11, 0x80 | 10, 160 * 10)
        pkts.append(struct.pack("!BBHII", 0x80, 101, seq, ts, 0x11223344) + pay)
        seq += 1
    write_pcap("dtmf_hash_2833.pcap", pkts)


if __name__ == "__main__":
    tone()
    dtmf()
    handover_tone()
