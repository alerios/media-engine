import os, struct, sys, tempfile, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pad_pcap  # noqa: E402
from pad_pcap import RTP_OFF  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))


def rtp_of(rec):
    fr = rec[2]
    return struct.unpack("!BBHII", fr[RTP_OFF:RTP_OFF + 12]), fr[RTP_OFF + 12:]


class PadPcap(unittest.TestCase):
    def setUp(self):
        self.src = open(os.path.join(HERE, "amd_screener_pcmu.pcap"), "rb").read()
        _, self.recs = pad_pcap.read_pcap(self.src)

    def test_packets_continue_the_clip(self):
        out = pad_pcap.pad(self.src, 3)
        head, recs = pad_pcap.read_pcap(out)
        self.assertEqual(out[:len(self.src)], self.src)             # the clip is untouched
        self.assertEqual(len(recs), len(self.recs) + 150)
        (_, _, seq0, ts0, ssrc0), _ = rtp_of(self.recs[-1])
        for n, rec in enumerate(recs[len(self.recs):], 1):
            (b0, pt, seq, ts, ssrc), pl = rtp_of(rec)
            self.assertEqual((b0, pt, ssrc), (0x80, 0, ssrc0))
            self.assertEqual((seq, ts), ((seq0 + n) & 0xFFFF, (ts0 + n * 160) & 0xFFFFFFFF))
            self.assertEqual(pl, b"\xff" * 160)
            self.assertEqual(rec[0] * 1000000 + rec[1], self.recs[-1][0] * 1000000 + self.recs[-1][1] + n * 20000)

    def test_zero_is_identity_and_bad_input_rejected(self):
        self.assertEqual(pad_pcap.pad(self.src, 0), self.src)
        with self.assertRaises(ValueError):
            pad_pcap.pad(b"junk" * 10, 1)

    def test_cli(self):
        import subprocess
        with tempfile.TemporaryDirectory() as t:
            o = os.path.join(t, "o.pcap")
            r = subprocess.run([sys.executable, "-I", os.path.join(HERE, "pad_pcap.py"),
                                os.path.join(HERE, "amd_screener_pcmu.pcap"), o, "1"])
            self.assertEqual(r.returncode, 0)
            self.assertEqual(len(pad_pcap.read_pcap(open(o, "rb").read())[1]), len(self.recs) + 50)
            self.assertNotEqual(subprocess.run([sys.executable, "-I", os.path.join(HERE, "pad_pcap.py"),
                                                os.path.join(HERE, "amd_screener_pcmu.pcap"), o, "x"],
                                               stderr=subprocess.DEVNULL).returncode, 0)


if __name__ == "__main__":
    unittest.main()
