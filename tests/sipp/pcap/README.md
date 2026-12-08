# SIPp media pcaps

Generated with `sox <clip.wav> -r 8000 -c 1 -t ul <tmp.ulaw>` and `python3 make_clip_pcap.py <tmp.ulaw> <out.pcap>`
(20 ms PCMU packets, 2 s of mu-law silence appended). Clips come from voice-jev `data/clips`.

- `tone_1khz_pcmu.pcap`: 1 kHz tone (`make_tone_pcap.py`).
- `dtmf_hash_2833.pcap`: RFC 2833 DTMF `#`.
- `yes-book-it_pcmu.pcap`, `angry-wants-human_pcmu.pcap`, `different-day_pcmu.pcap`: inbound confirm clips (`confirm/*.wav`).
- `amd_person_yes_pcmu.pcap`: outbound callee, a person: `amd/person.wav` + 10.0 s silence + `confirm/yes-book-it.wav`
  (the silence lets the opener play to the end before the answer). Built with
  `sox person.wav -r 8000 -c 1 p.wav; sox yes-book-it.wav -r 8000 -c 1 y.wav; sox -n -r 8000 -c 1 s.wav trim 0 10.0;
  sox p.wav s.wav y.wav -t ul py.ulaw` then `make_clip_pcap.py py.ulaw <out.pcap>`.
- `amd_voicemail_pcmu.pcap`: outbound callee, a voicemail greeting (`amd/voicemail.wav`).
- `amd_voicemail-after-ringtone_pcmu.pcap`: outbound callee, a greeting after a ringtone (`amd/voicemail-after-ringtone.wav`).
- `amd_screener_pcmu.pcap`: outbound callee, a call screener (`amd/screener.wav`).

The outbound load tests play these four pcaps from `tests/sipp/uas_callee.xml` (one SIPp UAS process per clip,
`tests/load/outbound_uas.sh`); `amd_screener` and the others end in 2 s of silence packets, after which the UAS sends
nothing until the engine hangs up.
