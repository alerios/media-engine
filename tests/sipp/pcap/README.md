# SIPp media pcaps

Generated with `sox <clip.wav> -r 8000 -c 1 -t ul <tmp.ulaw>` and `python3 make_clip_pcap.py <tmp.ulaw> <out.pcap>`
(20 ms PCMU packets, 2 s of mu-law silence appended). Clips come from voice-jev `data/clips`.

- `tone_1khz_pcmu.pcap`: 1 kHz tone (`make_tone_pcap.py`).
- `dtmf_hash_2833.pcap`: RFC 2833 DTMF `#`.
- `yes-book-it_pcmu.pcap`, `angry-wants-human_pcmu.pcap`, `different-day_pcmu.pcap`: inbound confirm clips (`confirm/*.wav`).
- `amd_person_yes_pcmu.pcap`: outbound callee, a person: `amd/person.wav` + 6.0 s silence + `confirm/yes-book-it.wav`
  (the silence lets the opener and the confirm question play before the answer).
- `amd_voicemail_pcmu.pcap`: outbound callee, a voicemail greeting (`amd/voicemail.wav`).
- `amd_voicemail-after-ringtone_pcmu.pcap`: outbound callee, a greeting after a ringtone (`amd/voicemail-after-ringtone.wav`).
- `amd_screener_pcmu.pcap`: outbound callee, a call screener (`amd/screener.wav`).
