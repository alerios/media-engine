# Runbooks

* [first-real-call.md](first-real-call.md): a first call from a softphone or a PSTN trunk into voice-jev through the
  engine, with the network settings and checks for each hop (prepared and checked against the code; the softphone and
  PSTN steps have not been run yet).
* Running an app locally, inbound and outbound: [../quickstart.md](../quickstart.md).
* Every setting: [../configuration.md](../configuration.md).
* End-to-end scripts (`tests/e2e/`): `echo_call.sh`, `outbound_call.sh`, `anchor_fork_e2e.sh`, `examples_call.sh`
  and, with a voice-jev checkout, `run_voicejev_local.sh`. Each prints PASS or the failing step.
