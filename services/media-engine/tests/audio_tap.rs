//! Measurement gate for rvoip's per-call audio tap. Run:
//! `SIPP=1 cargo test -p media-engine --test audio_tap -- --ignored --nocapture`
//! SIPp runs as the `media-engine-sipp:dev` container (host network, CAP_NET_RAW for pcap playback).

use media_engine::voip::{MediaEvent, Voip, VoipConfig};
use std::time::{Duration, Instant};

fn pct(sorted: &[f64], p: f64) -> f64 {
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore]
async fn audio_tap_echo_cadence() {
    if std::env::var("SIPP").is_err() {
        eprintln!("SIPP not set; skipping");
        return;
    }
    let sip_port: u16 = std::env::var("E2E_SIP_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(15060);
    let cfg = VoipConfig::local(
        format!("127.0.0.1:{sip_port}").parse().unwrap(),
        20000,
        20999,
    );
    let voip = Voip::start(cfg).await.expect("voip start");

    let sipp_dir = format!("{}/../../tests/sipp", env!("CARGO_MANIFEST_DIR"));
    let sipp = tokio::spawn(async move {
        tokio::process::Command::new("docker")
            .args([
                "run",
                "--rm",
                "--network",
                "host",
                "--cap-add",
                "NET_RAW",
                "-v",
            ])
            .arg(format!("{sipp_dir}:/work/tests/sipp:ro"))
            .args([
                "media-engine-sipp:dev",
                &format!("127.0.0.1:{sip_port}"),
                "-sf",
                "/work/tests/sipp/uac_dtmf.xml",
                "-i",
                "127.0.0.1",
                "-mi",
                "127.0.0.1",
                "-p",
                "15070",
                "-m",
                "1",
                "-timeout",
                "30s",
                "-nostdin",
            ])
            .status()
            .await
            .expect("run sipp")
    });

    let call = tokio::time::timeout(Duration::from_secs(20), voip.next_call())
        .await
        .expect("no INVITE within 20s")
        .expect("coordinator closed");
    eprintln!(
        "call_id={} from={} source={} headers={}",
        call.call_id,
        call.from,
        call.source,
        call.headers.len()
    );
    assert!(!call.call_id.is_empty());
    let mut m = call.accept().await.expect("accept");
    let t_accept = Instant::now();
    let mut ev = m.events();

    let mut sent_ok = 0usize;
    let mut quality = None;
    let mut arrivals: Vec<Instant> = Vec::new();
    let mut sizes = std::collections::BTreeMap::<usize, usize>::new();
    let mut rates = std::collections::BTreeSet::<u32>::new();
    let mut chans = std::collections::BTreeSet::<u8>::new();
    let deadline = tokio::time::sleep(Duration::from_secs(25));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            f = m.audio_rx.recv() => match f {
                Some(f) => {
                    arrivals.push(Instant::now());
                    *sizes.entry(f.samples.len()).or_default() += 1;
                    rates.insert(f.sample_rate);
                    chans.insert(f.channels);
                    if m.audio_tx.send(f).await.is_err() { break; }
                    sent_ok += 1;
                }
                None => break,
            },
            e = ev.recv() => match e {
                Some(MediaEvent::Dtmf('#')) => {
                    quality = m.handle.media_quality().await;
                    let _ = m.hangup().await;
                    break;
                }
                Some(MediaEvent::Ended { .. }) | None => break,
                _ => {}
            },
            _ = &mut deadline => break,
        }
    }

    let status = tokio::time::timeout(Duration::from_secs(40), sipp)
        .await
        .expect("sipp timeout")
        .expect("join");

    assert!(arrivals.len() >= 2, "no audio frames");
    let mut gaps: Vec<f64> = arrivals
        .windows(2)
        .map(|w| (w[1] - w[0]).as_secs_f64() * 1000.0)
        .collect();
    gaps.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let (p50, p99, max) = (pct(&gaps, 0.5), pct(&gaps, 0.99), *gaps.last().unwrap());
    let first = arrivals[0].duration_since(t_accept);
    eprintln!(
        "MEASURED frames={} sample_rates={rates:?} channels={chans:?} frame_sizes={sizes:?} \
         p50_ms={p50:.2} p99_ms={p99:.2} max_ms={max:.2} first_frame_after_accept_ms={:.1}",
        arrivals.len(),
        first.as_secs_f64() * 1000.0
    );

    // Reverse path: frames accepted by audio_tx, frames the media pump submitted to the RTP
    // transport, and rvoip's own RTP packets_sent counter (sampled at the DTMF '#').
    let submitted = m.audio_tx.metrics().submitted_frames;
    eprintln!("REVERSE sent_ok={sent_ok} submitted_frames={submitted} media_quality={quality:?}");
    assert!(sent_ok >= 200, "only {sent_ok} frames sent back");
    assert!(submitted >= 200, "only {submitted} frames submitted to RTP");
    let q = quality.expect("media_quality at '#'");
    assert!(q.packets_sent >= 200, "rtp packets_sent {}", q.packets_sent);
    assert_eq!(rates.iter().copied().collect::<Vec<_>>(), vec![8000]);
    assert_eq!(chans.iter().copied().collect::<Vec<_>>(), vec![1]);
    assert!(arrivals.len() >= 200, "only {} frames", arrivals.len());
    assert!((18.0..=22.0).contains(&p50), "p50 {p50}");
    assert!(p99 < 60.0, "p99 {p99}");
    assert!(status.success(), "sipp exit {status:?}");
}
