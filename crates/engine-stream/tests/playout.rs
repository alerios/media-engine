use engine_stream::playout::Playout;

#[test]
fn flush_clears_frames_and_partial_remainder() {
    let p = Playout::new(2000, 320);
    p.push(&[1i16; 100]);
    p.flush();
    p.push(&[2i16; 220]);
    // A surviving remainder of 100 would complete a frame here.
    assert_eq!(p.pop(), None);
    p.push(&[2i16; 100]);
    let f = p.pop().unwrap();
    assert!(f.iter().all(|&x| x == 2));
    p.push(&[3i16; 640]);
    p.flush();
    assert_eq!(p.pop(), None);
}

fn drain(p: &Playout) -> Vec<Vec<i16>> {
    std::iter::from_fn(|| p.pop()).collect()
}

#[test]
fn mark_after_partial_frame_pads_with_zeros() {
    let p = Playout::new(2000, 320);
    p.push(&[5i16; 100]);
    p.mark("m".into());
    let f = p.pop().unwrap();
    assert_eq!(f.len(), 320);
    assert!(f[..100].iter().all(|&x| x == 5));
    assert!(f[100..].iter().all(|&x| x == 0));
    assert!(
        p.take_played().is_empty(),
        "the mark follows the padded frame"
    );
    assert_eq!(p.pop(), None);
    assert_eq!(p.take_played(), vec!["m".to_string()]);
    // The remainder is empty again: the next push starts a clean frame.
    p.push(&[1i16; 320]);
    assert!(p.pop().unwrap().iter().all(|&x| x == 1));
}

#[test]
fn mark_played_when_reached() {
    let p = Playout::new(2000, 320);
    p.push(&[1i16; 640]);
    p.mark("a".into());
    p.push(&[2i16; 320]);
    p.mark("b".into());
    assert!(p.pop().is_some());
    assert!(p.pop().is_some());
    assert!(p.take_played().is_empty());
    // Popping the first frame after "a" plays "a".
    assert!(p.pop().unwrap().iter().all(|&x| x == 2));
    assert_eq!(p.take_played(), vec!["a".to_string()]);
    assert_eq!(p.pop(), None);
    assert_eq!(p.take_played(), vec!["b".to_string()]);
    assert!(p.take_played().is_empty());
}

#[test]
fn mark_with_no_audio_played_on_next_pop() {
    let p = Playout::new(2000, 320);
    p.mark("x".into());
    p.mark("y".into());
    assert!(p.take_played().is_empty());
    assert_eq!(p.pop(), None);
    assert_eq!(p.take_played(), vec!["x".to_string(), "y".to_string()]);
}

#[test]
fn drop_oldest_keeps_marks() {
    let p = Playout::new(100, 320); // 5 frames
    p.push(&[1i16; 320]);
    p.mark("early".into());
    for _ in 0..6 {
        p.push(&[2i16; 320]);
    }
    assert_eq!(p.dropped(), 2, "counts audio frames only");
    let frames = drain(&p);
    assert_eq!(frames.len(), 5);
    assert!(frames.iter().all(|f| f.iter().all(|&x| x == 2)));
    assert_eq!(p.take_played(), vec!["early".to_string()]);
}

#[test]
fn flush_returns_cleared_marks_in_order() {
    let p = Playout::new(2000, 320);
    p.push(&[1i16; 100]);
    p.mark("one".into());
    p.push(&[1i16; 320]);
    p.mark("two".into());
    assert_eq!(p.flush(), vec!["one".to_string(), "two".to_string()]);
    assert_eq!(p.pop(), None);
    assert!(p.take_played().is_empty());
    assert!(p.flush().is_empty());
}

#[test]
fn per_call_cap_60s_holds_3000_frames() {
    let p = Playout::new(60_000, 320);
    p.push(&vec![3i16; 320 * 3000]);
    assert_eq!(p.dropped(), 0);
    p.push(&[4i16; 320]);
    assert_eq!(p.dropped(), 1);
    assert_eq!(drain(&p).len(), 3000);
}
