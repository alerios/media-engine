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
