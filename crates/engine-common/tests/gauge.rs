use engine_common::health::Metrics;

#[test]
fn gauges_set_inc_dec_and_render_as_gauge() {
    let m = Metrics::default();
    m.gauge_inc("active_legs");
    m.gauge_inc("active_legs");
    m.gauge_dec("active_legs");
    assert_eq!(m.gauge_get("active_legs"), 1);
    m.gauge_set("active_legs", 7);
    assert_eq!(m.gauge_get("active_legs"), 7);
    m.gauge_dec("other");
    assert_eq!(m.gauge_get("other"), -1);
    m.inc("c_total");
    let out = m.render();
    assert!(
        out.contains("# TYPE active_legs gauge\nactive_legs 7\n"),
        "{out}"
    );
    assert!(out.contains("# TYPE c_total counter\nc_total 1\n"), "{out}");
}

#[test]
fn help_text_is_rendered_before_type() {
    let m = Metrics::default();
    m.describe("x_total", "things");
    m.inc("x_total");
    assert!(
        m.render()
            .contains("# HELP x_total things\n# TYPE x_total counter\nx_total 1\n")
    );
}
