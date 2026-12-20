//! Packet-path / policy microbench (no criterion dep).
//! cargo run --release --example bench -p sfu-core
use sfu_core::*;
use std::hint::black_box;
use std::time::{Duration, Instant};

fn parts(n: u64) -> Vec<Participant> {
    (0..n).map(|i| Participant {
        id: i, name: format!("p{i}"),
        audio_level: -((i % 60) as i32), last_spoke_ms: 1_000_000 - i,
        has_audio: true, has_video: true, has_screen: i == 1,
        muted: i % 3 == 0, camera_off: false,
    }).collect()
}
fn bench(name: &str, iters: u64, mut f: impl FnMut(u64)) {
    f(0); // warm
    let t = Instant::now();
    for i in 0..iters { f(i); }
    let e = t.elapsed();
    println!("{name:<46} {:>10.0} ops/s  ({:.2} us/op, {} iters)",
        iters as f64 / e.as_secs_f64(), e.as_micros() as f64 / iters as f64, iters);
}
fn main() {
    for n in [10u64, 100, 500, 1024] {
        let p = parts(n);
        let sub = Subscriber { id: 0, budget_kbps: 6000, spotlight: None, audio_only: false };
        bench(&format!("allocate 1 plan, {n} publishers"), 2000,
            |_| { black_box(allocate(black_box(&p), black_box(&sub)).decisions.len()); });
        // full room policy tick: one plan per subscriber (250ms tick budget)
        let iters = if n > 100 { 20 } else { 200 };
        bench(&format!("allocate ALL {n} subscriber plans (1 tick)"), iters, |_| {
            let mut tot = 0usize;
            for id in 0..n {
                let s = Subscriber { id, budget_kbps: 6000, spotlight: None, audio_only: false };
                tot += allocate(&p, &s).decisions.len();
            }
            black_box(tot);
        });
    }
    let mut d = Dedup::new();
    bench("dedup check (in-order seq)", 5_000_000, |i| { black_box(d.check(i)); });
    let mut d2 = Dedup::new();
    bench("dedup check (dup/reorder mix)", 5_000_000,
        |i| { black_box(d2.check(i / 2 + (i % 7))); });
    let mut pacer: Pacer<u64> = Pacer::new(50_000);
    bench("pacer push+pop (audio/video mix)", 2_000_000, |i| {
        pacer.push(if i % 10 == 0 { Channel::Audio } else { Channel::Video }, i);
        black_box(pacer.pop_ready(1200));
    });
    let mut pli = PliCoalescer::new(Duration::from_millis(500));
    let now = Instant::now();
    bench("pli coalescer allow", 5_000_000,
        |i| { black_box(pli.allow(i % 1024, Layer::High, now)); });
    let mut pool = BufferPool::new(1024);
    bench("buffer pool get+put 1200B", 5_000_000, |_| {
        let b = pool.get(1200); black_box(b.len()); pool.put(b);
    });
    let mut rw = SeqRewriter::default();
    bench("seq rewrite map", 5_000_000, |i| { black_box(rw.map(i, i % 100_000 == 0)); });
    // forwarding-decision throughput proxy: decisions/sec at 1024 room
    let p = parts(1024);
    let sub = Subscriber { id: 0, budget_kbps: 6000, spotlight: None, audio_only: false };
    let plan = allocate(&p, &sub);
    println!("1024-room plan decisions/viewer: {} (audio {} video {} screen {})",
        plan.decisions.len(),
        plan.decisions.iter().filter(|d| d.channel == Channel::Audio).count(),
        plan.decisions.iter().filter(|d| d.channel == Channel::Video).count(),
        plan.decisions.iter().filter(|d| d.channel == Channel::Screen).count());
}
