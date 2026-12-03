use oxyproxy_api::{
    core::{CredentialSnapshot, SelectionRequest},
    scheduler::{Scheduler, SchedulerConfig, Strategy},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

struct CountingAllocator;
static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        }
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
            BYTES.fetch_add(size as u64, Ordering::Relaxed);
        }
        unsafe { System.realloc(ptr, layout, size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn main() {
    println!(
        "strategy,credentials,workers,picks,allocs_per_pick,bytes_per_pick,picks_per_second,p50_ns,p99_ns"
    );
    for strategy in [Strategy::RoundRobin, Strategy::WeightedRoundRobin] {
        for count in [1, 64, 1024] {
            for workers in [1, 8] {
                let scheduler = Scheduler::new(SchedulerConfig {
                    strategy,
                    ..Default::default()
                });
                scheduler
                    .replace(
                        (0..count)
                            .map(|i| {
                                Arc::new(CredentialSnapshot {
                                    id: Arc::from(format!("c{i:04}")),
                                    provider: Arc::from("p"),
                                    models: Arc::from([Arc::from("m")]),
                                    weight: (i % 5 + 1) as u32,
                                    ..Default::default()
                                })
                            })
                            .collect(),
                    )
                    .unwrap();
                let ready = Barrier::new(workers + 1);
                let start = Barrier::new(workers + 1);
                let end = Barrier::new(workers + 1);
                let mut results = Vec::with_capacity(workers);
                std::thread::scope(|scope| {
                    let mut handles = Vec::with_capacity(workers);
                    for _ in 0..workers {
                        let scheduler = &scheduler;
                        let ready = &ready;
                        let start = &start;
                        let end = &end;
                        handles.push(scope.spawn(move || {
                            let request = SelectionRequest {
                                provider: Arc::from("p"),
                                model: Arc::from("m"),
                                ..Default::default()
                            };
                            for _ in 0..count * 2 {
                                drop(scheduler.acquire(&request, Instant::now()).unwrap());
                            }
                            let mut latencies = Vec::with_capacity(4096);
                            ready.wait();
                            start.wait();
                            let begin = Instant::now();
                            let mut picks = 0u64;
                            while begin.elapsed() < Duration::from_millis(100) {
                                let now = Instant::now();
                                let lease = scheduler.acquire(black_box(&request), now).unwrap();
                                black_box(&lease.credential.id);
                                drop(lease);
                                if latencies.len() < latencies.capacity() {
                                    latencies.push(now.elapsed().as_nanos() as u64);
                                }
                                picks += 1;
                            }
                            let elapsed = begin.elapsed();
                            end.wait();
                            (picks, elapsed, latencies)
                        }));
                    }
                    ready.wait();
                    ALLOCATIONS.store(0, Ordering::Relaxed);
                    BYTES.store(0, Ordering::Relaxed);
                    COUNTING.store(true, Ordering::Release);
                    start.wait();
                    end.wait();
                    COUNTING.store(false, Ordering::Release);
                    for handle in handles {
                        results.push(handle.join().unwrap());
                    }
                });
                let allocations = ALLOCATIONS.load(Ordering::Relaxed);
                let bytes = BYTES.load(Ordering::Relaxed);
                let picks: u64 = results.iter().map(|r| r.0).sum();
                let elapsed = results.iter().map(|r| r.1).max().unwrap();
                let mut latencies: Vec<u64> = results.into_iter().flat_map(|r| r.2).collect();
                latencies.sort_unstable();
                println!(
                    "{strategy:?},{count},{workers},{picks},{:.6},{:.3},{:.0},{},{}",
                    allocations as f64 / picks as f64,
                    bytes as f64 / picks as f64,
                    picks as f64 / elapsed.as_secs_f64(),
                    latencies[latencies.len() / 2],
                    latencies[(latencies.len() - 1) * 99 / 100]
                );
            }
        }
    }
}
