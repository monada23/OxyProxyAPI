use oxyproxy_api::{
    core::{CredentialSnapshot, SelectionRequest},
    scheduler::{Scheduler, SchedulerConfig, Strategy},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    hint::black_box,
    sync::{Arc, Barrier},
    time::{Duration, Instant},
};

struct CountingAllocator;
thread_local! {
    static ALLOCATION_COUNTS: Cell<(bool, u64, u64)> = const { Cell::new((false, 0, 0)) };
}

impl CountingAllocator {
    fn record(&self, size: usize) {
        let _ = ALLOCATION_COUNTS.try_with(|counts| {
            let (enabled, allocations, bytes) = counts.get();
            if enabled {
                counts.set((
                    true,
                    allocations.wrapping_add(1),
                    bytes.wrapping_add(size as u64),
                ));
            }
        });
    }
}
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        self.record(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        self.record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        self.record(size);
        unsafe { System.realloc(ptr, layout, size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}
#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn count_allocations<T>(operation: impl FnOnce() -> T) -> (T, (u64, u64)) {
    ALLOCATION_COUNTS.with(|counts| {
        counts.set((true, 0, 0));
        let result = operation();
        let (_, allocations, bytes) = counts.get();
        counts.set((false, allocations, bytes));
        (result, (allocations, bytes))
    })
}

fn main() {
    let layout = Layout::from_size_align(37, 8).unwrap();
    let allocate = || {
        let ptr = unsafe { std::alloc::alloc(black_box(layout)) };
        assert!(!ptr.is_null());
        unsafe { std::alloc::dealloc(black_box(ptr), layout) };
    };
    let ((), measured) = count_allocations(allocate);
    assert_eq!(measured, (1, layout.size() as u64));
    allocate();
    assert_eq!(
        ALLOCATION_COUNTS.with(Cell::get),
        (false, measured.0, measured.1),
        "allocation counting escaped the operation boundary"
    );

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
                            let mut allocations = 0u64;
                            let mut bytes = 0u64;
                            while begin.elapsed() < Duration::from_millis(100) {
                                let now = Instant::now();
                                let ((), counts) = count_allocations(|| {
                                    let lease =
                                        scheduler.acquire(black_box(&request), now).unwrap();
                                    black_box(&lease.credential.id);
                                    drop(lease);
                                });
                                allocations += counts.0;
                                bytes += counts.1;
                                if latencies.len() < latencies.capacity() {
                                    latencies.push(now.elapsed().as_nanos() as u64);
                                }
                                picks += 1;
                            }
                            let elapsed = begin.elapsed();
                            end.wait();
                            (picks, elapsed, latencies, allocations, bytes)
                        }));
                    }
                    ready.wait();
                    start.wait();
                    end.wait();
                    for handle in handles {
                        results.push(handle.join().unwrap());
                    }
                });
                let allocations: u64 = results.iter().map(|r| r.3).sum();
                let bytes: u64 = results.iter().map(|r| r.4).sum();
                let picks: u64 = results.iter().map(|r| r.0).sum();
                let elapsed = results.iter().map(|r| r.1).max().unwrap();
                let mut latencies: Vec<u64> = results.into_iter().flat_map(|r| r.2).collect();
                assert!(picks > 0);
                assert!(!latencies.is_empty());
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
    println!();
    println!(
        "cold_case,credentials,samples,allocs_per_first_pick,bytes_per_first_pick,p50_ns,p99_ns"
    );
    for (label, count, strategy, affinity) in [
        (
            "cold_weighted_first_pick",
            1,
            Strategy::WeightedRoundRobin,
            false,
        ),
        (
            "cold_weighted_first_pick",
            64,
            Strategy::WeightedRoundRobin,
            false,
        ),
        (
            "cold_weighted_first_pick",
            1024,
            Strategy::WeightedRoundRobin,
            false,
        ),
        ("cold_affinity_first_bind", 1, Strategy::RoundRobin, true),
    ] {
        let mut config = SchedulerConfig {
            strategy,
            ..Default::default()
        };
        config.affinity.enabled = affinity;
        let mut allocations = 0u64;
        let mut bytes = 0u64;
        let mut latencies = Vec::with_capacity(16);
        for trial in 0..16 {
            let scheduler = Scheduler::new(config.clone());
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
            let request = SelectionRequest {
                provider: Arc::from("p"),
                model: Arc::from("m"),
                session_id: affinity.then(|| Arc::from(format!("cold-session-{trial}"))),
                ..Default::default()
            };
            let begin = Instant::now();
            let (valid_lease, counts) = count_allocations(|| {
                let lease = scheduler.acquire(black_box(&request), begin).unwrap();
                let valid_lease =
                    lease.credential.provider.as_ref() == "p" && !lease.credential.id.is_empty();
                black_box(&lease.credential.id);
                drop(lease);
                valid_lease
            });
            let elapsed = begin.elapsed().as_nanos() as u64;
            allocations += counts.0;
            bytes += counts.1;
            assert!(valid_lease, "cold selection returned an invalid credential");
            latencies.push(elapsed);
        }
        assert_eq!(latencies.len(), 16);
        latencies.sort_unstable();
        println!(
            "{label},{count},{},{:.6},{:.3},{},{}",
            latencies.len(),
            allocations as f64 / latencies.len() as f64,
            bytes as f64 / latencies.len() as f64,
            latencies[latencies.len() / 2],
            latencies[latencies.len() - 1]
        );
    }
}
