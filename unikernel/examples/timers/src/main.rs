//! tokio timers with no I/O: do sleeps end on time (hermit-os/kernel#2639)?
#[cfg(target_os = "hermit")]
use hermit as _;
use std::time::{Duration, Instant};

async fn check(name: &str) {
	for ms in [1u64, 10, 200, 1000] {
		let t = Instant::now();
		tokio::time::sleep(Duration::from_millis(ms)).await;
		println!("{name}: sleep {ms} ms took {:.1} ms", t.elapsed().as_secs_f64() * 1e3);
	}
	// A short timer while a long one is armed, from another task and another thread.
	let long = tokio::spawn(tokio::time::sleep(Duration::from_secs(3)));
	let thread = std::thread::spawn(|| std::thread::sleep(Duration::from_secs(2)));
	let t = Instant::now();
	for _ in 0..30 {
		tokio::time::sleep(Duration::from_millis(33)).await;
	}
	println!("{name}: 30 x 33 ms took {:.1} ms", t.elapsed().as_secs_f64() * 1e3);
	long.await.unwrap();
	println!("{name}: 3 s task ended at {:.1} ms", t.elapsed().as_secs_f64() * 1e3);
	thread.join().unwrap();
}

fn main() {
	tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(check("current_thread"));
	tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_time().build().unwrap().block_on(check("multi_thread"));
	println!("timers done");
}
