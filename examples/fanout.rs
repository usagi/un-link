//! Local benchmark. Uses loopback only. No discovery or shared app endpoints.
use std::time::{Duration, Instant};
use tokio::time::{sleep_until, timeout};
use un_link::*;
async fn run(feed: &Feed, peers: &mut [Subscription], kind: &str, size: usize) {
	let packet = Bytes::from(vec![0x55; size]);
	let mut times = Vec::new();
	let mut misses = 0;
	let period = Duration::from_secs_f64(1. / 60.);
	let mut next = tokio::time::Instant::now();
	for i in 0..320 {
		sleep_until(next).await;
		next += period;
		let begin = Instant::now();
		let seq = feed.frame(packet.clone()).unwrap();
		let delivery = async {
			for peer in &mut *peers {
				loop {
					let m = peer.recv().await.unwrap();
					if m.sequence < seq {
						continue;
					}
					assert_eq!((m.sequence, m.kind, m.data.len()), (seq, Kind::Frame, size));
					break;
				}
			}
		};
		if timeout(Duration::from_millis(100), delivery).await.is_err() {
			misses += 1;
			next = tokio::time::Instant::now();
		} else if i >= 20 {
			times.push(begin.elapsed().as_micros());
		}
	}
	times.sort_unstable();
	assert!(!times.is_empty());
	let p = |n| times[(times.len() - 1) * n / 100];
	println!(
		"{kind},{} peers,{size} bytes,{} complete after warmup,{misses} timeouts incl warmup,us p50={} p95={} p99={}",
		peers.len(),
		times.len(),
		p(50usize),
		p(95),
		p(99)
	);
}
#[tokio::main(flavor = "current_thread")]
async fn main() {
	let feed = Feed::default();
	let mut routes = Routes::default();
	routes.expose("motion", &feed, None).unwrap();
	let name = format!("bench-{}", std::process::id());
	let _local = local::serve(&name, routes.clone()).unwrap();
	let c = lan::Credentials::new(&lan::Code::generate().unwrap()).unwrap();
	let (addr, _lan) = c.serve("127.0.0.1:0".parse().unwrap(), routes).unwrap();
	let wait = Duration::from_secs(3);
	let mut ipc = Vec::new();
	let mut quic = Vec::new();
	for _ in 0..4 {
		ipc.push(local::subscribe(&name, "motion", wait).await.unwrap());
		if ipc.len() == 1 {
			run(&feed, &mut ipc, "local", 2800).await;
		}
	}
	run(&feed, &mut ipc, "local", 2800).await;
	drop(ipc);
	for _ in 0..4 {
		quic.push(c.subscribe(addr, "motion", wait).await.unwrap());
		if quic.len() == 1 {
			run(&feed, &mut quic, "quic", 2800).await;
		}
	}
	run(&feed, &mut quic, "quic", 2800).await;
	run(&feed, &mut quic, "quic", 30000).await;
}
