#![cfg(feature = "lan")]
use std::time::Duration;
use tokio::{net::UdpSocket, sync::oneshot, time::timeout};
use un_link::*;
const WAIT: Duration = Duration::from_secs(5);
#[tokio::test]
async fn delayed_pose_cannot_resurrect_released_input() {
	let creds = lan::Credentials::new(&lan::Code::generate().unwrap()).unwrap();
	let feed = Feed::default();
	let mut table = Routes::default();
	table.expose("right-arm", &feed, None).unwrap();
	let (server, _guard) = creds.serve("127.0.0.1:0".parse().unwrap(), table).unwrap();
	let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
	let target = socket.local_addr().unwrap();
	let (arm, mut armed) = oneshot::channel();
	let (held, paused) = oneshot::channel();
	let (go, mut resume) = oneshot::channel();
	let relay = tokio::spawn(async move {
		let mut buf = vec![0u8; 65536];
		let mut client = None;
		let mut saved = None;
		let mut notify = Some(held);
		let mut holding = false;
		loop {
			tokio::select! {
				biased;
				Ok(())=&mut armed,if !holding=>{holding=true;},
				Ok(())=&mut resume,if saved.is_some()=>{
					let bytes:Vec<u8>=saved.take().unwrap();
					socket.send_to(&bytes,client.unwrap()).await.unwrap();
				}
				result=socket.recv_from(&mut buf)=>{
					let (n,from)=result.unwrap();
					let dest=if from==server{
						if holding && n>900 && n<1120 && let Some(tx)=notify.take(){
							saved=Some(buf[..n].to_vec());
							tx.send(()).unwrap();continue;
						}
						client.unwrap()
					}else{client=Some(from);server};
					socket.send_to(&buf[..n],dest).await.unwrap();
				}
			}
		}
	});
	let mut sub = creds.subscribe(target, "right-arm", WAIT).await.unwrap();
	arm.send(()).unwrap();
	feed.frame(vec![1; 960]).unwrap();
	timeout(WAIT, paused).await.unwrap().unwrap();
	feed.release("release").unwrap();
	let marker = timeout(WAIT, sub.recv()).await.unwrap().unwrap();
	assert_eq!(marker.kind, Kind::Release);
	go.send(()).unwrap();
	let late = timeout(Duration::from_millis(200), sub.recv()).await;
	assert!(late.is_err(), "pre-release pose resurrected");
	feed.frame("fresh").unwrap();
	assert_eq!(timeout(WAIT, sub.recv()).await.unwrap().unwrap().data, "fresh");
	relay.abort();
}
