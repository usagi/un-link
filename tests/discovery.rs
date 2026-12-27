#![cfg(feature = "discovery")]
use un_link::discovery::Discovery;
#[tokio::test]
#[ignore = "Run only inside an isolated network namespace with loopback up"]
async fn isolated() {
	let ip = "127.0.0.1".parse().unwrap();
	let mut a = Discovery::on(ip).unwrap();
	let mut b = Discovery::on(ip).unwrap();
	a.advertise("device-a", "同名", 47447).unwrap();
	b.advertise("device-b", "同名", 47448).unwrap();
	let list = Discovery::on(ip).unwrap().find(std::time::Duration::from_secs(4)).await.unwrap();
	assert_eq!(list.len(), 2, "{list:?}");
	assert_ne!(list[0].instance, list[1].instance);
	assert!(list.iter().all(|x| x.label == "同名"));
}
