use mqtt_blood_facade::{BridgeClient, bridge_options};
use std::thread;
use std::time::{Duration, Instant};

#[test]
fn idle_worker_admission_is_process_bounded_and_releases_after_drop() {
    let mut clients = Vec::new();
    for i in 0..16 {
        clients.push(BridgeClient::new(bridge_options(format!("worker-{i}"), false)).unwrap());
    }
    assert!(BridgeClient::new(bridge_options("overflow".into(), false)).is_err());
    drop(clients);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Ok(client) = BridgeClient::new(bridge_options("recovered".into(), false)) {
            drop(client);
            break;
        }
        assert!(Instant::now() < deadline, "workers failed to terminate");
        thread::sleep(Duration::from_millis(1));
    }
}
