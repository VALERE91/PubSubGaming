//! A tiny scenario against an in-process broker: every path carries traffic.

use std::time::Duration;

use pubsub_loadgen::{Scenario, run};
use pubsub_server::{Config, Server};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_scenario_moves_data_on_every_path() {
    let mut config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        server_tokens: vec!["secret".into()],
        metrics_interval_secs: 0,
        ..Config::default()
    };
    config.tls.dev = true;
    config.relevancy.tick_hz = 50;
    let server = Server::bind(config).unwrap();
    let (addr, cert) = (server.local_addr().unwrap(), server.certificate().clone());
    tokio::spawn(async move { server.run().await });

    let report = run(Scenario {
        server: addr,
        transport: pubsub_client::Transport::Quic,
        cert: Some(cert),
        token: "secret".into(),
        players: 20,
        topics: 20,
        world_size: 100.0,
        radius: 40.0,
        speed: 20.0,
        world_hz: 20,
        position_hz: 10,
        input_hz: 20,
        payload: 32,
        duration: Duration::from_secs(2),
        warmup: Duration::from_millis(500),
        endpoints: 2,
        connect_concurrency: 10,
    })
    .await
    .unwrap();

    assert!(!report.world_latency.is_empty(), "{}", report.summary());
    assert!(!report.input_latency.is_empty(), "{}", report.summary());
    assert_eq!(report.disconnects, 0);
    assert_eq!(report.publish_errors, 0);
}
