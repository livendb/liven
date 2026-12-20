#[cfg(feature = "server")]
mod common;

#[cfg(feature = "server")]
#[tokio::test]
async fn cursor_paging_through_network_client() {
    use liven::client::LivenClient;
    use serde_json::json;

    let (addr, _dir, _engine) = common::start_test_server().await;
    let mut client = LivenClient::connect_with_auth_mode(&addr, "test", "none")
        .await
        .expect("connect");
    for (key, x) in [("k3", 3), ("k1", 1), ("k4", 4), ("k2", 2)] {
        client.insert("s", key, json!({"x": x})).await.unwrap();
    }

    let keys = |records: Vec<liven::types::Record>| -> Vec<String> {
        records.into_iter().map(|r| r.key.to_string()).collect()
    };

    assert_eq!(
        keys(client.page_cursor("s", "", 2).await.unwrap()),
        vec!["k1", "k2"]
    );
    assert_eq!(
        keys(client.page_cursor("s", "k2", 2).await.unwrap()),
        vec!["k3", "k4"]
    );
    assert_eq!(
        keys(client.page_cursor("s", "k4", 2).await.unwrap()),
        Vec::<String>::new()
    );
    assert_eq!(
        keys(client.page_cursor("s", "k1a", 2).await.unwrap()),
        vec!["k2", "k3"]
    );
    assert_eq!(
        keys(client.page_cursor("s", "z", 2).await.unwrap()),
        Vec::<String>::new()
    );

    client
        .insert("empty", "only", json!({"x": 1}))
        .await
        .unwrap();
    client.delete("empty", "only").await.unwrap();
    assert!(keys(client.page_cursor("empty", "", 2).await.unwrap()).is_empty());
}
