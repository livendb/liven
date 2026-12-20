#[cfg(feature = "server")]
mod common;

#[cfg(feature = "server")]
#[tokio::test]
async fn network_client_memory_round_trip() {
    use liven::client::LivenClient;
    use liven::executor::datavalue_to_json;
    use liven::memory::NewMemory;
    use liven::query::Pipeline;
    use liven::types::DataValue;
    use serde_json::json;

    let (addr, _dir, _engine) = common::start_test_server().await;
    let mut client = LivenClient::connect_with_auth_mode(&addr, "test", "none")
        .await
        .expect("connect");
    let embedding = vec![0.12_f32, -0.4, 0.33, 1e-7];

    let remembered = client
        .remember(
            "memories",
            NewMemory::new("prefers email", embedding.clone())
                .id("m1")
                .metadata(json!({"user": "u_123"}))
                .ttl_ms(60_000),
        )
        .await
        .unwrap();
    let DataValue::Object(obj) = &remembered[0].value else {
        panic!("remember must return an object: {:?}", remembered[0].value);
    };
    assert_eq!(obj.get("id"), Some(&DataValue::String("m1".into())));

    let hits = client.recall("memories", &embedding, 5).await.unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key.as_str(), "m1");
    let json = datavalue_to_json(&hits[0].value);
    assert_eq!(json["text"], "prefers email");
    assert_eq!(json["metadata"]["user"], "u_123");
    assert!(json["_score"].as_f64().unwrap() > 0.99);

    let forgotten = client.forget("memories", "m1").await.unwrap();
    let DataValue::Object(obj) = &forgotten[0].value else {
        panic!("forget must return an object: {:?}", forgotten[0].value);
    };
    assert_eq!(obj.get("id"), Some(&DataValue::String("m1".into())));
    assert_eq!(obj.get("forgotten"), Some(&DataValue::Bool(true)));
    assert!(
        client
            .recall("memories", &embedding, 5)
            .await
            .unwrap()
            .is_empty()
    );

    let history = client.history("memories").await.unwrap();
    assert_eq!(history.len(), 2, "remember + forget tombstone");

    client
        .remember(
            "memories",
            NewMemory::new("prefers sms", embedding.clone()).id("m2"),
        )
        .await
        .unwrap();
    let recalled = client
        .run(&Pipeline::from("memories").recall(embedding, 5).build())
        .await
        .unwrap();
    assert_eq!(recalled.len(), 1);
    assert_eq!(recalled[0].key.as_str(), "m2");
}
