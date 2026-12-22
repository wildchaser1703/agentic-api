//! History must survive both a new model round and a new gateway process.
use super::*;

const STORES: &str = "/v1/agents/history_stores";

#[tokio::test]
async fn history_store_http_contract() {
    let (model, upstream) = common::spawn_mock_llm().await;
    let (state, _directory) = stored_state(&model).await;
    let (url, server) = spawn_gateway(state).await;
    let client = client();
    let stores = format!("{url}{STORES}");
    let store = read_json(
        client
            .post(&stores)
            .json(&json!({"name":"Trips","metadata":{"old":"value"}})),
    )
    .await;
    let id = store["id"].as_str().unwrap();
    assert!(id.starts_with("histstore_"));
    let path = format!("{stores}/{id}");
    let updated = read_json(client.post(&path).json(&json!({"metadata":{"region":"EU"}}))).await;
    assert_eq!(updated["name"], "Trips");
    assert_eq!(updated["metadata"], json!({"region":"EU"}));
    let renamed = read_json(client.post(&path).json(&json!({"name":"Flights"}))).await;
    assert_eq!(renamed["metadata"], updated["metadata"]);
    assert_eq!(renamed["name"], "Flights");
    assert_eq!(read_json(client.get(&path)).await, renamed);
    let empty = read_json(client.post(&stores).json(&json!({}))).await;
    let first = read_json(client.get(format!("{stores}?limit=1"))).await;
    assert_eq!(first["object"], "page");
    assert_eq!(first["has_more"], true);
    assert_eq!(first["data"].as_array().unwrap().len(), 1);
    let cursor = first["next"].as_str().unwrap();
    let next = read_json(client.get(format!("{stores}?limit=1&page={cursor}"))).await;
    assert_ne!(first["data"][0]["id"], next["data"][0]["id"]);
    assert_eq!(next["has_more"], false);
    assert!(next["next"].is_null());
    for request in [
        client.get(format!("{stores}?limit=0")),
        client.get(format!("{stores}?limit=101")),
        client.get(format!("{stores}?after=wrong")),
        client.get(format!("{path}/sessions?page={cursor}")),
        client.post(&path).json(&json!({"metadata":{"x":1}})),
        client.post(&path).json(&json!({"unknown":true})),
    ] {
        assert_eq!(request.send().await.unwrap().status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(read_json(client.delete(&path)).await, json!({"id":id,"deleted":true}));
    assert_eq!(client.get(&path).send().await.unwrap().status(), StatusCode::NOT_FOUND);
    assert_eq!(read_json(client.get(&stores)).await["data"], json!([empty]));
    server.abort();
    upstream.abort();
}

#[test]
fn history_shares_the_responses_tool_declarations_but_keeps_access_private() {
    let mut body = json!({"agent":{"model":"test-model","tools":[
        {"type":"history","store_id":"histstore_private"},
        {"type":"function","name":"get_weather","description":"Get weather.","parameters":{"type":"object"}},
        {"type":"web_search"},
        {"type":"mcp","server_label":"docs","transport":{"type":"http","server_url":"https://example.org/mcp"}}
    ]},"input":"Find my booking."});
    let session: AgentsRequestPayload = serde_json::from_value(body.clone()).unwrap();
    let request = RequestPayload::try_from(session).unwrap();
    let tools = serde_json::to_value(&request.tools).unwrap();
    let tools = tools.as_array().unwrap();
    for name in ["history.search", "history.list", "history.read", "get_weather"] {
        assert_eq!(
            tools
                .iter()
                .filter(|tool| tool["type"] == "function" && tool["name"] == name)
                .count(),
            1
        );
    }
    for kind in ["web_search_preview", "mcp"] {
        assert!(tools.iter().any(|tool| tool["type"] == kind));
    }
    assert!(!serde_json::to_string(&request).unwrap().contains("histstore_private"));
    body["agent"]["tools"][1]["name"] = json!("history.read");
    let duplicate: AgentsRequestPayload = serde_json::from_value(body).unwrap();
    assert!(duplicate.validate().is_err());
}

#[tokio::test]
async fn hosted_history_stream_and_continuation_keep_original_public_ids() {
    let model = MockServer::start_deque(vec![answer("OK", "recorded")]).await;
    let (state, directory) = stored_state(model.url()).await;
    let exec = Arc::clone(&state.exec_ctx);
    let (url, server) = spawn_gateway(state).await;
    let client = client();
    let source = read_json(client.post(format!("{url}{PATH}")).json(&json!({
        "agent":{"model":"test-model","tools":[{"type":"history"}]},
        "input":"My reservation is ZX721."
    })))
    .await;
    let store = source["agent"]["tools"][0]["store_id"].as_str().unwrap();
    assert!(store.starts_with("histstore_"));
    let source_id = source["id"].as_str().unwrap();
    let path = format!("{url}{PATH}/{source_id}");
    wait_idle(&client, &path).await;
    let before = read_json(client.get(format!("{path}/items?order=asc"))).await;
    let reference = json!({"session_id":source_id,"item_id":before["data"][0]["id"]});
    exec.agent_sessions.shutdown().await;
    server.abort();

    let reader_model = MockServer::start_deque(vec![
        named_function_response(
            "fc_find",
            "call_find",
            "history.search",
            &json!({"query":"ZX721","session_id":source_id}).to_string(),
        ),
        named_function_response("fc_read", "call_read", "history.read", &reference.to_string()),
        answer("ZX721", "found"),
        answer("ZX721", "confirmed"),
    ])
    .await;
    let mut config = test_config(reader_model.url());
    config.db_url = Some(format!("sqlite://{}", directory.path().join("sessions.db").display()));
    let mut state = test_state(&config).await;
    state.exec_ctx = Arc::new(ExecutionContext::from_config(&config).await.unwrap());
    let exec = Arc::clone(&state.exec_ctx);
    let (url, server) = spawn_gateway(state).await;
    let stream = client
        .post(format!("{url}{PATH}"))
        .json(&json!({
            "agent":{"model":"test-model","tools":[{"type":"history","store_id":store}]},
            "input":"Find my reservation.","stream":true
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    let events = support::named_sse_events(stream.lines());
    let reader = events
        .iter()
        .find(|event| event["type"] == "agent.session.created")
        .unwrap()["session"]["id"]
        .as_str()
        .unwrap();
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == "agent.session.requires_action")
    );
    let path = format!("{url}{PATH}/{reader}");
    wait_idle(&client, &path).await;
    let items = read_json(client.get(format!("{path}/items?order=asc"))).await;
    let data = items["data"].as_array().unwrap();
    assert_eq!(data.len(), 6, "{items}");
    for (index, name) in [(1, "history.search"), (3, "history.read")] {
        let call = &data[index];
        let output = &data[index + 1];
        assert_eq!(call["name"], name);
        assert_eq!(call["type"], "function_call");
        assert_eq!(output["type"], "function_call_output");
        assert_eq!(call["call_id"], output["call_id"]);
        assert!(events.iter().any(|event| event["item"] == *call));
        assert!(events.iter().any(|event| event["item"] == *output));
        let result: Value = serde_json::from_str(output["output"][0]["text"].as_str().unwrap()).unwrap();
        if index == 1 {
            assert_eq!(result["hits"][0]["ref"], reference);
        } else {
            assert_eq!(result["ref"], reference);
            assert_eq!(result["item"], before["data"][0]);
        }
    }
    client
        .post(format!("{path}/events"))
        .json(&input("Repeat it."))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    wait_idle(&client, &path).await;
    let requests = reader_model.request_bodies().await;
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests[3]["input"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| i["type"] == "function_call_output")
            .count(),
        2
    );
    assert!(
        requests[3]["input"]
            .to_string()
            .contains(reference["item_id"].as_str().unwrap())
    );
    assert_session_storage(directory.path(), reader, 8).await;
    assert_history_retention(&client, &url, store, source_id, reader, &before).await;
    exec.agent_sessions.shutdown().await;
    server.abort();
}

async fn assert_history_retention(
    client: &reqwest::Client,
    url: &str,
    store: &str,
    source: &str,
    reader: &str,
    before: &Value,
) {
    let path = format!("{url}{STORES}/{store}");
    let page = format!("{path}/sessions?limit=1");
    let first = read_json(client.get(&page)).await;
    assert_eq!(
        first["data"][0],
        read_json(client.get(format!("{url}{PATH}/{reader}"))).await
    );
    assert_eq!(
        read_json(client.delete(format!("{url}{PATH}/{reader}"))).await["deleted"],
        true
    );
    let empty = read_json(client.get(&page)).await;
    assert_eq!(empty["data"], json!([]));
    assert_eq!(empty["has_more"], true);
    let next = read_json(client.get(format!("{page}&page={}", empty["next"].as_str().unwrap()))).await;
    let source_path = format!("{url}{PATH}/{source}");
    assert_eq!(next["data"][0], read_json(client.get(&source_path)).await);
    assert_eq!(read_json(client.delete(&path)).await["deleted"], true);
    assert_eq!(read_json(client.get(&source_path)).await["id"], source);
    assert_eq!(
        read_json(client.get(format!("{source_path}/items?order=asc"))).await,
        *before
    );
    assert_eq!(
        read_json(client.get(format!("{source_path}/turns"))).await["data"][0]["status"],
        "completed"
    );
}
