use axum::{Router, body::{Body, to_bytes}, extract::{State, ws::{Message, WebSocketUpgrade}}, routing::{get, post}};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, coordinator::Coordinator},
    http::public::{realtime::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{ProviderExecutor, codex::CodexProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, realtime::ClientSecrets},
    scheduler::{Scheduler, SchedulerConfig},
    store::{Store, KeyCreate, KeyPatch, Inventory, CredentialInfo, ProviderInfo, PriceCreate},
    transport::{Transport, TransportRequest, TransportProfile, ProxyConfig, ConnectionPool, WebSocketUpgrade as Upgraded},
    usage::{PriceSpec, PricingMode, TokenRates},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::{Arc, RwLock}};
use tokio::sync::{Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

struct Publisher(mpsc::UnboundedSender<oxyproxy_api::plugin::services::UsageRecord>);
impl oxyproxy_api::core::usage_publication::UsagePublisher for Publisher {
    fn publish<'a>(&'a self, record: oxyproxy_api::plugin::services::UsageRecord, _: CancellationToken) -> oxyproxy_api::core::usage_publication::PublishFuture<'a> {
        Box::pin(async move { self.0.send(record).unwrap(); })
    }
}
struct Server { url: String, cancel: CancellationToken, task: tokio::task::JoinHandle<()> }
impl Server {
    async fn start(router: Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}",listener.local_addr().unwrap());
        let cancel = CancellationToken::new(); let stop = cancel.clone();
        let task = tokio::spawn(async move { axum::serve(listener,router).with_graceful_shutdown(stop.cancelled_owned()).await.unwrap(); });
        Self { url, cancel, task }
    }
    async fn close(self) { self.cancel.cancel(); self.task.await.unwrap(); }
}
#[derive(Clone)]
struct Upstream { events: mpsc::UnboundedSender<Value>, completion: Arc<Semaphore>, credential_id: &'static str, authorization: &'static str }
async fn upstream_socket(State(state): State<Upstream>, axum::extract::OriginalUri(uri): axum::extract::OriginalUri, headers: HeaderMap, upgrade: WebSocketUpgrade) -> axum::response::Response {
    assert_eq!(headers["authorization"],state.authorization);
    upgrade.protocols(["realtime"]).on_upgrade(move |mut socket| async move {
        socket.send(Message::Text(json!({"type":"session.created","path":uri.path(),"credential_id":state.credential_id}).to_string().into())).await.unwrap();
        let mut sequence = 0;
        while let Some(Ok(message)) = socket.next().await {
            match message {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                    state.events.send(value.clone()).unwrap();
                    if value["type"] == "response.create" {
                        sequence += 1; let id = format!("r{sequence}");
                        socket.send(Message::Text(json!({"type":"response.created","response":{"id":id}}).to_string().into())).await.unwrap();
                        if value["stall"] != true {
                            if value["wait_for_completion"] == true { state.completion.acquire().await.unwrap().forget(); }
                            let input = value["input_tokens"].as_u64().unwrap_or(120);
                            socket.send(Message::Text(json!({"type":"response.done","response":{"id":id,"status":"completed","usage":{"input_tokens":input,"input_tokens_details":{"cached_tokens":20},"output_tokens":40,"total_tokens":input+40}}}).to_string().into())).await.unwrap();
                        }
                    } else if value.is_null() {
                        socket.send(Message::Text(json!({"type":"error","error":{"code":"invalid_json","message":"Invalid JSON"}}).to_string().into())).await.unwrap();
                    }
                },
                Message::Binary(bytes) => { state.events.send(json!({"binary":bytes.len()})).unwrap(); if socket.send(Message::Binary(bytes)).await.is_err(){break;} },
                Message::Close(_) => break,
                _ => {}
            }
        }
    })
}
async fn bootstrap(State(state): State<Upstream>, headers: HeaderMap, body: Bytes) -> axum::response::Response {
    assert_eq!(headers["authorization"],"Bearer local-oauth");
    let value: Value = serde_json::from_slice(&body).unwrap();
    state.events.send(value).unwrap();
    let mut response = axum::response::Response::new(Body::from("v=0\r\ns=answer\r\n"));
    *response.status_mut()=StatusCode::CREATED;
    response.headers_mut().insert("location","/v1/live/rtc_local".parse().unwrap());
    response.headers_mut().insert("content-type","application/sdp".parse().unwrap()); response
}
async fn hangup(State(state): State<Upstream>, body: Bytes) -> StatusCode { state.events.send(json!({"hangup":String::from_utf8_lossy(&body)})).unwrap(); StatusCode::OK }
struct Fixture { directory: tempfile::TempDir, public: Arc<PublicState>, app: Router, upstream: Server, events: mpsc::UnboundedReceiver<Value>, completion: Arc<Semaphore>, a: i64 }
impl Fixture {
    async fn new() -> Self {
        let (events,receiver)=mpsc::unbounded_channel();
        let completion = Arc::new(Semaphore::new(0));
        let upstream = Server::start(Router::new().route("/realtime",get(upstream_socket)).route("/live/{id}",get(upstream_socket)).route("/realtime/calls",post(bootstrap)).route("/realtime/calls/{id}",get(upstream_socket)).route("/realtime/calls/{id}/hangup",post(hangup)).with_state(Upstream{events,completion:completion.clone(),credential_id:"c1",authorization:"Bearer local-oauth"})).await;
        let directory=tempfile::tempdir().unwrap();
        let config=Arc::new(Config::parse_yaml(b"port: 0\n").unwrap());
        let scheduler=Arc::new(Scheduler::new(SchedulerConfig::default()));
        let credential=Arc::new(CredentialSnapshot {id:"c1".into(),provider:"codex".into(),status:"active".into(),models:vec![Arc::from("gpt-live-1-codex")].into(),capacity:1,attributes:BTreeMap::from([("base_url".into(),upstream.url.clone())]),metadata:BTreeMap::from([("access_token".into(),json!("local-oauth"))]),..Default::default()});
        scheduler.register(credential).unwrap();
        let registry=Arc::new(ModelRegistry::default()); registry.register("c1".into(),"codex".into(),vec![Arc::new(ModelInfo{id:"gpt-live-1-codex".into(),..Default::default()})].into());
        let store=Store::open(directory.path().join("ledger.sqlite3")).unwrap();
        store.set_inventory(Inventory{providers:vec![ProviderInfo{provider_id:"codex".into(),display_name:"Codex".into()}],credentials:vec![CredentialInfo{credential_id:"c1".into(),provider_id:"codex".into(),name:"Local".into(),auth_index:"0".into()}]}).await.unwrap();
        let a=store.create_key(KeyCreate{name:"A".into(),key:Some("downstream-a".into()),quota_usd:Some("1".into()),..Default::default()},chrono::Utc::now().timestamp()).await.unwrap().resource.id;
        let _b=store.create_key(KeyCreate{name:"B".into(),key:Some("downstream-b".into()),..Default::default()},chrono::Utc::now().timestamp()).await.unwrap().resource.id;
        store.create_price(PriceCreate {provider_id:"codex".into(),upstream_model:"gpt-live-1-codex".into(),service_tier:"".into(),operation:"realtime".into(),spec:PriceSpec{mode:PricingMode::Local,reported_field:None,token_rates:Some(TokenRates{input_uncached:"1".into(),input_cache_read:"0.1".into(),input_cache_write:"0".into(),output_non_reasoning:"2".into(),output_reasoning:"0".into(),unclassified:"0".into()}),metric_rates:vec![]}}).await.unwrap();
        let coordinator=Arc::new(Coordinator::new(config.clone(),scheduler,registry,Some(store),Arc::new(RuntimeTasks::default())));
        let catalogs=Arc::new(Catalogs::embedded().unwrap());
        coordinator.register_executor("codex".into(),Arc::new(ProviderExecutor::Codex(CodexProvider::new(Arc::new(Transport::new(Default::default()).unwrap()),None,None,Arc::new(json!({})),catalogs.clone(),None))));
        let logger=Arc::new(Logger::new(LoggingConfig{request_log:false,commercial_mode:false,error_logs_max_files:1,logs_max_total_size_mb:0,directory:directory.path().join("logs"),version:"test".into()}));
        coordinator.set_logger(logger.clone());
        let public=Arc::new(PublicState{coordinator,logger,config:Arc::new(RwLock::new(config)),catalogs,home:None,plugins:Arc::new(RwLock::new(Arc::from([])))});
        let app=routes(public.clone());
        Self{directory,public,app,upstream,events:receiver,completion,a}
    }
    async fn request(&self,path:&str,key:&str,body:Value)->(StatusCode,HeaderMap,Value){
        let response=self.app.clone().oneshot(Request::post(path).header("authorization",format!("Bearer {key}")).header("content-type","application/json").body(Body::from(body.to_string())).unwrap()).await.unwrap();
        let status=response.status();let headers=response.headers().clone(); let bytes=to_bytes(response.into_body(),16<<20).await.unwrap();
        (status,headers,serde_json::from_slice(&bytes).unwrap_or_else(|_|json!({"raw":String::from_utf8_lossy(&bytes)})))
    }
    async fn close(self){self.public.coordinator.tasks.shutdown().await.unwrap(); self.upstream.close().await;drop(self.directory);}
}
async fn connect(url:&str,key:&str)->Upgraded {
    Transport::new(Default::default()).unwrap().websocket(TransportRequest{method:http::Method::GET,uri:url.replacen("http:","ws:",1).parse().unwrap(),headers:HeaderMap::from_iter([("authorization".parse().unwrap(),format!("Bearer {key}").parse().unwrap()),("sec-websocket-protocol".parse().unwrap(),"realtime".parse().unwrap())]),ordered_headers:vec![],body:Bytes::new(),profile:TransportProfile::Standard,proxy:ProxyConfig::Direct,tls:None,pool:ConnectionPool::Disabled,timeout:None},CancellationToken::new()).await.unwrap()
}
async fn next(socket:&mut wreq::ws::WebSocket)->Value { let message=socket.next().await.unwrap().unwrap();serde_json::from_slice(&message.into_data()).unwrap() }
#[tokio::test]
async fn native_websocket_protocol_binary_turn_billing_and_retained_capacity(){
    let mut fixture=Fixture::new().await;
    let (published,mut publications)=mpsc::unbounded_channel();
    fixture.public.coordinator.set_usage_publisher(Some(Arc::new(Publisher(published))));
    let server=Server::start(fixture.app.clone()).await;
    let Upgraded::Connected{mut socket,..}=connect(&format!("{}/v1/realtime?model=gpt-realtime",server.url),"downstream-a").await else {panic!("websocket rejected")};
    assert_eq!(socket.protocol().unwrap(),"realtime");assert_eq!(next(&mut socket).await["type"],"session.created");
    assert_eq!(fixture.public.coordinator.in_flight_snapshot().0,0);
    for _ in 0..2 { socket.send(wreq::ws::message::Message::text(r#"{"type":"response.create"}"#)).await.unwrap();assert_eq!(next(&mut socket).await["type"],"response.created");assert_eq!(next(&mut socket).await["type"],"response.done"); }
    let first = publications.recv().await.unwrap(); let second = publications.recv().await.unwrap();
    assert_eq!(first.provider,"codex"); assert_ne!(first.request_id,second.request_id);
    socket.send(wreq::ws::message::Message::Binary(Bytes::from_static(&[0,1,255]))).await.unwrap();assert_eq!(socket.next().await.unwrap().unwrap().into_data(),Bytes::from_static(&[0,1,255]));
    socket.send(wreq::ws::message::Message::text("invalid json")).await.unwrap();assert_eq!(next(&mut socket).await["error"]["code"],"invalid_json");
    let (status,_,_)=fixture.request("/v1/realtime/calls","downstream-b",json!({"sdp":"v=0"})).await;assert!(!status.is_success());
    let usage=fixture.public.coordinator.store.as_ref().unwrap().usage(fixture.a,None,None,chrono::Utc::now().timestamp()).await.unwrap();
    assert_eq!(usage.quota.used_usd,"0.00036400");
    socket.send(wreq::ws::message::Message::Close(None)).await.unwrap();drop(socket);server.close().await;
    assert_eq!(fixture.events.recv().await.unwrap()["type"],"response.create");
    fixture.close().await;
}

#[tokio::test]
async fn retained_realtime_group_mutation_finishes_started_turn_and_renews_scoped_session() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut fixture = Fixture::new().await;
        let (events, mut c2_events) = mpsc::unbounded_channel();
        let c2_upstream = Server::start(Router::new().route("/realtime", get(upstream_socket)).with_state(Upstream {
            events, completion: fixture.completion.clone(), credential_id: "c2", authorization: "Bearer local-oauth-c2",
        })).await;
        let mut c2 = (*fixture.public.coordinator.scheduler.credential("c1").unwrap()).clone();
        c2.id = "c2".into();
        c2.attributes.insert("base_url".into(), c2_upstream.url.clone());
        c2.metadata.insert("access_token".into(), json!("local-oauth-c2"));
        fixture.public.coordinator.scheduler.register(Arc::new(c2)).unwrap();
        fixture.public.coordinator.registry.register("c2".into(), "codex".into(), vec![Arc::new(ModelInfo { id: "gpt-live-1-codex".into(), ..Default::default() })].into());
        let store = fixture.public.coordinator.store.as_ref().unwrap().clone();
        store.set_inventory(Inventory {
            providers: vec![ProviderInfo { provider_id: "codex".into(), display_name: "Codex".into() }],
            credentials: ["c1", "c2"].into_iter().map(|id| CredentialInfo { credential_id: id.into(), provider_id: "codex".into(), name: id.into(), auth_index: id.into() }).collect(),
        }).await.unwrap();
        let providers = store.create_provider_group("realtime-provider".into(), vec!["codex".into()]).await.unwrap();
        let credentials = store.create_credential_group("realtime-credentials".into(), vec!["c1".into()]).await.unwrap();
        store.patch_key(fixture.a, KeyPatch { provider_group_id: Some(Some(providers.id)), credential_group_id: Some(Some(credentials.id)), ..Default::default() }, chrono::Utc::now().timestamp()).await.unwrap();
        let first_revision = store.scope(fixture.a).await.unwrap().scope.revision;
        let server = Server::start(fixture.app.clone()).await;
        let url = format!("{}/v1/realtime?model=gpt-realtime", server.url);
        let Upgraded::Connected { mut socket, .. } = connect(&url, "downstream-a").await else { panic!("C1 websocket rejected") };
        let created = next(&mut socket).await;
        assert_eq!(created["type"], "session.created");
        assert_eq!(created["credential_id"], "c1");
        let first = json!({"type":"response.create","wait_for_completion":true});
        socket.send(wreq::ws::message::Message::text(first.to_string())).await.unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        assert_eq!(fixture.events.recv().await.unwrap(), first);

        store.patch_credential_group(credentials.id, None, Some(vec!["c2".into()])).await.unwrap();
        let current = store.scope(fixture.a).await.unwrap();
        assert!(current.scope.revision > first_revision);
        assert_eq!(current.scope.provider_group_id, Some(providers.id));
        assert_eq!(current.scope.credential_group_id, Some(credentials.id));
        assert_eq!(current.providers, vec!["codex"]);
        assert_eq!(current.credentials, vec!["c2"]);
        fixture.completion.add_permits(1);
        let completed = next(&mut socket).await;
        assert_eq!(completed["type"], "response.done");
        assert_eq!(completed["response"]["status"], "completed");
        let records = store.usage_records(fixture.a, None, 100).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].credential_id, "c1");
        assert_eq!(records[0].scope_revision, first_revision);
        assert_eq!(records[0].cost_usd.as_deref(), Some("0.00018200"));

        // The Go relay keeps its selected OAuth socket; a new scope requires a fresh bootstrap.
        socket.send(wreq::ws::message::Message::text(r#"{"type":"response.create"}"#)).await.unwrap();
        let boundary = next(&mut socket).await;
        assert_eq!(boundary["type"], "error");
        assert_eq!(boundary["error"]["code"], "scope_denied");
        assert!(socket.next().await.is_none_or(|value| value.is_err() || matches!(value, Ok(wreq::ws::message::Message::Close(_)))));
        drop(socket);
        assert!(fixture.events.try_recv().is_err());
        assert!(c2_events.try_recv().is_err());
        assert_eq!(store.usage_records(fixture.a, None, 100).await.unwrap().len(), 1);

        let Upgraded::Connected { mut socket, .. } = connect(&url, "downstream-a").await else { panic!("C2 websocket rejected") };
        let renewed = next(&mut socket).await;
        assert_eq!(renewed["type"], "session.created");
        assert_eq!(renewed["credential_id"], "c2");
        for input in [120, 121] {
            let turn = json!({"type":"response.create","input_tokens":input});
            socket.send(wreq::ws::message::Message::text(turn.to_string())).await.unwrap();
            assert_eq!(next(&mut socket).await["type"], "response.created");
            assert_eq!(next(&mut socket).await["type"], "response.done");
            assert_eq!(c2_events.recv().await.unwrap(), turn);
        }
        let records = store.usage_records(fixture.a, None, 100).await.unwrap();
        assert_eq!(records.len(), 3);
        for (record, (credential, revision, cost)) in records.iter().zip([
            ("c1", first_revision, "0.00018200"),
            ("c2", current.scope.revision, "0.00018200"),
            ("c2", current.scope.revision, "0.00018300"),
        ]) {
            assert_eq!(record.key_id, fixture.a);
            assert_eq!(record.provider, "codex");
            assert_eq!(record.credential_id, credential);
            assert_eq!(record.scope_revision, revision);
            assert_eq!(record.operation, "realtime");
            assert_eq!(record.model, "gpt-live-1-codex");
            assert_eq!(record.billing_status, "charged");
            assert_eq!(record.cost_usd.as_deref(), Some(cost));
            assert!(!record.failed);
        }
        assert_eq!(records.iter().map(|record| record.request_id).collect::<std::collections::BTreeSet<_>>().len(), 3);
        assert_eq!(records.iter().map(|record| record.attempt_id).collect::<std::collections::BTreeSet<_>>().len(), 3);
        assert_eq!(records.iter().map(|record| record.execution_id).collect::<std::collections::BTreeSet<_>>().len(), 3);
        let usage = store.usage(fixture.a, None, None, chrono::Utc::now().timestamp()).await.unwrap();
        assert_eq!((usage.totals.requests, usage.totals.attempts, usage.totals.successes, usage.totals.failures), (3, 3, 3, 0));
        assert_eq!(usage.quota.used_usd, "0.00054700");
        assert_eq!(usage.unresolved_attempts, 0);
        assert!(fixture.events.try_recv().is_err());
        socket.send(wreq::ws::message::Message::Close(None)).await.unwrap();
        drop(socket);
        server.close().await;
        fixture.close().await;
        c2_upstream.close().await;
    }).await.unwrap();
}
#[tokio::test]
async fn sdp_call_owner_secret_scope_sideband_and_hangup(){
    let oracle: Value = serde_json::from_str(include_str!("fixtures/compat/public_realtime/oracle.json")).unwrap();
    let call = oracle["cases"].as_array().unwrap().iter().find(|case| case["path"] == "/v1/realtime/calls").unwrap();
    for (create_path, ephemeral, sideband_path) in [
        ("/v1/live", false, "/v1/live/rtc_local"),
        ("/v1/realtime", true, "/v1/live/rtc_local"),
        ("/v1/realtime", false, "/v1/realtime/calls/rtc_local"),
        ("/v1/realtime/calls", true, "/v1/realtime/calls/rtc_local"),
        ("/v1/live", false, "/v1/realtime/calls/rtc_local"),
    ] {
        let mut fixture=Fixture::new().await;
        let (status,headers,secret)=fixture.request("/v1/realtime/client_secrets","downstream-a",json!({"session":{"model":"gpt-realtime","voice":"alloy"},"expires_after":{"anchor":"created_at","seconds":10}})).await;
        assert_eq!(status,StatusCode::OK);assert_eq!(headers["cache-control"],"no-store");assert_eq!(secret["session"]["model"],"gpt-realtime");
        let token=secret["value"].as_str().unwrap();
        let (status,_,value)=fixture.request("/v1/live",token,json!({})).await;
        assert_eq!(status,StatusCode::UNAUTHORIZED);assert!(value["error"].is_string());
        let server=Server::start(fixture.app.clone()).await;
        let Upgraded::Rejected(response)=connect(&format!("{}/v1/live/rtc_local",server.url),token).await else {panic!("live accepted an ephemeral secret")};
        assert_eq!(response.status,StatusCode::UNAUTHORIZED);
        for id in ["invalid.id", "%2F"] {
            let Upgraded::Rejected(response)=connect(&format!("{}/v1/live/{id}",server.url),"downstream-a").await else {panic!("invalid live call ID accepted")};
            assert_eq!(response.status,StatusCode::BAD_REQUEST);
        }
        let request = Request::get("/v1/live/rtc_local").header("authorization","Bearer downstream-a").body(Body::empty()).unwrap();
        let response=fixture.app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(),StatusCode::UPGRADE_REQUIRED);assert_eq!(response.headers()["upgrade"],"websocket");
        let key=if ephemeral {token} else {"downstream-a"};
        let body=if ephemeral {json!({"sdp":"v=0\r\ns=real-offer\r\n","session":{"model":"wrong"}})} else {serde_json::from_str(call["body"].as_str().unwrap()).unwrap()};
        let (status,headers,answer)=fixture.request(create_path,key,body).await;
        assert_eq!(status.as_u16(),call["status"].as_u64().unwrap() as u16);assert_eq!(answer,call["response"]);
        assert_eq!(headers["location"],if create_path == "/v1/live" {"/v1/live/rtc_local"} else {"/v1/realtime/calls/rtc_local"});
        let mut expected_payload = call["upstream_payload"].clone();
        if ephemeral {
            let secret_case = oracle["cases"].as_array().unwrap().iter().find(|case| case["path"] == "/v1/realtime/client_secrets" && case["response"]["session"]["voice"] == "alloy").unwrap();
            expected_payload["session"]["type"] = secret_case["response"]["session"]["type"].clone();
        }
        assert_eq!(fixture.events.recv().await.unwrap(),expected_payload);
        let (status,_,value)=fixture.request("/v1/realtime/calls/rtc_local/hangup","downstream-b",json!({})).await;assert_eq!(status,StatusCode::FORBIDDEN);assert_eq!(value["error"]["code"],"realtime_call_scope_mismatch");
        let Upgraded::Rejected(response)=connect(&format!("{}{sideband_path}",server.url),"downstream-b").await else {panic!("foreign owner joined call")};
        assert_eq!(response.status,StatusCode::FORBIDDEN);
        if !ephemeral {
            let Upgraded::Rejected(response)=connect(&format!("{}/v1/realtime/calls/rtc_local",server.url),token).await else {panic!("unbound secret joined live call")};
            assert_eq!(response.status,StatusCode::FORBIDDEN);
        }
        let sideband_key=if sideband_path.starts_with("/v1/live/") {"downstream-a"} else {key};
        let connect_path=if create_path == "/v1/live" && sideband_path.starts_with("/v1/live/") {"/v1/live/%20rtc_local%20"} else {sideband_path};
        let Upgraded::Connected{mut socket,..}=connect(&format!("{}{connect_path}",server.url),sideband_key).await else {panic!("sideband rejected")};
        let created=next(&mut socket).await;assert_eq!(created["type"],"session.created");
        assert_eq!(created["path"],sideband_path.trim_start_matches("/v1"));
        let busy_path=if sideband_path.starts_with("/v1/live/") {"/v1/realtime/calls/rtc_local"} else {"/v1/live/rtc_local"};
        let Upgraded::Rejected(response)=connect(&format!("{}{busy_path}",server.url),"downstream-a").await else {panic!("alias bypassed active sideband claim")};
        assert_eq!(response.status,StatusCode::CONFLICT);
        socket.send(wreq::ws::message::Message::text(r#"{"type":"response.create"}"#)).await.unwrap();assert_eq!(next(&mut socket).await["type"],"response.created");assert_eq!(next(&mut socket).await["type"],"response.done");
        let usage=fixture.public.coordinator.store.as_ref().unwrap().usage(fixture.a,None,None,chrono::Utc::now().timestamp()).await.unwrap();assert_eq!(usage.quota.used_usd,"0.00018200");
        let (status,_,_)=fixture.request("/v1/realtime/calls/rtc_local/hangup","downstream-a",json!({"reason":"finished"})).await;assert_eq!(status,StatusCode::OK);
        assert!(socket.next().await.is_none_or(|value|value.is_err()||matches!(value,Ok(wreq::ws::message::Message::Close(_)))));drop(socket);
        for path in ["/v1/live/rtc_local","/v1/realtime/calls/rtc_local"] {
            let Upgraded::Rejected(response)=connect(&format!("{}{path}",server.url),"downstream-a").await else {panic!("hangup retained an alias")};
            assert_eq!(response.status,StatusCode::NOT_FOUND);
        }
        server.close().await;fixture.close().await;
    }
}
#[tokio::test]
async fn ephemeral_issuer_expiry_scope_and_source_capabilities(){
    let fixture=Fixture::new().await;
    let (_,_,secret)=fixture.request("/v1/realtime/client_secrets","downstream-a",json!({})).await;
    let server=Server::start(fixture.app.clone()).await;let token=secret["value"].as_str().unwrap();
    let Upgraded::Rejected(response)=connect(&format!("{}/v1/realtime?model=unrelated",server.url),token).await else {panic!("out-of-scope model accepted")};assert_eq!(response.status,StatusCode::FORBIDDEN);
    fixture.public.coordinator.store.as_ref().unwrap().patch_key(fixture.a,KeyPatch{expires_at:Some(Some("2020-01-01T00:00:00Z".into())),..Default::default()},chrono::Utc::now().timestamp()).await.unwrap();
    let Upgraded::Rejected(response)=connect(&format!("{}/v1/realtime",server.url),token).await else {panic!("expired issuer accepted")};assert_eq!(response.status,StatusCode::FORBIDDEN);
    for path in ["/v1/realtime/translations","/v1/realtime/translations/client_secrets","/v1/realtime/transcription_sessions","/v1/realtime/calls/rtc_local/accept","/v1/realtime/calls/rtc_local/reject","/v1/realtime/calls/rtc_local/refer"] {let(status,_,value)=fixture.request(path,"downstream-b",json!({})).await;assert_eq!(status,StatusCode::NOT_IMPLEMENTED,"{path}");assert_eq!(value["error"]["code"],"realtime_capability_not_supported");}
    let secrets=ClientSecrets::default();let now=chrono::Utc::now();let(token,_)=secrets.create(json!({"type":"realtime"}),Some(std::time::Duration::from_secs(10)),"issuer".into(),"".into(),now).unwrap();assert!(secrets.authenticate(&token,now+chrono::Duration::seconds(9)).is_ok());assert!(secrets.authenticate(&token,now+chrono::Duration::seconds(10)).is_err());
    server.close().await;fixture.close().await;
}
#[tokio::test]
async fn accepted_cancellation_is_pending_not_free_and_revoked_scope_stops_turn(){
    let fixture=Fixture::new().await;let server=Server::start(fixture.app.clone()).await;
    let Upgraded::Connected{mut socket,..}=connect(&format!("{}/v1/realtime",server.url),"downstream-a").await else {panic!("websocket rejected")};next(&mut socket).await;
    socket.send(wreq::ws::message::Message::text(r#"{"type":"response.create","stall":true}"#)).await.unwrap();assert_eq!(next(&mut socket).await["type"],"response.created");
    fixture.public.coordinator.store.as_ref().unwrap().patch_key(fixture.a,KeyPatch{status:Some("disabled".into()),..Default::default()},chrono::Utc::now().timestamp()).await.unwrap();
    socket.send(wreq::ws::message::Message::text(r#"{"type":"response.cancel"}"#)).await.unwrap();assert_eq!(next(&mut socket).await["type"],"error");drop(socket);server.close().await;
    let usage=fixture.public.coordinator.store.as_ref().unwrap().usage(fixture.a,None,None,chrono::Utc::now().timestamp()).await.unwrap();assert_eq!(usage.quota.used_usd,"0.00000000");assert!(usage.unresolved_attempts > 0);
    fixture.close().await;
}

#[path = "fixtures/compat/public_realtime/peer.rs"]
mod peer;
#[tokio::test]
async fn http_sdp_real_ice_dtls_opus_and_data_channel_turn_settlement() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        use webrtc::peer_connection::RTCSessionDescription;
        let fixture = Fixture::new().await;
        let desktop = Arc::new(tokio::sync::Mutex::new(peer::Endpoint::new(3001).await));
        let upstream = Arc::new(tokio::sync::Mutex::new(peer::Endpoint::new(3002).await));
        let endpoint = upstream.clone();
        let supplier = Server::start(Router::new().route("/realtime/calls", post(move |body: Bytes| {
            let endpoint = endpoint.clone();
            async move {
                let mut endpoint = endpoint.lock().await;
                let value: Value = serde_json::from_slice(&body).unwrap();
                endpoint.pc.set_remote_description(RTCSessionDescription::offer(value["sdp"].as_str().unwrap().into()).unwrap()).await.unwrap();
                let answer = endpoint.pc.create_answer(None).await.unwrap();
                endpoint.pc.set_local_description(answer).await.unwrap();
                let answer = endpoint.gathered().await;
                let mut response = axum::response::Response::new(Body::from(answer));
                *response.status_mut() = StatusCode::CREATED;
                response.headers_mut().insert("location", "/v1/realtime/calls/rtc_media".parse().unwrap());
                response.headers_mut().insert("content-type", "application/sdp".parse().unwrap());
                response
            }
        }))).await;
        let mut credential = (*fixture.public.coordinator.scheduler.credential("c1").unwrap()).clone();
        credential.attributes.insert("base_url".into(), supplier.url.clone());
        fixture.public.coordinator.scheduler.register(Arc::new(credential)).unwrap();
        let config = Arc::new(Config::parse_yaml(b"port: 0\ncodex:\n  live-media-relay:\n    enabled: true\n    max-sessions: 1\n").unwrap());
        *fixture.public.config.write().unwrap() = config.clone();
        fixture.public.coordinator.set_config(config);
        let mut desktop = desktop.lock().await;
        let channel = desktop.pc.create_data_channel("oai-events", None).await.unwrap();
        let offer = desktop.pc.create_offer(None).await.unwrap();
        desktop.pc.set_local_description(offer).await.unwrap();
        let offer = desktop.gathered().await;
        let response = fixture.app.clone().oneshot(Request::post("/v1/realtime/calls").header("authorization", "Bearer downstream-a").header("content-type", "application/json").body(Body::from(json!({"sdp":offer}).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let answer = String::from_utf8(to_bytes(response.into_body(),16<<20).await.unwrap().to_vec()).unwrap();
        desktop.pc.set_remote_description(RTCSessionDescription::answer(answer).unwrap()).await.unwrap();
        desktop.connected().await;
        let mut upstream = upstream.lock().await;
        upstream.connected().await;
        peer::opened(&channel).await;
        let upstream_channel = upstream.announced().await;
        peer::opened(&upstream_channel).await;
        channel.send_text(r#"{"type":"response.create"}"#).await.unwrap();
        assert_eq!(peer::message(&upstream_channel).await,r#"{"type":"response.create"}"#);
        upstream_channel.send_text(r#"{"type":"response.created","response":{"id":"media-turn"}}"#).await.unwrap();
        assert!(peer::message(&channel).await.contains("response.created"));
        upstream_channel.send_text(r#"{"type":"response.done","response":{"id":"media-turn","usage":{"input_tokens":120,"input_tokens_details":{"cached_tokens":20},"output_tokens":40,"total_tokens":160}}}"#).await.unwrap();
        assert!(peer::message(&channel).await.contains("response.done"));
        desktop.send_opus(b"\xf8\xff\xfe").await;
        assert_eq!(upstream.packets.recv().await.unwrap(),Bytes::from_static(b"\xf8\xff\xfe"));
        let usage=fixture.public.coordinator.store.as_ref().unwrap().usage(fixture.a,None,None,chrono::Utc::now().timestamp()).await.unwrap();
        assert_eq!(usage.quota.used_usd,"0.00018200");
        desktop.pc.close().await.unwrap(); upstream.pc.close().await.unwrap();
        drop(desktop); drop(upstream);
        fixture.public.coordinator.tasks.cancel.cancel();
        supplier.close().await;
        fixture.close().await;
    }).await.unwrap();
}

#[tokio::test]
async fn websocket_offered_subprotocol_can_be_declined_by_real_upstream() {
    let server = Server::start(Router::new().route("/", get(|upgrade: WebSocketUpgrade| async move {
        upgrade.on_upgrade(|mut socket| async move {
            socket.send(Message::Text("without-subprotocol".into())).await.unwrap();
        })
    }))).await;
    let Upgraded::Connected { mut socket, .. } = connect(&format!("{}/",server.url),"downstream-a").await else { panic!("optional subprotocol rejected"); };
    assert!(socket.protocol().is_none());
    assert_eq!(socket.next().await.unwrap().unwrap().into_data(),Bytes::from_static(b"without-subprotocol"));
    drop(socket);server.close().await;
}

#[path = "fixtures/compat/public_realtime/home.rs"]
mod home;

#[tokio::test]
async fn home_realtime_retains_one_grant_orders_usage_and_never_rebinds_after_fencing() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        for disconnect in [false, true] {
            let mut fixture = Fixture::new().await;
            let mut home = home::HomePeer::start(&mut fixture).await;
            let server = Server::start(fixture.app.clone()).await;
            let Upgraded::Connected { mut socket, .. } = connect(&format!("{}/v1/realtime?model=gpt-realtime", server.url), "downstream-a").await else { panic!("Home websocket rejected") };
            assert_eq!(next(&mut socket).await["type"], "session.created");
            let dispatch = home.dispatches.recv().await.unwrap();
            assert_eq!(dispatch["concurrency_protocol"], 1);
            assert_eq!(dispatch["headers"]["authorization"], "Bearer downstream-a");
            assert_eq!(dispatch["scheduler_context"]["entry_protocol"], "realtime");
            for input in [120, 121] {
                socket.send(wreq::ws::message::Message::text(json!({"type":"response.create","input_tokens":input}).to_string())).await.unwrap();
                assert_eq!(next(&mut socket).await["type"], "response.created");
                assert_eq!(next(&mut socket).await["type"], "response.done");
                assert_eq!(fixture.public.coordinator.in_flight_snapshot().0, 0, "Home executions must not enter local logical observation");
                assert!(home.releases.try_recv().is_err(), "per-turn settlement must retain the connection grant");
                assert_eq!(fixture.events.recv().await.unwrap()["input_tokens"], input);
            }
            let first = home.usage.recv().await.unwrap();
            let second = home.usage.recv().await.unwrap();
            for (record, input) in [(&first, 120), (&second, 121)] {
                assert_eq!(record["tokens"]["input_tokens"], input);
                assert_eq!(record["tokens"]["output_tokens"], 40);
                assert_eq!(record["auth_id"], "home-codex");
                assert_eq!(record["model"], "gpt-live-1-codex");
                assert_eq!(record["selection_id"], "realtime-home");
                assert_eq!(record["failed"], false);
            }
            assert_ne!(first["request_id"], second["request_id"]);
            assert_ne!(first["execution_id"], second["execution_id"]);
            let usage = fixture.public.coordinator.store.as_ref().unwrap().usage(fixture.a, None, None, chrono::Utc::now().timestamp()).await.unwrap();
            assert_eq!(usage.quota.used_usd, "0.00000000", "Home must not fall back to the available local ledger");
            if disconnect {
                home.cancel.cancel();
                home.draining.recv().await.unwrap();
                assert!(!home.client.heartbeat_ok());
            } else {
                fixture.public.coordinator.set_home(home.client.clone(), home.runtime.releases.clone());
            }
            socket.send(wreq::ws::message::Message::text(r#"{"type":"response.create"}"#)).await.unwrap();
            let rejected = next(&mut socket).await;
            assert_eq!(rejected["type"], "error");
            assert_eq!(rejected["error"]["type"], "server_error");
            drop(socket);
            server.close().await;
            let released = home.releases.recv().await.unwrap();
            assert_eq!((released.credential_id.as_str(), released.model.as_str(), released.release_seq), ("home-codex", "gpt-live-1-codex", 1));
            assert!(fixture.events.try_recv().is_err(), "a fenced turn must not reach the retained or local upstream");
            assert!(home.dispatches.try_recv().is_err(), "a fenced connection must not redispatch under new authority");
            if disconnect { home.drained.notify_one(); }
            assert!(home.releases.try_recv().is_err());
            home.close().await;
            fixture.close().await;
        }
    }).await.unwrap();
}

#[tokio::test]
async fn pinned_go_routes_secrets_and_actual_call_payload_match() {
    let oracle: Value = serde_json::from_str(include_str!("fixtures/compat/public_realtime/oracle.json")).unwrap();
    assert_eq!(oracle["source_sha"], "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd");
    for case in oracle["cases"].as_array().unwrap() {
        let mut fixture = Fixture::new().await;
        let request = Request::builder().method(case["method"].as_str().unwrap()).uri(case["path"].as_str().unwrap()).header("authorization", "Bearer downstream-a").header("content-type", "application/json").body(Body::from(case["body"].as_str().unwrap().to_owned())).unwrap();
        let response = fixture.app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status().as_u16(), case["status"].as_u64().unwrap() as u16, "{case}");
        assert_eq!(response.headers().get("cache-control").and_then(|value|value.to_str().ok()).unwrap_or(""), case["cache_control"].as_str().unwrap());
        if let Some(location) = case["location"].as_str() { assert_eq!(response.headers().get("location").and_then(|value|value.to_str().ok()).unwrap_or(""), location.replace("call-123", "rtc_local")); }
        if let Some(upgrade) = case["upgrade"].as_str() { assert_eq!(response.headers().get("upgrade").and_then(|value|value.to_str().ok()).unwrap_or(""), upgrade); }
        let bytes = to_bytes(response.into_body(), 16 << 20).await.unwrap();
        let mut body: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({"raw":String::from_utf8_lossy(&bytes)}));
        for pointer in ["", "/session", "/client_secret"] {
            if let Some(object) = body.pointer_mut(pointer).and_then(Value::as_object_mut) {
                if let Some(value) = object.get_mut("value") { assert!(value.as_str().unwrap().starts_with("ek_")); *value = json!("ek_<random>"); }
                if let Some(value) = object.get_mut("expires_at") { assert!(value.as_i64().unwrap() > chrono::Utc::now().timestamp()); *value = json!(0); }
                if let Some(value) = object.get_mut("id") { *value = json!("sess_<random>"); }
            }
        }
        assert_eq!(body, case["response"], "{case}");
        if let Some(payload) = case.get("upstream_payload") { assert_eq!(&fixture.events.recv().await.unwrap(), payload); }
        fixture.close().await;
    }
}
