use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use oxyproxy_api::{
    core::{AdmissionRequest, AttemptStart, CredentialSnapshot, SelectionRequest, Settlement},
    http::extensions,
    scheduler::Scheduler,
    store::{CredentialInfo, Inventory, KeyCreate, KeyPatch, ProviderInfo, Store, StoreError},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Instant};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tower::ServiceExt;
use uuid::Uuid;
const NOW: i64 = 1_735_732_800;
async fn request(app: &Router, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (
        status,
        if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        },
    )
}
async fn setup() -> (tempfile::TempDir, Arc<Store>, Scheduler, Router) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    let scheduler = Scheduler::default();
    let mut inventory = Inventory {
        providers: vec![
            ProviderInfo {
                provider_id: "p1".into(),
                display_name: "one".into(),
            },
            ProviderInfo {
                provider_id: "p2".into(),
                display_name: "two".into(),
            },
        ],
        credentials: vec![],
    };
    for (id, provider, models) in [
        ("c1", "p1", vec!["m"]),
        ("c2", "p1", vec!["m", "n"]),
        ("c3", "p2", vec!["m"]),
    ] {
        scheduler
            .register(Arc::new(CredentialSnapshot {
                id: id.into(),
                provider: provider.into(),
                models: models.into_iter().map(Arc::from).collect::<Vec<_>>().into(),
                capacity: 8,
                status: "active".into(),
                ..Default::default()
            }))
            .unwrap();
        inventory.credentials.push(CredentialInfo {
            credential_id: id.into(),
            provider_id: provider.into(),
            name: id.into(),
            auth_index: id.into(),
        });
    }
    store.set_inventory(inventory).await.unwrap();
    let app = extensions::routes(store.clone());
    (dir, store, scheduler, app)
}

// This consumer crosses the actual admission/selection/start boundary before any socket write.
async fn forward(store: &Store, scheduler: &Scheduler, key: i64, pinned: Option<&str>) -> String {
    let admission = store
        .admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: key,
            now: NOW,
        })
        .await
        .unwrap();
    let selection = SelectionRequest {
        provider: "p1".into(),
        model: "m".into(),
        scope: admission.scope.clone(),
        pinned: pinned.map(Arc::from),
        ..Default::default()
    };
    let lease = scheduler.acquire(&selection, Instant::now()).unwrap();
    let credential = lease.credential.id.to_string();
    let start = AttemptStart {
        attempt_id: Uuid::new_v4(),
        admission,
        credential_id: lease.credential.id.clone(),
        provider: lease.credential.provider.clone(),
        model: "m".into(),
        requested_model: "m".into(),
        service_tier: "".into(),
        operation: "generate".into(),
        pricing_revision: None,
        now: NOW,
    };
    store.start_attempt(start.clone()).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        loop {
            let mut chunk = [0; 256];
            let n = socket.read(&mut chunk).await.unwrap();
            assert!(n > 0);
            bytes.extend_from_slice(&chunk[..n]);
            if bytes.windows(4).any(|s| s == b"\r\n\r\n") {
                break;
            }
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
            .await
            .unwrap();
        String::from_utf8(bytes).unwrap()
    });
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(format!("POST /generate HTTP/1.1\r\nHost: loopback\r\nX-Credential: {credential}\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await.unwrap();
    assert!(response.starts_with(b"HTTP/1.1 200"));
    let received = upstream.await.unwrap();
    store
        .settle(Settlement {
            attempt_id: start.attempt_id,
            key_id: key,
            records: vec![],
            completed_at: NOW,
            accepted: false,
            failed: false,
        })
        .await
        .unwrap();
    drop(lease);
    received
}

#[tokio::test]
async fn extension_groups_intersection_filters_actual_forward_pin_and_model_catalog() {
    let (_dir, s, scheduler, app) = setup().await;
    let (status, pg) = request(
        &app,
        "POST",
        "/provider-groups",
        json!({"name":"team","provider_ids":["p1"]}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let pg = pg["id"].as_i64().unwrap();
    let (_, cg) = request(
        &app,
        "POST",
        "/credential-groups",
        json!({"name":"credentials","credential_ids":["c1","c3"]}),
    )
    .await;
    let cg = cg["id"].as_i64().unwrap();
    let (_, a) = request(
        &app,
        "POST",
        "/client-keys",
        json!({"name":"a","provider_group_id":pg,"credential_group_id":cg}),
    )
    .await;
    let a = a["id"].as_i64().unwrap();
    let b = s
        .create_key(
            KeyCreate {
                name: "b".into(),
                ..Default::default()
            },
            NOW,
        )
        .await
        .unwrap()
        .resource
        .id;
    for _ in 0..3 {
        assert!(
            forward(&s, &scheduler, a, Some("c1"))
                .await
                .contains("X-Credential: c1")
        );
    }
    assert!(
        !scheduler
            .models(&s.scope(a).await.unwrap().snapshot(), Instant::now())
            .iter()
            .any(|m| &**m == "n")
    );
    assert!(
        forward(&s, &scheduler, b, Some("c2"))
            .await
            .contains("X-Credential: c2")
    );
    let old = s
        .admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: a,
            now: NOW,
        })
        .await
        .unwrap();
    let (status, _) = request(
        &app,
        "PATCH",
        &format!("/credential-groups/{cg}"),
        json!({"credential_ids":["c2"]}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let old_attempt = AttemptStart {
        attempt_id: Uuid::new_v4(),
        admission: old,
        credential_id: "c1".into(),
        provider: "p1".into(),
        model: "m".into(),
        requested_model: "m".into(),
        service_tier: "".into(),
        operation: "generate".into(),
        pricing_revision: None,
        now: NOW,
    };
    assert!(matches!(
        s.start_attempt(old_attempt).await,
        Err(StoreError::PolicyChanged)
    ));
    assert!(
        forward(&s, &scheduler, a, Some("c2"))
            .await
            .contains("X-Credential: c2")
    );
    assert!(
        scheduler
            .models(&s.scope(a).await.unwrap().snapshot(), Instant::now())
            .iter()
            .any(|m| &**m == "n")
    );
    let (status, error) = request(
        &app,
        "DELETE",
        &format!("/credential-groups/{cg}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["error"]["code"], "group_in_use");
    let (status, key) = request(
        &app,
        "PATCH",
        &format!("/client-keys/{a}"),
        json!({"credential_group_id":null}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(key["credential_group_id"].is_null());
    assert_eq!(
        request(
            &app,
            "DELETE",
            &format!("/credential-groups/{cg}"),
            Value::Null
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn group_tombstones_empty_groups_and_no_cross_scope_pinned_fallback() {
    let (_dir, s, scheduler, _app) = setup().await;
    let group = s
        .create_credential_group("empty".into(), vec![])
        .await
        .unwrap();
    let key = s
        .create_key(
            KeyCreate {
                name: "scoped".into(),
                credential_group_id: Some(group.id),
                ..Default::default()
            },
            NOW,
        )
        .await
        .unwrap()
        .resource
        .id;
    let admission = s
        .admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: key,
            now: NOW,
        })
        .await
        .unwrap();
    let req = SelectionRequest {
        provider: "p1".into(),
        model: "m".into(),
        scope: admission.scope,
        pinned: Some("c1".into()),
        ..Default::default()
    };
    assert!(scheduler.acquire(&req, Instant::now()).is_err());
    s.patch_credential_group(group.id, None, Some(vec!["c1".into()]))
        .await
        .unwrap();
    s.set_inventory(Inventory {
        providers: vec![ProviderInfo {
            provider_id: "p1".into(),
            display_name: "one".into(),
        }],
        credentials: vec![CredentialInfo {
            credential_id: "different-id".into(),
            provider_id: "p1".into(),
            name: "reused index".into(),
            auth_index: "c1".into(),
        }],
    })
    .await
    .unwrap();
    assert_eq!(
        s.credential_group(group.id).await.unwrap().credential_ids,
        vec!["c1"]
    );
    let admission = s
        .admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: key,
            now: NOW,
        })
        .await
        .unwrap();
    let start = AttemptStart {
        attempt_id: Uuid::new_v4(),
        admission,
        credential_id: "different-id".into(),
        provider: "p1".into(),
        model: "m".into(),
        requested_model: "m".into(),
        service_tier: "".into(),
        operation: "generate".into(),
        pricing_revision: None,
        now: NOW,
    };
    assert!(matches!(
        s.start_attempt(start).await,
        Err(StoreError::PolicyChanged)
    ));
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn config_shadow_adoption_removal_restore_revocation_and_no_anonymous_bypass() {
    let (_dir, s, _scheduler, app) = setup().await;
    assert!(!s.authentication_required().await.unwrap());
    s.upsert_config_keys(vec![("legacy-secret".into(), None)], NOW)
        .await
        .unwrap();
    let old = s
        .authenticate("legacy-secret", NOW, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.resource.name, format!("key-{}", old.resource.id));
    let (_, initial_api) = request(&app, "GET", "/client-keys", Value::Null).await;
    assert_eq!(initial_api["items"][0]["revoked"], false);
    assert_eq!(initial_api["items"][0]["config_present"], true);
    assert_eq!(initial_api["items"][0]["policy_managed"], false);
    let adopted = s
        .create_key(
            KeyCreate {
                name: "owned".into(),
                key: Some("legacy-secret".into()),
                quota_usd: Some("1".into()),
                ..Default::default()
            },
            NOW,
        )
        .await
        .unwrap();
    assert_eq!(adopted.resource.id, old.resource.id);
    assert_eq!(adopted.resource.source, "config");
    let (_, adopted_api) = request(
        &app,
        "GET",
        &format!("/client-keys/{}", old.resource.id),
        Value::Null,
    )
    .await;
    assert_eq!(adopted_api["revoked"], false);
    assert_eq!(adopted_api["config_present"], true);
    assert_eq!(adopted_api["policy_managed"], true);
    s.upsert_config_keys(vec![], NOW + 1).await.unwrap();
    let (_, removed_api) = request(
        &app,
        "GET",
        &format!("/client-keys/{}", old.resource.id),
        Value::Null,
    )
    .await;
    assert_eq!(removed_api["config_present"], false);
    assert_eq!(removed_api["policy_managed"], true);
    assert!(matches!(
        s.authenticate("legacy-secret", NOW + 1, false).await,
        Err(StoreError::Disabled)
    ));
    s.upsert_config_keys(vec![("legacy-secret".into(), None)], NOW + 2)
        .await
        .unwrap();
    assert_eq!(
        s.authenticate("legacy-secret", NOW + 2, false)
            .await
            .unwrap()
            .unwrap()
            .resource
            .quota_usd,
        "1.00000000"
    );
    let (_, restored_api) = request(
        &app,
        "GET",
        &format!("/client-keys/{}", old.resource.id),
        Value::Null,
    )
    .await;
    assert_eq!(restored_api["config_present"], true);
    s.delete_key(old.resource.id, NOW).await.unwrap();
    s.upsert_config_keys(vec![("legacy-secret".into(), None)], NOW)
        .await
        .unwrap();
    let (_, revoked_api) = request(
        &app,
        "GET",
        &format!("/client-keys/{}", old.resource.id),
        Value::Null,
    )
    .await;
    assert_eq!(revoked_api["status"], "disabled");
    assert_eq!(revoked_api["revoked"], true);
    assert_eq!(revoked_api["config_present"], true);
    assert_eq!(revoked_api["policy_managed"], true);
    assert!(matches!(
        s.authenticate("legacy-secret", NOW, false).await,
        Err(StoreError::Disabled)
    ));
    assert!(s
        .authenticate("legacy-secret", NOW, true)
        .await
        .unwrap()
        .is_none());
    assert!(matches!(
        s.create_key(
            KeyCreate {
                name: "bypass".into(),
                key: Some("legacy-secret".into()),
                ..Default::default()
            },
            NOW
        )
        .await,
        Err(StoreError::Conflict(_))
    ));
    assert!(s.authentication_required().await.unwrap());
    s.shutdown().await.unwrap();
}
 

#[tokio::test]
async fn extension_validation_pagination_nullable_patch_and_self_usage_candidates() {
    let (_dir, s, _scheduler, app) = setup().await;
    for body in [
        json!({"name":"x","provider_ids":["p1","p1"]}),
        json!({"name":"x","provider_ids":["missing"]}),
        json!({"name":"x","unknown":true}),
    ] {
        let (status, error) = request(&app, "POST", "/provider-groups", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"]["code"], "invalid_request");
    }
    let (_, one) = request(&app, "POST", "/provider-groups", json!({"name":"one"})).await;
    request(&app, "POST", "/provider-groups", json!({"name":"two"})).await;
    let (_, page) = request(&app, "GET", "/provider-groups?limit=1", Value::Null).await;
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    assert_eq!(page["next_cursor"], one["id"]);
    let (_, last) = request(
        &app,
        "GET",
        &format!("/provider-groups?limit=1&after={}", one["id"]),
        Value::Null,
    )
    .await;
    assert!(last["next_cursor"].is_null());
    assert_eq!(
        request(&app, "GET", "/provider-groups?after=0", Value::Null)
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (_, key) = request(
        &app,
        "POST",
        "/client-keys",
        json!({"name":"key","provider_group_id":one["id"],"expires_at":"2020-01-01T00:00:00Z"}),
    )
    .await;
    let id = key["id"].as_i64().unwrap();
    let secret = key["key"].as_str().unwrap();
    for field in ["quota_usd", "limit_5h_usd", "limit_1d_usd", "limit_7d_usd"] {
        let (status, _) = request(
            &app,
            "PATCH",
            &format!("/client-keys/{id}"),
            json!({(field):null}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (_, patched) = request(
        &app,
        "PATCH",
        &format!("/client-keys/{id}"),
        json!({"expires_at":null,"provider_group_id":null,"status":"disabled"}),
    )
    .await;
    assert!(patched["provider_group_id"].is_null());
    assert!(patched["expires_at"].is_null());
    assert!(patched.get("key").is_none());
    for authorization in [format!("BeArEr {secret}"), format!("Bearer   {secret}  ")] {
        let response = extensions::self_usage_routes(s.clone())
            .oneshot(
                Request::builder()
                    .uri("/v1/usage")
                    .header("authorization", authorization)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    let public = extensions::self_usage_routes(s.clone());
    let response = public
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/usage")
                .header("authorization", "Bearer wrong")
                .header("x-goog-api-key", secret)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = public
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/usage?key={secret}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    s.delete_key(id, NOW).await.unwrap();
    let response = public
        .oneshot(
            Request::builder()
                .uri(format!("/v1/usage?auth_token={secret}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn prices_crud_exact_tier_fallback_unknown_fields_and_revision_fencing() {
    let (_dir, s, _scheduler, app) = setup().await;
    let price = json!({"provider_id":"p1","upstream_model":"m","service_tier":"*","operation":"generate","mode":"reported","reported_field":"cost"});
    let (status, wildcard) = request(&app, "POST", "/prices", price.clone()).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(wildcard["active"], true);
    let wildcard = wildcard["id"].as_i64().unwrap();
    let (_, wildcard_list) = request(&app, "GET", "/prices", Value::Null).await;
    assert_eq!(wildcard_list["items"][0]["active"], true);
    let mut exact = price.clone();
    exact["service_tier"] = json!("priority");
    let (_, resource) = request(&app, "POST", "/prices", exact.clone()).await;
    let exact_id = resource["id"].as_i64().unwrap();
    assert_eq!(resource["active"], true);
    let (_, exact_get) = request(&app, "GET", &format!("/prices/{exact_id}"), Value::Null).await;
    assert_eq!(exact_get["active"], true);
    let book = s.price_book().await.unwrap();
    assert_eq!(
        book.find("p1", "m", "priority", "generate").unwrap().id,
        exact_id
    );
    assert_eq!(
        book.find("p1", "m", "standard", "generate").unwrap().id,
        wildcard
    );
    let key = s
        .create_key(
            KeyCreate {
                name: "finite".into(),
                quota_usd: Some("1".into()),
                ..Default::default()
            },
            NOW,
        )
        .await
        .unwrap()
        .resource
        .id;
    let admission = s
        .admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: key,
            now: NOW,
        })
        .await
        .unwrap();
    let mut start = AttemptStart {
        attempt_id: Uuid::new_v4(),
        admission,
        credential_id: "c1".into(),
        provider: "p1".into(),
        model: "m".into(),
        requested_model: "m".into(),
        service_tier: "priority".into(),
        operation: "generate".into(),
        pricing_revision: Some((wildcard, 1)),
        now: NOW,
    };
    assert!(matches!(
        s.start_attempt_with_prices(start.clone(), book.clone())
            .await,
        Err(StoreError::PolicyChanged)
    ));
    start.pricing_revision = Some((exact_id, 1));
    assert_eq!(
        request(&app, "PUT", &format!("/prices/{exact_id}"), exact.clone())
            .await
            .0,
        StatusCode::OK
    );
    let (_, replaced) = request(&app, "GET", &format!("/prices/{exact_id}"), Value::Null).await;
    assert_eq!(replaced["active"], true);
    assert!(matches!(
        s.start_attempt_with_prices(start, book).await,
        Err(StoreError::PolicyChanged)
    ));
    let mut invalid = exact;
    invalid["unknown"] = json!(true);
    assert_eq!(
        request(&app, "POST", "/prices", invalid).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        request(&app, "DELETE", &format!("/prices/{wildcard}"), Value::Null)
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    let (_, retired) = request(&app, "GET", &format!("/prices/{wildcard}"), Value::Null).await;
    assert_eq!(retired["active"], false);
    let (_, all_prices) = request(&app, "GET", "/prices", Value::Null).await;
    assert_eq!(all_prices["items"][0]["active"], false);
    assert_eq!(
        request(&app, "POST", "/prices", price).await.0,
        StatusCode::CREATED
    );
    s.shutdown().await.unwrap();
}
