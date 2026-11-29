//! The browser on a hub whose schema catalogue is on (hub 0.8.0 and later): it registers as
//! `snodra-event-browser` with a contract for each of its five query types, and the hub's
//! `Catalog.List` shows them with the documents the library generates, so the hub accepts the
//! registration instead of refusing it for the missing contracts. Needs Docker for the hub.

mod common;
mod hub_container;

use std::time::{Duration, Instant};

use common::Double;
use hub_container::hub;
use snodra_event_browser::{Browsers, SERVICE, Settings};
use snodra_messaging::event_store::browse::{
    GetRequest, LagRequest, SearchRequest, SourcesRequest, TailRequest,
};
use snodra_messaging::proto::catalog_client::CatalogClient;
use snodra_messaging::proto::{CatalogEntry, ContractKind, ListCatalogRequest};
use snodra_messaging::schema::{self, canonical};
use tokio::sync::oneshot;

async fn catalogue(grpc: std::net::SocketAddr) -> Vec<CatalogEntry> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{grpc}"))
        .unwrap()
        .connect()
        .await
        .expect("the hub's Catalog service");
    CatalogClient::new(channel)
        .list(ListCatalogRequest {})
        .await
        .expect("Catalog.List")
        .into_inner()
        .entries
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("a UTF-8 schema")
}

#[tokio::test]
async fn catalog_list_shows_the_five_query_contracts_of_the_browser() {
    let hub = hub().await;
    let double = Double::new(2);
    let mut settings = Settings::from_vars(&Default::default()).unwrap();
    settings.health_listen = None;
    settings.lag_interval = None;
    let browsers = Browsers {
        calls: double.browser(),
        lag: None,
    };
    let config = snodra_messaging::Config::new(SERVICE, &format!("static://{}", hub.grpc));
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(snodra_event_browser::serve(
        config,
        settings,
        browsers,
        async {
            let _ = stopped.await;
        },
    ));

    // The hub accepted the registration: the browser is installed (a catalogue-on hub refuses a
    // `Register` that lacks a contract for any of its five types).
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let version: serde_json::Value =
            reqwest::get(format!("http://{}/api/v1/version", hub.http))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
        if version["eventBrowser"]["installed"] == true {
            break;
        }
        assert!(Instant::now() < deadline, "the browser never registered");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let entries: Vec<CatalogEntry> = catalogue(hub.grpc)
        .await
        .into_iter()
        .filter(|e| e.r#type.starts_with("snodra.events."))
        .collect();
    let types: Vec<&str> = entries.iter().map(|e| e.r#type.as_str()).collect();
    assert_eq!(
        types,
        [
            "snodra.events.Get",
            "snodra.events.Lag",
            "snodra.events.Search",
            "snodra.events.Sources",
            "snodra.events.Tail"
        ],
        "the five query types, each with its contract"
    );
    for entry in &entries {
        assert_eq!(entry.kind, ContractKind::Query as i32, "{}", entry.r#type);
        assert_eq!((entry.payload_version, entry.response_version), (1, 1));
        assert_eq!(entry.services, [SERVICE], "{}", entry.r#type);
    }
    // The documents are the library's own, canonical, as the hub keeps them.
    let canonical_of = |doc: Result<schema::Document, snodra_messaging::MessagingError>| {
        canonical(&doc.unwrap().schema).unwrap()
    };
    let by = |name: &str| entries.iter().find(|e| e.r#type == name).unwrap();
    assert_eq!(
        text(&by("snodra.events.Search").payload_schema),
        canonical_of(schema::payload::<SearchRequest>())
    );
    assert_eq!(
        text(&by("snodra.events.Search").response_schema),
        canonical_of(schema::query_response::<SearchRequest>())
    );
    assert_eq!(
        text(&by("snodra.events.Get").response_schema),
        canonical_of(schema::query_response::<GetRequest>())
    );
    assert_eq!(
        text(&by("snodra.events.Sources").response_schema),
        canonical_of(schema::query_response::<SourcesRequest>())
    );
    assert_eq!(
        text(&by("snodra.events.Lag").response_schema),
        canonical_of(schema::query_response::<LagRequest>())
    );
    assert_eq!(
        text(&by("snodra.events.Tail").response_schema),
        canonical_of(schema::streaming_response::<TailRequest>())
    );

    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(30), task)
        .await
        .expect("the browser stops in time")
        .unwrap()
        .unwrap();
}
