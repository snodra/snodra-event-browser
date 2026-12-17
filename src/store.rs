//! The event store the browser reads, chosen by `SNODRA_EVENT_STORE` (the browser is built on
//! the library's event-store add-ons and reads each of them). Only this module knows the
//! add-ons and their settings; everything else sees an [`EventBrowser`].
//!
//! - `kafka` (the default): the Kafka add-on's browser alone ([`KafkaBrowser::open`]: no
//!   producer), with the add-on's own settings as [`KafkaConfig::from_vars`] reads them:
//!   `SNODRA_KAFKA_BOOTSTRAP_SERVERS` (default `broker:19092`; the old `SNODRA_KAFKA_BOOTSTRAP`
//!   is refused naming it) and any librdkafka property for every client as
//!   `SNODRA_KAFKA_PROPERTY_<NAME>`, the name in capitals with `_` for `.` and `__`
//!   for `_` (`SNODRA_KAFKA_PROPERTY_SECURITY_PROTOCOL=SASL_PLAINTEXT` sets
//!   `security.protocol`). The add-on refuses the properties it fixes itself (`group.id`, ...).
//! - `rabbitmq-streams`: the RabbitMQ Streams add-on's browser alone ([`RabbitBrowser::open`]:
//!   no publisher), with the add-on's own settings as [`RabbitConfig::from_vars`] reads them:
//!   `SNODRA_RABBITMQ_HOSTS` (default `rabbitmq`), `SNODRA_RABBITMQ_PORT`, `_VIRTUAL_HOST`,
//!   `_USERNAME`, `_PASSWORD` (or `_PASSWORD_FILE`), `_TLS` with `_TLS_CA_FILE`,
//!   `_LOAD_BALANCER`, `_MANAGEMENT_URL` with its credentials (the lag view lists the live
//!   readers only through it) and `_KNOWN_SUBSCRIPTIONS` (subscriptions the lag view always
//!   lists). The browser's bounds are set on the same configuration.

use std::collections::BTreeMap;
use std::sync::Arc;

use snodra_messaging::event_store::browse::{BrowseSettings, EventBrowser};
use snodra_messaging_kafka::{KafkaBrowser, KafkaConfig};
use snodra_messaging_rabbitmq::{RabbitBrowser, RabbitConfig};

/// The event stores this browser reads (`SNODRA_EVENT_STORE`).
pub const KNOWN: [&str; 2] = [
    snodra_messaging_kafka::NAME,
    snodra_messaging_rabbitmq::NAME,
];

/// The Kafka bootstrap servers' shared variable (`SNODRA_KAFKA_BOOTSTRAP_SERVERS`).
const BOOTSTRAP_SERVERS_VAR: &str = "SNODRA_KAFKA_BOOTSTRAP_SERVERS";
/// The old Kafka bootstrap variable, refused naming the shared one.
const OLD_BOOTSTRAP_VAR: &str = "SNODRA_KAFKA_BOOTSTRAP";
/// The bootstrap servers when `SNODRA_KAFKA_BOOTSTRAP_SERVERS` is unset.
const DEFAULT_BOOTSTRAP_SERVERS: &str = "broker:19092";

/// The event store chosen and its connection. Its `Debug` never prints a property's value (a
/// password, for example): the add-on's configuration shows the names only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreSettings {
    Kafka(KafkaConfig),
    RabbitmqStreams(RabbitConfig),
}

impl StoreSettings {
    /// `SNODRA_EVENT_STORE` and its add-on's settings, of the variables `vars`; `get` gives one
    /// trimmed, `None` when unset or blank.
    pub(crate) fn from_vars(
        vars: &BTreeMap<String, String>,
        get: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let name = get("SNODRA_EVENT_STORE").unwrap_or_else(|| KNOWN[0].to_string());
        match name.as_str() {
            snodra_messaging_kafka::NAME => {
                if get(OLD_BOOTSTRAP_VAR).is_some() {
                    return Err(format!(
                        "{OLD_BOOTSTRAP_VAR} is no longer read, use {BOOTSTRAP_SERVERS_VAR}"
                    ));
                }
                // The library the browser is built against still reads the old variable name:
                // translate the shared name onto it, with the suite's default.
                let mut vars = vars.clone();
                vars.remove(OLD_BOOTSTRAP_VAR);
                vars.remove(BOOTSTRAP_SERVERS_VAR);
                vars.insert(
                    OLD_BOOTSTRAP_VAR.to_string(),
                    get(BOOTSTRAP_SERVERS_VAR)
                        .unwrap_or_else(|| DEFAULT_BOOTSTRAP_SERVERS.to_string()),
                );
                Ok(StoreSettings::Kafka(KafkaConfig::from_vars(vars)))
            }
            snodra_messaging_rabbitmq::NAME => Ok(StoreSettings::RabbitmqStreams(
                RabbitConfig::from_vars(vars.iter().map(|(k, v)| (k.clone(), v.clone())))
                    .map_err(|e| e.to_string())?,
            )),
            other => Err(format!(
                "SNODRA_EVENT_STORE={} is not an event store this browser reads; known: {}",
                snodra_messaging::event_store::browse::quoted(other),
                KNOWN.join(", ")
            )),
        }
    }

    /// The name of the event store (`SNODRA_EVENT_STORE`).
    pub fn name(&self) -> &'static str {
        match self {
            StoreSettings::Kafka(_) => snodra_messaging_kafka::NAME,
            StoreSettings::RabbitmqStreams(_) => snodra_messaging_rabbitmq::NAME,
        }
    }

    /// The event store's browser under `browse`. Connects nothing yet; a setting the add-on
    /// refuses is an error naming it.
    pub fn open(&self, browse: BrowseSettings) -> Result<Arc<dyn EventBrowser>, String> {
        match self {
            StoreSettings::Kafka(config) => {
                let browser = KafkaBrowser::open(&config.clone().browse(browse))
                    .map_err(|e| e.to_string())?;
                Ok(Arc::new(browser))
            }
            StoreSettings::RabbitmqStreams(config) => {
                let browser = RabbitBrowser::open(&config.clone().browse(browse))
                    .map_err(|e| e.to_string())?;
                Ok(Arc::new(browser))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(vars: &[(&str, &str)]) -> Result<StoreSettings, String> {
        let vars: BTreeMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let get = |name: &str| vars.get(name).cloned().filter(|v| !v.trim().is_empty());
        StoreSettings::from_vars(&vars, &get)
    }

    fn kafka(settings: &StoreSettings) -> &KafkaConfig {
        match settings {
            StoreSettings::Kafka(config) => config,
            other => panic!("not a Kafka store: {other:?}"),
        }
    }

    fn properties(settings: &StoreSettings) -> Vec<(&str, &str)> {
        let mut all: Vec<(&str, &str)> = kafka(settings)
            .properties
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        all.sort_unstable();
        all
    }

    #[test]
    fn kafka_is_the_default_with_the_shared_default_servers() {
        let s = store(&[]).unwrap();
        assert_eq!(s.name(), "kafka");
        assert_eq!(kafka(&s).bootstrap_servers, "broker:19092");
        let s = store(&[
            ("SNODRA_EVENT_STORE", "kafka"),
            ("SNODRA_KAFKA_BOOTSTRAP_SERVERS", "k1:9092,k2:9092"),
        ])
        .unwrap();
        assert_eq!(kafka(&s).bootstrap_servers, "k1:9092,k2:9092");
        // Blank is unset: the default applies.
        let s = store(&[("SNODRA_KAFKA_BOOTSTRAP_SERVERS", " ")]).unwrap();
        assert_eq!(kafka(&s).bootstrap_servers, "broker:19092");
    }

    #[test]
    fn the_old_bootstrap_variable_is_refused_naming_its_replacement() {
        for vars in [
            vec![("SNODRA_KAFKA_BOOTSTRAP", "k1:9092")],
            vec![
                ("SNODRA_KAFKA_BOOTSTRAP", "k1:9092"),
                ("SNODRA_KAFKA_BOOTSTRAP_SERVERS", "k1:9092"),
            ],
        ] {
            let err = store(&vars).unwrap_err();
            assert!(
                err.contains(
                    "SNODRA_KAFKA_BOOTSTRAP is no longer read, use SNODRA_KAFKA_BOOTSTRAP_SERVERS"
                ),
                "{err}"
            );
        }
        // Blank is unset: the old name is only refused when set.
        let s = store(&[("SNODRA_KAFKA_BOOTSTRAP", " ")]).unwrap();
        assert_eq!(kafka(&s).bootstrap_servers, "broker:19092");
    }

    #[test]
    fn rabbitmq_streams_is_a_known_store() {
        let settings = store(&[
            ("SNODRA_EVENT_STORE", "rabbitmq-streams"),
            ("SNODRA_RABBITMQ_PASSWORD", "a-test-password"),
        ])
        .unwrap();
        assert_eq!(settings.name(), "rabbitmq-streams");
        assert!(!format!("{settings:?}").contains("a-test-password"));
        assert!(settings.open(BrowseSettings::default()).is_ok());
        let err = store(&[
            ("SNODRA_EVENT_STORE", "rabbitmq-streams"),
            ("SNODRA_RABBITMQ_PORT", "not-a-port"),
        ])
        .unwrap_err();
        assert!(err.contains("SNODRA_RABBITMQ_PORT"), "{err}");
    }

    #[test]
    fn an_unknown_store_is_refused_naming_the_known_ones() {
        let err = store(&[("SNODRA_EVENT_STORE", "unknown")]).unwrap_err();
        assert_eq!(
            err,
            "SNODRA_EVENT_STORE=\"unknown\" is not an event store this browser reads; known: kafka, rabbitmq-streams"
        );
        let long = "x".repeat(500);
        let err = store(&[("SNODRA_EVENT_STORE", &long)]).unwrap_err();
        assert!(err.len() < 200, "the value is cut: {err}");
    }

    #[test]
    fn property_variables_become_the_add_ons_properties() {
        let s = store(&[
            ("SNODRA_KAFKA_PROPERTY_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            ("SNODRA_KAFKA_PROPERTY_SASL_MECHANISMS", "PLAIN"),
            ("SNODRA_KAFKA_PROPERTIES", "not a property"),
        ])
        .unwrap();
        assert_eq!(
            properties(&s),
            [
                ("sasl.mechanisms", "PLAIN"),
                ("security.protocol", "SASL_PLAINTEXT"),
            ]
        );
    }

    #[test]
    fn property_variables_are_read_as_the_add_on_reads_them() {
        // The add-on's own reading (KafkaConfig::from_vars): `__` is a literal `_`.
        let s = store(&[("SNODRA_KAFKA_PROPERTY_LOG__LEVEL", "6")]).unwrap();
        assert_eq!(properties(&s), [("log_level", "6")]);
    }

    #[test]
    fn the_add_on_checks_its_settings_when_the_store_opens() {
        let ok = store(&[
            ("SNODRA_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1"),
            ("SNODRA_KAFKA_PROPERTY_SECURITY_PROTOCOL", "plaintext"),
        ])
        .unwrap();
        assert!(ok.open(BrowseSettings::default()).is_ok());
        let fixed = store(&[("SNODRA_KAFKA_PROPERTY_GROUP_ID", "mine")]).unwrap();
        let err = fixed.open(BrowseSettings::default()).err().unwrap();
        assert!(err.contains("group.id"), "{err}");
        let bad = BrowseSettings {
            sources: Vec::new(),
            ..BrowseSettings::default()
        };
        assert!(ok.open(bad).is_err(), "the browse settings are checked too");
        let secret = store(&[("SNODRA_KAFKA_PROPERTY_SASL_PASSWORD", "hunter2")]).unwrap();
        assert!(!format!("{secret:?}").contains("hunter2"));
    }
}
