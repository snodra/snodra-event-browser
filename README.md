<p align="center">
  <img alt="Snodra Event Browser mascot" src="docs/assets/brand/svg/snodra-event-browser.svg" width="160">
</p>

<h1 align="center">Snodra Event Browser</h1>

<p align="center">
  The add-on that gives Snodra Server's dashboard a read-only window into the event store: search, records, sources, lag and live tails.
</p>

<p align="center">
  <a href="https://github.com/snodra/snodra-event-browser/actions/workflows/ci.yml"><img alt="ci" src="https://github.com/snodra/snodra-event-browser/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/snodra/snodra-event-browser/releases"><img alt="release" src="https://img.shields.io/github/v/release/snodra/snodra-event-browser"></a>
  <a href="https://hub.docker.com/r/snodra/snodra-event-browser"><img alt="docker" src="https://img.shields.io/docker/v/snodra/snodra-event-browser?label=docker"></a>
  <img alt="Rust" src="https://img.shields.io/badge/Rust-1.99.1-000000?logo=rust&logoColor=white">
  <a href="https://snodra.damoreira.com/docs/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

Snodra Server routes messages and stores nothing, so it cannot answer questions about history. This
service does: it connects to the server like any other Snodra service, registers the reserved query
types `snodra.events.Search`, `Get`, `Sources`, `Lag` and `Tail`, and answers them from the event
store it reads.

The dashboard's Events page appears as soon as one browser is registered, and disappears when it is
gone. The browser only reads; it never writes to the event store.

- **Sources**: every source the event store holds (a Kafka topic, a RabbitMQ Streams super stream), with its
  segments and lag.
- **Search**: newest first across every segment of a source, paged by cursor.
- **Record**: one event with its headers, and its payload when the caller's token allows it.
- **Tail**: a streaming query that follows new records live.
- **One store per browser**: `SNODRA_EVENT_STORE` picks the event store: `kafka` (the default) or
  `rabbitmq-streams`. Several browsers can serve several servers.

## Run it

```sh
docker run --rm \
  -e SNODRA_SERVER_ADDRESS=static://snodra-server:7000 \
  -e SNODRA_KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  snodra/snodra-event-browser:0.4.0
```

A RabbitMQ Streams event store instead of Kafka: the same image, with
`SNODRA_EVENT_STORE=rabbitmq-streams` and the add-on's `SNODRA_RABBITMQ_*` settings
(`SNODRA_RABBITMQ_HOSTS=rabbitmq` for the default broker).

| Setting | What it is |
|---|---|
| `SNODRA_SERVER_ADDRESS` | the server's gRPC target (`static://host:port`, a list, or `dns:///name:port`) |
| `SNODRA_SERVER_TOKEN`, `SNODRA_SERVER_TOKEN_FILE` | credentials for a secured server (the file wins) |
| `SNODRA_SERVER_TLS_ENABLED`, `SNODRA_SERVER_TLS_CA_FILE`, `SNODRA_SERVER_TLS_SERVER_NAME`, `SNODRA_SERVER_TLS_CLIENT_CERT_FILE`, `SNODRA_SERVER_TLS_CLIENT_KEY_FILE` | TLS to the server (the shared core variables; the old names such as `SNODRA_SERVER_TLS` and `SNODRA_SERVER_TLS_CA` are refused at startup, naming their replacements) |
| `SNODRA_SERVER_OAUTH2_TOKEN_URI`, `SNODRA_SERVER_OAUTH2_CLIENT_ID`, `SNODRA_SERVER_OAUTH2_CLIENT_SECRET`, `SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE`, `SNODRA_SERVER_OAUTH2_SCOPE`, `SNODRA_SERVER_OAUTH2_CA_FILE` | OAuth2 client credentials for the server |
| `SNODRA_EVENT_STORE` | the store it reads: `kafka` (the default) or `rabbitmq-streams` |
| `SNODRA_KAFKA_BOOTSTRAP_SERVERS` | the Kafka event store's bootstrap (`broker:19092` by default; the old `SNODRA_KAFKA_BOOTSTRAP` is refused, naming this one) |
| `SNODRA_RABBITMQ_*` | the RabbitMQ Streams add-on's settings: `_HOSTS`, `_PORT`, `_VIRTUAL_HOST`, `_USERNAME`, `_PASSWORD` (`_PASSWORD_FILE`), `_TLS` with `_TLS_CA_FILE`, `_LOAD_BALANCER`, `_MANAGEMENT_URL` with its credentials (the lag view needs it to list live readers) and `_KNOWN_SUBSCRIPTIONS` |
| `SNODRA_EVENT_BROWSER_*` | sources, page size, tail buffering, retention |
| `SNODRA_OTLP_ENDPOINT` | traces and metrics (`snodra_event_browser_*`) |

The browser declares a contract for each of its five queries, so it registers on a hub with its schema catalogue on
(the default of Snodra Server 0.7.0 and later). Version 0.3.3 and earlier declare none and need the hub's
`SNODRA_SERVER_CATALOG=off`.

While its event store does not answer, the browser still starts and serves the sources it knows; an
Events route answers only while a browser is registered on that server.

## Documentation

The routes, the bounds and the payload rules: **<https://snodra.damoreira.com/docs/server/event-browser/>** and
<https://snodra.damoreira.com/docs/tools/event-browser/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

Versions are cut by CI from the commit types. Nobody pushes a tag. When the checks pass on a push to
`main`, the subjects since the last `v*` tag decide. Any `feat` is the next minor. Otherwise any `fix`
or `perf` is the next patch. Anything else (`docs`, `test`, `chore`, `ci`, `refactor`, `build`,
`style`) releases nothing.

Before anything is tagged, CI builds the new version as the release will: every binary
target and the amd64 image (the arm64 image is first built by the release, before it pushes anything). Then it commits `release: X.Y.Z` (the version in `Cargo.toml`, `Cargo.lock` and
this README) and tags `vX.Y.Z`. The release workflow builds the binaries again from the tag. Once all of
them are built, it pushes the image `snodra/snodra-event-browser:X.Y.Z` and checks that the image
reports that version. The GitHub release comes last, with the binaries attached. Pull before you push:
`main` then carries that commit.

- Below 1.0.0, any `type!:` subject and any line starting `BREAKING CHANGE:` in a message count as a
  minor, never a major. 1.0.0 is declared by hand.
- A revert (`Revert "feat: ..."`, `revert:`) is not a release reason. The reverted change stays in the
  last published version until the next `feat`, `fix` or `perf`.
- Only tags shaped `vN.N.N` count. The highest one reachable from `main` is the last release.
- `scripts/next-version.sh` holds the rule. `for t in scripts/*.test.sh; do sh "$t"; done` tests it.

If a release fails halfway (the tag exists, some artifacts do not), use **Re-run failed jobs** on that
run. Or run the `release` workflow by hand with the existing tag. Both repeat only what is safe to
repeat: the image tags are pushed again (a new digest for the same version), and the GitHub release is
edited, not duplicated. **Re-run all jobs** on a run that released does nothing, because `main` has
moved to its release commit. If the failure needs a change to the code, that version is never
finished: the next `fix` releases the next patch.

The end-to-end tests run against the hub image pinned in `.github/workflows/ci.yml` (Snodra Server 0.8.0 or
later: its schema catalogue is on, and the browser declares a contract for each of its five queries). They take the
image by name from `SNODRA_SERVER_IMAGE`, for example `SNODRA_SERVER_IMAGE=snodra/snodra-server:0.8.0 cargo test
--all-features -- --test-threads=1`; nothing is tagged locally. The repository variable `SNODRA_SERVER_VERSION`, when
set, overrides the pin.

## License

[Apache-2.0](LICENSE) © 2026 Guilherme D'Amoreira.
