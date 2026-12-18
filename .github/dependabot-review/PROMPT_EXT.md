<!-- markdownlint-disable-file MD041 -->
<!-- Appended to PROMPT.md under "## Repository extension (supplied)". -->

## Critical paths in this repo

kubert is a library used by the Linkerd control plane. This fork is not
published to crates.io: releases are git tags (see `RELEASE.md`), and linkerd2
depends on it as a git dependency in its root `Cargo.toml`. A dependency whose
types appear in kubert's public API is part of kubert's API: a breaking update
to it is a breaking change for every crate that depends on kubert, even when
this repository builds and tests cleanly.

- **Kubernetes client.** `kube`, `kube-client`, `kube-core`, `kube-runtime`,
  and `k8s-openapi` are pinned in the root `Cargo.toml` workspace dependencies
  and must move together (Dependabot groups them). `kubert/src/client.rs`
  re-exports all of `kube_client`, and `kubert/src/runtime.rs` re-exports
  `kube_client::Api` and the reflector `Store`. The `client`, `runtime`,
  `lease`, and `index` features are built on them.
- **TLS.** `tokio-rustls` (re-exported as `kubert::rustls` in
  `kubert/src/lib.rs`), `rustls-pki-types`, the `kube-client` `rustls-tls` and
  `aws-lc-rs` features, and `aws-lc-rs`. They secure the admin and HTTPS
  servers (`kubert/src/server`) and the Kubernetes API client.
- **HTTP stack.** `hyper`, `hyper-util`, `tower`, and `tower-http` serve the
  admin and webhook servers and wrap the client (`kubert/src/client.rs`
  re-exports `tower::Service` and `Layer`).
- **Runtime.** `tokio` and `tokio-util` underpin every feature;
  `kubert-prometheus-tokio` builds with `tokio_unstable` and `tokio-metrics`.
- **Metrics.** `prometheus-client` types are used by `kubert-prometheus-process`
  and `kubert-prometheus-tokio` and by kubert's `prometheus-client` feature;
  a breaking change surfaces in all three crates.
- **Shutdown and logging.** `drain` (`kubert::shutdown` re-exports
  `drain::Watch`) and `tracing-subscriber` (`LogInitError` is its
  `TryInitError`) are part of the public API.
- **Minimum Rust version.** Every crate declares `rust-version = "1.88"` and CI
  tests on 1.88. A dependency that raises its MSRV above 1.88 is `breaking`
  for kubert's consumers. Report it as yellow with the new MSRV.
- **Build toolchain.** `linkerd/dev` (the `ghcr.io/linkerd/dev` image and the
  `linkerd/dev/actions/*` actions) supplies the Rust toolchain, `just`, `k3d`,
  and `cargo-deny` that CI uses. Its image tag is also pinned in
  `.github/workflows/pr.yml`, `examples/Dockerfile`, and
  `.devcontainer/devcontainer.json`. Flag an update that changes the tag in
  only some of them.
