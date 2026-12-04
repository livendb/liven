# Server TLS provider options (analysis only — no change yet)

The `server` feature currently enables `tls` (`tokio-rustls`, `rustls-pemfile`,
`x509-parser`). Rustls' default crypto provider on this dependency graph is
`aws-lc-rs`, which builds `aws-lc-sys` (C/assembly). That is the only C
dependency on the server path; the `crypto` and `pqc` features do not use it.

## Options

| option | pure Rust | audit / maturity | FIPS | operational cost |
|---|---|---|---|---|
| **aws-lc-rs** (current) | no (`aws-lc-sys`, CMake/Ninja) | well maintained, AWS-backed; not a formal third-party audit of this integration | yes | needs a C toolchain in CI/images; larger binary |
| **ring** | no (C/asm) | long-established, widely deployed | no | C toolchain; simpler build than aws-lc |
| **rustls + pure-Rust provider** (e.g. `rustls-rustcrypto`) | yes | **immature/unaudited** as of this writing; availability and API stability must be verified before adopting | no | removes the C toolchain; performance and algorithm coverage must be benchmarked |
| **TLS terminated externally** (reverse proxy / LB / service mesh) | n/a | depends on the proxy | depends | server binds loopback; simplest boundary; requires deployment discipline and a health/port config |

## Recommendation

1. Keep the current provider for now; the server already ships with it and the
   PQC/crypto path is independent.
2. Prefer **external termination** for deployments that require a pure-Rust
   LivenDB binary: bind the DB port to loopback and put a vetted proxy in front.
   Document this as the supported pure-Rust deployment.
3. Revisit **rustls + pure-Rust provider** only after verifying crate
   availability, maintenance, `cargo vet` status, and running the TLS test
   matrix. Do not switch silently.

Changing the provider is a build/deployment change, not an on-disk or wire
format change.
