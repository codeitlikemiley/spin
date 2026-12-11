# Spin Feature Benchmarks (Rust / Native Axum vs Stock Spin vs Fast Spin)

Reproducible before/after benchmark suite covering Spin's core capabilities:
- **Variables** (`GET /variables`)
- **Key-Value** (`GET /kv`)
- **SQLite** (`GET /sqlite`)
- **PostgreSQL** (`GET /pg`)
- **MySQL** (`GET /mysql`)
- **Outbound Redis** (`GET /redis`)
- **Outbound HTTP** (`GET /outbound-http`)

## Run

```bash
./benchmarks/features-rust/run.sh
```

Requires Docker (for Postgres 16, MySQL 8.4, Redis 7), `oha`, and `cargo build --release --bin spin`.

## Phase 0 Unoptimized Baseline (on `main` `cee48899`)

4 server vCPUs (`0-3`) vs 4 load-gen vCPUs (`4-7`), `oha -z 5s -c 64`, 100% HTTP 200:

| Feature / Route | Native Rust (`axum`) | Stock Spin (`SPIN_DISABLE_FAST_HTTP=1`) | Fast Spin (Current `main`, Unoptimized) | Gap vs Axum |
|---|---:|---:|---:|---:|
| **Variables** (`GET /variables`) | 303.2k req/s *(p50: 0.18ms)* | 10.9k req/s *(p99: 42.8ms)* | 12.5k req/s *(fallback)* | 24.3x slower |
| **Key-Value** (`GET /kv`) | 74.7k req/s *(p50: 0.82ms)* | 11.7k req/s *(p99: 42.5ms)* | 10.8k req/s *(fallback)* | 6.9x slower |
| **SQLite** (`GET /sqlite`) | 41.7k req/s *(p50: 1.51ms)* | 1.7k req/s *(p50: 41.0ms)* | **14.6k req/s** *(p50: 3.93ms, 8.5x Stock)* | 2.9x slower |
| **PostgreSQL** (`GET /pg`) | 26.7k req/s *(p50: 2.29ms)* | 1.85k req/s *(p50: 42.0ms)* | 1.92k req/s *(fallback)* | 13.9x slower |
| **MySQL** (`GET /mysql`) | 19.8k req/s *(p50: 2.95ms)* | 35 req/s *(p99: 84.0ms)* | 244 req/s *(fallback, no pooling)* | **81x–560x slower** |
| **Outbound Redis** (`GET /redis`) | 122.2k req/s *(p50: 0.45ms)* | 1.58k req/s *(p50: 42.0ms)* | 1.66k req/s *(fallback, no pooling)* | 73.5x slower |
| **Outbound HTTP** (`GET /outbound-http`) | 85.1k req/s *(p50: 0.70ms)* | 1.70k req/s *(p50: 41.1ms)* | 1.70k req/s *(fallback)* | 50.1x slower |
