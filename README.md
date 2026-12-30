# 🎟️ Ticketing Distribuido — Motor de Ventas y Molinetes en Rust

> Sistema distribuido y tolerante a fallos para venta masiva de entradas y validación en molinetes en tiempo real. Construido en Rust `stable` con concurrencia híbrida (*lock-free* + actores + Tokio), WAL shardeado con *group commit* y replicación por quórum de mayoría.

[![Rust](https://img.shields.io/badge/Rust-stable-000000?logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![Tokio](https://img.shields.io/badge/Async-Tokio-blue)](https://tokio.rs/)
[![Zero Unsafe](https://img.shields.io/badge/unsafe-0%20blocks-brightgreen)](#-stack-y-estándares-de-calidad)
[![CI](https://github.com/Ellukemati/Ticketing-Distribuido-Rust/actions/workflows/ci.yml/badge.svg)](https://github.com/Ellukemati/Ticketing-Distribuido-Rust/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## 📌 ¿Qué es esto?

Backend distribuido de alta concurrencia para la venta de entradas de eventos masivos y el control de ingreso por molinetes, garantizando **cero sobreventa**, **cero reingresos duplicados** y recuperación automática ante fallos de procesos o red.

Desarrollado como proyecto de **Programación Concurrente (FIUBA, 2do cuatrimestre 2026)** con foco en ingeniería guiada por evidencia: cada decisión arquitectónica (protocolo, modelo de concurrencia, analytics, persistencia y replicación) fue validada mediante prototipos comparables, pruebas diferenciales y benchmarks reproducibles.

### Funcionalidades y garantías principales

- 🏎️ **Motor híbrido (`MotorDesacoplado`):** separa asientos (`Mutex<Evento>` acotado a reservas activas) de molinetes (`RegistroTickets` 100 % *lock-free* con atómicos), alcanzando **29,70 M ops/s** con 64 hilos.
- 💾 **Persistencia crash-safe sin locks en I/O:** *Write-Ahead Log* shardeado por evento gestionado por el actor `EscritorWal` con *group commit* FIFO y recuperación en streaming tolerante a `kill -9`.
- 🧩 **Cluster shardeado con quórum y failover:** particionamiento determinístico por evento ($R = 3$ por defecto), replicación ordenada con *batching* (`SyncWalLote`), *fencing* por época, *catch-up* histórico y elección en anillo **Chang-Roberts** con mayoría estricta anti-*split-brain*.
- 💳 **Compra en dos fases con TTL:** reserva tentativa que suelta todo lock antes del cobro externo idempotente (`mock_pagos`), con barrera de promoción y reconciliación de compras huérfanas tras un failover.
- 📊 **Analytics en vivo sin degradar ventas:** `CacheAnalytics` (*single-flight* perezosa) + lecturas en followers + *scatter-gather* entre shards.
- 📧 **Operación integral por CLI:** notificaciones de mail asíncronas con cola y *backoff* (`mock_mail`), reportes impositivos batch en CSV/JSON (`reporte_batch`) y generador de ráfagas concurrentes (`cliente_carga`).

---

## 🏗️ Arquitectura

Cada servicio corre en su **propio proceso independiente por CLI** comunicándose por **TCP (NDJSON)** y archivos de texto (`.ini`, `.jsonl`, `.csv`):

```mermaid
flowchart LR
    C["Clientes / Molinetes / Analytics"] <-->|"TCP NDJSON\n(Redirección NoSoyLider)"| L["Líder del Shard\n(Tokio + MotorConWal)"]
    L <-->|"SyncWalLote (Quórum R/2+1)\nHeartbeats + Chang-Roberts"| F["Réplicas del Shard\n(Lecturas + Scatter-Gather)"]
    L <-->|"TCP NDJSON\n(2 fases, sin locks)"| P["mock_pagos\n(Idempotente)"]
    L -->|"Cola async\n(retries + backoff)"| M["mock_mail"]
    L -.->|"EscritorWal (group commit)"| D[("Disco local\n(WAL shardeado)")]
    D -.-> B["reporte_batch\n(CSV / JSON)"]
```

### Modelos de concurrencia elegidos por capa

| Capa | Modelo / Primitiva | Por qué se eligió |
| :--- | :--- | :--- |
| **Red de clientes** | `Tokio` (`async` TCP + `spawn_blocking`) | Maneja miles de conexiones concurrentes con timeouts y apagado ordenado |
| **Asientos y reservas** | `Mutex<Evento>` por evento | Operaciones en nanosegundos sin overhead de canales; solo guarda reservas activas |
| **Molinetes** | `RegistroTickets` *lock-free* (`AtomicU8`/`AtomicU64`) | Desacopla totalmente los ingresos en estadio de la contención por compras |
| **Analytics y cartelera** | `CacheAnalytics` *single-flight* + *scatter-gather* | Evita inanición de vendedores ante consultas masivas |
| **WAL y replicación** | Actor `EscritorWal` + 1 worker TCP por par | Cero locks durante disco/red; *group commit* y `SyncWalLote` en 1 RTT |
| **Plano de control** | Actor `NodoControl` en anillo (Chang-Roberts) | Membresía dinámica `(ronda, vivos)` sin memoria compartida |

---

## 📈 Benchmarks Destacados

Resumen de los experimentos reproducibles documentados en [`docs/experimentos/`](docs/experimentos/):

| Experimento | Escenario | Resultado clave | Conclusión |
| :--- | :--- | :--- | :--- |
| **Concurrencia** *(390 corridas, 64 hilos)* | 1 evento caliente (E1) | **`MotorDesacoplado`: 3,43 M ops/s** (p50 `0,44 µs`) vs. `Mutex` 2,18 M / `MPSC` 579 k | −43 % context switches, −34 % CPU/op |
| **Concurrencia** *(390 corridas, 64 hilos)* | 50 eventos repartidos (E2) | **`MotorDesacoplado`: 29,70 M ops/s** (p99 `1,10 µs`) vs. `Mutex` 22,74 M / `MPSC` 769 k | +30,6 % vs. Mutex, 38,6× vs. actores |
| **Analytics vs. ventas** *(50k asientos, 40k vendidas)* | 1 a 8 lectores continuos | **3,46 M ventas/s** (1 lector) y **2,75 M ventas/s** (8 lectores) vs. 76 ventas/s baseline | **45.578×** vs. baseline; elimina inanición |
| **Protocolo de red** *(NDJSON vs. Protobuf)* | Loopback y 10 ms latencia | Empate en **~16–17 µs (>57k ops/s)** bajo MTU; idénticos (~98,6 ops/s) con 10 ms | Se eligió **NDJSON** por auditabilidad |

---

## 🧱 Stack y Estándares de Calidad

| Aspecto | Detalle |
| :--- | :--- |
| **Lenguaje y crates** | Rust `stable` (2021) · `tokio` · `serde` / `serde_json` · `prost` · `rust-ini` |
| **Restricciones estrictas** | **0 bloques `unsafe`** · estrictamente **1 `struct` o `enum` por archivo** (187 archivos en `src/`, 73 suites en `tests/`) |
| **CI y calidad** | GitHub Actions + `pre-commit`: auditoría de reglas (`scripts/auditar_reglas.py`), `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, `cargo doc` y `markdownlint-cli2` |

---

## 🚀 Empezar

**Requisitos:** Rust `stable` + entorno Unix/Linux (o WSL / macOS) para las demos (`nc`, `bc`, `ss`).

### Opción A — Demo guiada en vivo (recomendado)

Levanta el cluster y los mocks desde [`config.ini`](config.ini) y verifica automáticamente 8 escenarios (compras concurrentes sobre el mismo asiento, molinete repetido, ráfaga de 150 clientes, fallas de pagos/mail, caída del líder con `kill -9`, recuperación por WAL y reportes batch):

```bash
# Cluster de 3 nodos en modo automático (~40 s)
./scripts/demo.sh --auto --analytics-en-linea

# Cluster de 5 nodos con sharding y ráfagas multi-evento
./scripts/demoMultiplesEventos.sh
```

### Opción B — Ejecución manual, benchmarks y tests

```bash
# Compilar en release
cargo build --release

# Levantar mocks y 3 nodos (en terminales separadas)
cargo run --release --bin mock_pagos
cargo run --release --bin mock_mail
cargo run --release --bin nodo_backend -- --id 1   # repetir con --id 2 y --id 3

# Tablero de analytics y prueba de carga concurrente
cargo run --release --bin cliente_analytics -- --config config.ini --limpiar
cargo run --release --bin cliente_carga -- --escenario misma-entrada --clientes 100 --direccion 127.0.0.1:8084

# Benchmarks rápidos y suite completa de verificación
cargo run --release --bin benchmark_protocolo
./scripts/correr_benchmark_concurrencia.sh rapido
cargo run --release --bin benchmark_analytics -- --rapido
cargo test && cargo clippy --all-targets -- -D warnings
```

---

## 📚 Documentación Técnica

- **[Informe Final del Sistema](docs/informe_final.md)** — arquitectura, flujo de compra, decisiones y limitaciones conocidas.
- **[Informe de Evolución y Correcciones](docs/informe_correcciones.md)** — WAL sin locks, consistencia con $N \ge 5$, sharding y desacoplamiento.
- **[Mapa Técnico y Sincronización](docs/desarrollo/09_mapa_tecnico_del_sistema.md)** — inventario de locks, actores y canales.
- **[Experimentos y Benchmarks](docs/experimentos/)** — CSV crudos y reportes de protocolos, concurrencia y analytics.

---

## 👥 Equipo — BestEffort

| Integrante | Email | Padrón |
| :--- | :--- | :---: |
| Matias Ezequiel Dundic | [mdundic@fi.uba.ar](mailto:mdundic@fi.uba.ar) | 110773 |
| Gerónimo Fanti | [gfanti@fi.uba.ar](mailto:gfanti@fi.uba.ar) | 109712 |
| Oliverio Mourier | [omourier@fi.uba.ar](mailto:omourier@fi.uba.ar) | 106758 |

### Mi contribución

- **Dominio base y protocolo de red (`src/dominio`, `src/protocolo`):** entidades iniciales de negocio, trait `MotorReserva` y contratos de serialización NDJSON y Protobuf (`prost`).
- **Sistema de benchmarking (`src/benchmark`):** runner modular con barrera, métricas y exportación CSV para evaluar empíricamente NDJSON vs. Protobuf.
- **Servidores mock deterministas (`src/mocks`):** servicios TCP independientes `mock_pagos` (caché de idempotencia FIFO, fallas configurables y modo `solo_consulta`) y `mock_mail`.
- **Persistencia crash-safe y Sharded WAL (`src/persistencia`):** WAL particionado por evento tolerante a `kill -9`, actor `EscritorWal` con *group commit* sin locks en I/O y `reporte_batch` (CSV/JSON).
- **Replicación distribuida, sharding y failover (`src/cluster`):** replicación con quórum y *batching* (`SyncWalLote`), *fencing* por época, `commit_seq`, *catch-up* histórico, sharding por evento (`UbicacionShard`), failover por heartbeat anti-*split-brain* y reconciliación de huérfanas.
- **Red, CI/CD y documentación (`src/red`, `.github/workflows`, `docs/`):** mejoras de concurrencia en `ServidorTcpAsync` y `ClienteCarga` (ráfagas de 10k clientes), demos multi-terminal, pipeline completo de CI / `pre-commit` y organización/redacción principal de la documentación técnica.

---

## 📄 Licencia

Este proyecto está bajo la licencia MIT. Ver [LICENSE](LICENSE) para más detalles.
