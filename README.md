# 🎟️ Ticketing Distribuido — Motor de Ventas y Molinetes en Rust

> Sistema distribuido y tolerante a fallos para venta masiva de entradas y validación de accesos en molinetes en tiempo real. Construido en Rust `stable` con concurrencia híbrida (*lock-free* + actores + Tokio), WAL shardeado con *group commit* y replicación por quórum de mayoría.

[![Rust](https://img.shields.io/badge/Rust-stable-000000?logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![Tokio](https://img.shields.io/badge/Async-Tokio-blue)](https://tokio.rs/)
[![Zero Unsafe](https://img.shields.io/badge/unsafe-0%20blocks-brightgreen)](#-stack-tecnológico-y-estándares-de-calidad)
[![CI](https://github.com/Ellukemati/Ticketing-Distribuido-Rust/actions/workflows/ci.yml/badge.svg)](https://github.com/Ellukemati/Ticketing-Distribuido-Rust/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## 📌 ¿Qué es esto?

Este proyecto implementa de punta a punta un **backend distribuido de alta concurrencia** para la venta de entradas de eventos masivos y el control de ingreso por molinetes, diseñado bajo exigencias estrictas de consistencia fuerte (cero sobreventa, cero reingresos duplicados) y tolerancia a fallos de procesos y red.

Fue desarrollado como Trabajo Práctico de **Programación Concurrente (FIUBA, 2do cuatrimestre 2026)**, aplicando ingeniería guiada por evidencia: cada decisión crítica de arquitectura —protocolo de red, modelo de concurrencia en memoria, estrategia de analytics, persistencia y replicación— fue validada con **prototipos comparables, pruebas diferenciales y benchmarks reproducibles**.

### Capacidades principales

- 🏎️ **Motor de reservas híbrido (`MotorDesacoplado`):** separa el manejo de asientos (`Mutex<Evento>` acotado a reservas activas) de la validación de molinetes (`RegistroTickets` 100 % *lock-free* con atómicos de 9 bytes por asiento), alcanzando **29,70 M ops/s** con 64 hilos.
- 💾 **Persistencia crash-safe sin locks durante I/O:** *Write-Ahead Log* shardeado por evento (`wal_evento_{id}.jsonl`) gestionado por un actor `EscritorWal` con *group commit* FIFO, recuperación en streaming y saneamiento automático ante caídas abruptas (`kill -9`).
- 🧩 **Cluster con sharding determinístico y quórum sin Raft:** particionamiento de eventos en shards con factor de replicación configurable ($R = 3$ por defecto), replicación ordenada con *batching* (`SyncWalLote`), separación `ultimo_seq` / `commit_seq`, *fencing* por `epoca` persistida y *catch-up* histórico (`PedirSync`).
- 🔄 **Plano de control en anillo y failover automático:** detección de fallas por heartbeats, elección **Chang-Roberts** con vista dinámica `(ronda, vivos)` protegida por mayoría estricta contra *split-brain*, barrera de promoción y reconciliación de compras huérfanas (`ResolutorHuerfanas`).
- 💳 **Compra en dos fases sin bloqueos (TTL + idempotencia):** reserva tentativa con vencimiento que libera todo lock antes de llamar al procesador de pagos externo (`mock_pagos` con `transaccion_id` determinista y modo `solo_consulta`).
- 📊 **Analytics en vivo sin degradar ventas:** `CacheAnalytics` (*single-flight* perezosa) + lecturas en followers + *scatter-gather* (`PedirResumen`) en clusters shardeados, sosteniendo **3,46 M ventas/s** bajo consultas continuas (**45.578×** frente al baseline ingenuo).
- 📧 **Notificaciones asíncronas y reportes batch:** despacho de correos no bloqueante con cola acotada, reintentos y *backoff* exponencial (`mock_mail`), más `reporte_batch` para generar reportes impositivos diarios y mensuales en CSV o JSON.
- 🧪 **Demos en vivo y generador de carga:** scripts automatizados para clusters de 3 y 5 nodos con ráfagas concurrentes (`cliente_carga`), inyección de fallas de pagos/mail y caída en vivo del líder de shard con `kill -9`.

---

## 🏗️ Arquitectura

Cada componente corre en su **propio proceso independiente por CLI** y se comunica exclusivamente por **sockets TCP (NDJSON)** y archivos de texto (`.ini`, `.jsonl`, `.csv`).

```mermaid
flowchart LR
    C["Clientes / Molinetes / Analytics"] <-->|"TCP NDJSON\n(Redirección NoSoyLider por shard)"| L["Líder del Shard\n(Tokio + MotorConWal)"]
    L <-->|"SyncWalLote (Quórum R/2+1)\nHeartbeats + Chang-Roberts (ronda, vivos)"| F["Réplicas del Shard\n(Lecturas locales + Scatter-Gather)"]
    L <-->|"TCP NDJSON\n(2 fases, sin locks)"| P["mock_pagos\n(Idempotente + solo_consulta)"]
    L -->|"Cola async\n(retries + backoff)"| M["mock_mail"]
    L -.->|"EscritorWal (group commit)\n+ LoggerBatch"| D[("Disco local\n(WAL shardeado)")]
    D -.-> B["reporte_batch\n(Diario / Mensual CSV-JSON)"]
```

### Modelos de concurrencia aplicados por capa

| Capa | Estrategia elegida | Motivo |
| :--- | :--- | :--- |
| **Red de clientes** | `Tokio` (`async` TCP + `spawn_blocking`) | Escalabilidad ante miles de conexiones concurrentes con timeouts de 60 s y apagado ordenado |
| **Asientos y reservas** | `Mutex<Evento>` por evento (solo reservas activas) | Operaciones de nanosegundos sin overhead de canales; $O(\lvert\text{reservas activas}\rvert)$ |
| **Molinetes (validación)** | `RegistroTickets` *lock-free* (`AtomicU8` + `AtomicU64`) | Desacopla totalmente el ingreso en estadio de la contención por ventas |
| **Analytics y cartelera** | `CacheAnalytics` *single-flight* + *scatter-gather* | Evita inanición de vendedores ante ráfagas de lectores en eventos con decenas de miles de tickets |
| **Persistencia WAL** | Actor `EscritorWal` (*group commit* hasta 64 ops) | Cero locks de evento durante I/O de disco y red; preserva orden estricto FIFO |
| **Replicación del cluster** | 1 worker TCP persistente por par + `SyncWalLote` | 1 RTT y 1 `fsync` por lote, sin bloquear el hilo de atención de clientes |
| **Plano de control** | Actor `NodoControl` en anillo (Chang-Roberts) | Estado de membresía y vista `(ronda, vivos)` sin contención de memoria compartida |

---

## 📈 Benchmarks y Evidencia Empírica

Todos los experimentos son reproducibles desde el repositorio y cuentan con sus CSV crudos y reportes detallados en [`docs/experimentos/`](docs/experimentos/).

### 1. Concurrencia en memoria (`MotorDesacoplado` vs. `MotorMutex` vs. `MotorMpsc`)

Medido en 390 corridas independientes (100.000 llamadas por corrida, 64 hilos concurrentes):

| Escenario | Variante | Throughput | Latencia p50 | Memoria RSS | Resultado |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **E1 — 1 evento caliente (alta contención)** | **`MotorDesacoplado`** | **3,43 M ops/s** | **0,44 µs** | **10,0 MiB** | **−43 % context switches, −34 % CPU/op** |
| E1 — 1 evento caliente | `MotorMutex` | 2,18 M ops/s | 2,91 µs | 12,8 MiB | Acopla ventas y molinetes |
| E1 — 1 evento caliente | `MotorMpsc` (actores) | 579 k ops/s | 107,8 µs | — | Overhead de canales en ops de ns |
| **E2 — 50 eventos repartidos** | **`MotorDesacoplado`** | **29,70 M ops/s** | **p99: 1,10 µs** | **9,9 MiB** | **+30,6 % vs. Mutex, 38,6× vs. MPSC** |
| E2 — 50 eventos repartidos | `MotorMutex` | 22,74 M ops/s | — | — | Baseline competitivo |
| E2 — 50 eventos repartidos | `MotorMpsc` (actores) | 769 k ops/s | — | 27,5 MiB | Cuello de botella en dispatch |

### 2. Impacto de consultas de Analytics sobre ventas (50.000 asientos, 40.000 vendidas)

| Configuración | Lectores continuos | Ventas/s sostenidas | p99 ventas | Mejora vs. baseline |
| :--- | :---: | :---: | :---: | :---: |
| Baseline `MotorMutex` (con historial de pedidos) | 1 lector | 76 ventas/s | ~1 s (inanición) | 1× |
| **`MotorDesacoplado` + `CacheAnalytics` (250 ms)** | **1 lector** | **3,46 M ventas/s** | — | **45.578×** (−1,2 % impacto) |
| **`MotorDesacoplado` + `CacheAnalytics` (250 ms)** | **8 lectores** | **2,75 M ventas/s** | **12,6 µs** | **7,86 M consultas/s simultáneas** |

### 3. Protocolo de red (NDJSON vs. Protobuf)

En loopback con tramas típicas de reserva (~60 B NDJSON vs. ~10 B Protobuf, ambas debajo del MTU de 1.500 B), ambos protocolos empatan en **~16–17 µs (>57.000 ops/s)**; bajo 10 ms de latencia de red emulada rinden idéntico (**~98,6 ops/s**). Se eligió **NDJSON sobre TCP** por su auditabilidad directa desde consola y logs sin sacrificar rendimiento real.

---

## 🧱 Stack Tecnológico y Estándares de Calidad

| Aspecto | Detalle |
| :--- | :--- |
| **Lenguaje** | Rust `stable` (Edition 2021) |
| **Red y concurrencia** | `tokio`, `std::sync::atomic`, canales MPSC, sockets TCP |
| **Serialización y config** | `serde`, `serde_json` (NDJSON), `prost` (benchmark Protobuf), `rust-ini` |
| **Estructura del código** | **187 archivos** en `src/` (estrictamente 1 `struct` o `enum` por archivo), **73 suites de tests** en `tests/` |
| **Seguridad de memoria** | **0 bloques `unsafe`** en todo el repositorio (auditado automáticamente en CI) |
| **Calidad y CI** | GitHub Actions + `pre-commit`: auditoría de reglas (`scripts/auditar_reglas.py`), `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, `cargo doc --no-deps` y `markdownlint-cli2` |

---

## 🚀 Empezar

### Requisitos

- Rust `stable` y Cargo instalados.
- Entorno Unix/Linux (o WSL / macOS) para los scripts de demo y benchmarks (`nc`, `bc`, `ss` y `/usr/bin/time` en Linux).

### Opción A — Demo guiada completa (recomendado)

Levanta los mocks externos y un cluster de 3 nodos desde [`config.ini`](config.ini), ejecutando 8 escenarios con verificación automática (compra multi-evento, 100 clientes compitiendo por el mismo asiento, 100 molinetes con el mismo ticket, ráfaga de 150 compras, fallas de pagos y mail, caída del líder con `kill -9` en medio de un cobro + reconciliación de huérfanas, recuperación por WAL y reportes impositivos):

```bash
# Modo automático (~40 s) mostrando analytics en línea
./scripts/demo.sh --auto --analytics-en-linea

# Modo interactivo paso a paso (espera ENTER entre escenarios)
./scripts/demo.sh

# Demo con cluster de 5 nodos, sharding y ráfagas multi-evento
./scripts/demoMultiplesEventos.sh
```

> 💡 **Sugerencia visual:** si querés ver las métricas en tiempo real en una segunda terminal, ejecutá `./scripts/demo.sh` y copiá el comando de `cliente_analytics --limpiar` que imprime al iniciar.

### Opción B — Levantar el cluster y servicios manualmente

```bash
# 1. Compilar binarios en modo release
cargo build --release

# 2. Levantar mocks externos (terminales independientes)
cargo run --release --bin mock_pagos
cargo run --release --bin mock_mail

# 3. Levantar cluster de 3 nodos (puertos cliente: 8080, 8082, 8084)
cargo run --release --bin nodo_backend -- --id 1
cargo run --release --bin nodo_backend -- --id 2
cargo run --release --bin nodo_backend -- --id 3

# 4. Tablero de analytics en vivo
cargo run --release --bin cliente_analytics -- --config config.ini --limpiar

# 5. Disparar ráfagas de prueba concurrentes (termina con código 0 solo si no hay inconsistencias)
cargo run --release --bin cliente_carga -- --escenario misma-entrada --clientes 100 --direccion 127.0.0.1:8084
cargo run --release --bin cliente_carga -- --escenario ticket-repetido --clientes 100 --ticket EV1-S1-P1 --direccion 127.0.0.1:8084
cargo run --release --bin cliente_carga -- --escenario compras-distintas --clientes 150 --asiento-inicial 30 --direccion 127.0.0.1:8084
```

### Correr benchmarks

```bash
# Protocolos: NDJSON vs Protobuf
cargo run --release --bin benchmark_protocolo

# Concurrencia (prueba rápida de ~12 s)
./scripts/correr_benchmark_concurrencia.sh rapido

# Analytics vs. ventas (prueba rápida de ~10 s)
cargo run --release --bin benchmark_analytics -- --rapido
```

### Tests y verificaciones de calidad

```bash
python3 scripts/auditar_reglas.py
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo doc --no-deps
```

---

## 📂 Estructura del Proyecto

```text
├── configs/                # Topologías de ejemplo (2 y 5 nodos)
├── docs/
│   ├── informe_final.md    # Informe técnico consolidado del sistema
│   ├── informe_correcciones.md # Evolución arquitectónica post-revisión
│   ├── diseno/             # ADRs, protocolo, WAL, plano de control y sharding
│   ├── experimentos/       # Datos crudos (CSV) y reportes de los 3 benchmarks
│   └── prompts/            # Bitácora documentada de uso crítico de IA
├── scripts/                # Demos automatizadas, benchmarks, auditoría y hooks
├── src/
│   ├── dominio/            # Entidades de negocio, reglas y trait MotorReserva
│   ├── concurrencia/       # MotorDesacoplado, RegistroTickets lock-free, CacheAnalytics, prototipos
│   ├── persistencia/       # Sharded WAL, EscritorWal (group commit), recuperación y reporte_batch
│   ├── cluster/            # Chang-Roberts, heartbeats, vista dinámica, sharding y replicación
│   ├── compra/             # Orquestador en 2 fases, TTL y reconciliación de huérfanas
│   ├── red/                # ServidorTcpAsync (Tokio), sesiones, traza en vivo y clientes CLI
│   ├── protocolo/          # Contratos NDJSON y Protobuf
│   ├── mocks/              # Simuladores TCP de pagos y mail
│   ├── benchmark/          # Runners y resumidores de experimentos
│   └── bin/                # Puntos de entrada CLI de cada proceso
└── tests/                  # 73 suites (integración, diferenciales, failover, crash recovery)
```

---

## 📚 Documentación Técnica Destacada

- **[Informe Final del Sistema](docs/informe_final.md)** — visión integral, decisiones y limitaciones conocidas.
- **[Informe de Evolución y Correcciones](docs/informe_correcciones.md)** — rediseño de persistencia sin locks, sharding, consistencia con $N \ge 5$ y desacoplamiento de molinetes/analytics.
- **[Persistencia, Quórum y Sharding](docs/diseno/09_reentrega_persistencia_quorum_sharding.md)** — protocolo `SyncWalLote`, `epoca`/`commit_seq` y *fencing*.
- **[Mapa Técnico y Sincronización](docs/desarrollo/09_mapa_tecnico_del_sistema.md)** — inventario completo de locks, actores, canales y orden de adquisición.
- **[Experimentos y Benchmarks](docs/experimentos/)** — [`01_protocolos`](docs/experimentos/01_protocolos/reporte.md), [`02_concurrencia`](docs/experimentos/02_concurrencia/reporte.md) y [`03_analytics`](docs/experimentos/03_analytics/reporte.md).

---

## 👥 Equipo — BestEffort

| Integrante | Email | Padrón |
| :--- | :--- | :---: |
| Matias Ezequiel Dundic | [mdundic@fi.uba.ar](mailto:mdundic@fi.uba.ar) | 110773 |
| Gerónimo Fanti | [gfanti@fi.uba.ar](mailto:gfanti@fi.uba.ar) | 109712 |
| Oliverio Mourier | [omourier@fi.uba.ar](mailto:omourier@fi.uba.ar) | 106758 |

### Mi contribución

Como parte del equipo, mi trabajo abarcó desde los **cimientos iniciales (dominio, protocolo, mocks y benchmarking) hasta la infraestructura distribuida, persistencia, calidad de CI y documentación técnica del repositorio**:

- **Dominio base y protocolo de red (`src/dominio`, `src/protocolo`):** definí las entidades iniciales del negocio, las constantes del sistema, el trait abstracto `MotorReserva` y los contratos de serialización en red (NDJSON sobre TCP y Protobuf con `prost`).
- **Sistema de benchmarking (`src/benchmark`, `docs/experimentos/01_protocolos`):** diseñé e implementé el runner modular de métricas (con sincronización por barrera y exportación a CSV) para comparar empíricamente NDJSON vs. Protobuf en latencia y throughput.
- **Servidores mock deterministas (`src/mocks`):** construí los servicios TCP independientes `mock_pagos` (con caché de idempotencia acotado FIFO, latencia/fallas configurables, logging sincronizado y modo `solo_consulta` para reconciliación) y `mock_mail`.
- **Persistencia crash-safe y Sharded WAL sin locks en I/O (`src/persistencia`):** diseñé e implementé el *Write-Ahead Log* particionado por evento (`wal_evento_{id}.jsonl`), recuperación en streaming tolerante a líneas truncadas por `kill -9`, el actor `EscritorWal` con *group commit* (eliminando toda retención de locks del evento durante I/O de disco y red) y el proceso `reporte_batch` para reportes impositivos diarios y mensuales (CSV/JSON).
- **Replicación distribuida, consistencia sin Raft y sharding (`src/cluster`):** implementé la replicación del WAL con quórum de mayoría sobre conexiones TCP persistentes, *batching* ordenado por turno (`SyncWalLote`), separación entre persistido (`ultimo_seq`) y comprometido (`commit_seq` / `AvanzarCommit`), *fencing* por `epoca` persistida atómicamente, *catch-up* histórico (`PedirSync`), sharding determinístico por evento (`UbicacionShard`), failover de líder de shard por heartbeat con guardia anti-*split-brain*, barrera de promoción y reconciliación de compras huérfanas.
- **Hardening de red, pruebas de carga y demos (`src/red`, `scripts/`):** eliminé límites artificiales de conexiones en `ServidorTcpAsync`, acoté el pool de workers de `ClienteCarga` para sostener ráfagas de hasta 10.000 clientes y perfeccioné las demos reproducibles multi-terminal (precios por evento, sharding y failover en vivo).
- **CI/CD, estándares de calidad y documentación técnica (`docs/`, `.github/workflows`, `scripts/`):** configuré el pipeline completo de GitHub Actions y hooks `pre-commit` (auditoría de `0 unsafe` y 1 tipo por archivo, `clippy`, `fmt`, `doc`, tests y `markdownlint`), además de organizar la arquitectura documental del repositorio (`diseno/`, `desarrollo/`, `experimentos/` y `prompts/`) y redactar gran parte de las guías de integración, el mapa técnico del sistema, el informe final y el informe de correcciones.

---

## 📄 Licencia

Este proyecto está bajo la licencia MIT. Ver [LICENSE](LICENSE) para más detalles.
