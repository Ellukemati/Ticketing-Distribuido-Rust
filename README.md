# TP Programación Concurrente - FIUBA (2026 2C)

Trabajo Práctico de la materia **Programación Concurrente (FIUBA)** desarrollado
por el equipo **BestEffort**.

El objetivo del proyecto es implementar un sistema distribuido y de alta
disponibilidad para la venta masiva de entradas deportivas y validación de
accesos en tiempo real mediante molinetes, priorizando la consistencia,
tolerancia a fallos y el correcto manejo de la concurrencia en **Rust**.

## Integrantes

| Alumno | Mail | Padrón |
| :--- | :--- | :--- |
| [Nombre y Apellido] | [mail@fiuba.ar] | [000000] |
| [Nombre y Apellido] | [mail@fiuba.ar] | [000000] |
| [Nombre y Apellido] | [mail@fiuba.ar] | [000000] |

## Documentación

Toda la documentación inicial de diseño, guías para reuniones, especificación de componentes y bitácoras de IA se encuentra en la carpeta [`docs/`](docs/).

## Ejecución de Componentes y Pruebas

### 1. Benchmark Comparativo de Protocolos (NDJSON vs Protobuf)

```bash
cargo run --bin benchmark_protocolo
```

### 2. Mocks de Servicios Externos

```bash
# Terminal 1: Mock de Pagos (TCP 9001, idempotencia y log JSONL)
cargo run --bin mock_pagos

# Terminal 2: Mock de Mail (TCP 9002, log de despachos)
cargo run --bin mock_mail
```

### 3. Verificación de Calidad y Tests

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
cargo doc --no-deps
```
