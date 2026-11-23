# Plan de Implementación y Experimento: Integrante 1 (Protocolos y Mocks)

> [!IMPORTANT]
> **Instrucción para el Agente**: Este documento contiene la hoja de ruta
> técnica para el **Integrante 1**. Al iniciar la sesión en Ubuntu/Linux, lee
> este archivo y ejecuta las fases en orden estricto, respetando las reglas de
> [`AGENTS.md`](../AGENTS.md) (1 struct/enum por archivo, 0 unsafe, 0 warnings
> de `cargo check`/`clippy`, `cargo doc` y `cargo fmt`).

---

## 1. Objetivo y Alcance

El Integrante 1 es responsable de:

1. Configurar el `Cargo.toml` base y el archivo de configuración `config.ini`.
2. Definir los tipos de datos del protocolo de red en `src/protocolo/`.
3. Implementar el módulo compartido de métricas `src/benchmark/` para todo el
   equipo.
4. Implementar los servidores mock externos independientes:
   - `mock_pagos`: Escucha TCP en `127.0.0.1:9001`.
   - `mock_mail`: Escucha TCP en `127.0.0.1:9002`.
5. Diseñar, implementar y medir el **Experimento Comparativo: RPC Binario vs
   NDJSON**, respondiendo a la premisa de la cátedra sobre el *overhead* de JSON.
6. Dejar un script de ejecución ágil (`scripts/run_mocks.sh`) y documentar los
   resultados en `docs/experimentos/01_benchmark_protocolo_rpc_vs_json.md`.

---

## 2. Fase 1: Inicialización de Cargo y Dependencias

Crear en la raíz el archivo `Cargo.toml` con las dependencias estrictamente
autorizadas por la cátedra:

```toml
[package]
name = "tp_besteffort"
version = "0.1.0"
edition = "2021"

[dependencies]
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"
rust-ini = "0.21"

[[bin]]
name = "mock_pagos"
path = "src/bin/mock_pagos.rs"

[[bin]]
name = "mock_mail"
path = "src/bin/mock_mail.rs"

[[bin]]
name = "benchmark_protocolo"
path = "src/bin/benchmark_protocolo.rs"
```

---

## 3. Fase 2: Protocolo de Comunicación (`src/protocolo/`)

> [!CAUTION]
> Regla de la cátedra: **Cada struct o enum debe residir en su propio archivo
> `.rs` independiente**. No agrupar múltiples definiciones en un mismo archivo.

Crear la jerarquía de archivos:

```text
src/protocolo/
├── mod.rs
├── estado_pago.rs        # pub enum EstadoPago { Aprobado, ... }
├── pedido_pago.rs        # pub struct PedidoPago { tx_id, ... }
├── respuesta_pago.rs     # pub struct RespuestaPago { tx_id, estado }
├── pedido_mail.rs        # pub struct PedidoMail { email, ... }
└── respuesta_mail.rs     # pub struct RespuestaMail { enviado: bool }
```

Cada tipo debe implementar `Serialize`, `Deserialize`, `Debug`, `Clone` y
contener comentarios de documentación `///` válidos para `cargo doc`.

---

## 4. Fase 3: Módulo Compartido de Benchmarking (`src/benchmark/`)

Para que todo el equipo mida sus experimentos de forma homogénea y rigurosa, se
crea un módulo reutilizable thread-safe:

```text
src/benchmark/
├── mod.rs
├── cronometro.rs            # struct Cronometro (std::time::Instant)
├── resultado_benchmark.rs   # struct ResultadoBenchmark (latencias, throughput)
└── recolector_metricas.rs   # struct RecolectorMetricas (acumulador thread-safe)
```

Capacidades que provee:

- Registro de duración de cada operación en microsegundos.
- Cálculo automático de latencia mínima, media, máxima, p95 y p99.
- Cálculo de *throughput* ($\text{operaciones / segundo}$).
- Método `a_fila_markdown()` para exportar directamente a las tablas de
  `docs/experimentos/`.

---

## 5. Fase 4: Servidor `mock_pagos` (`src/bin/mock_pagos.rs`)

Servidor TCP simple y configurable:

- **Dirección**: `127.0.0.1:9001` (configurable por CLI o fallback).
- **Concurrencia**: `TcpListener::incoming()` despachando a hilos nativos
  (`std::thread::spawn`).
- **Comportamiento**:
  1. Lee el payload del socket TCP.
  2. Simula latencia configurable (`latencia_ms = 50`).
  3. Aplica tasas de error simuladas:
     - 10% de rechazos (`EstadoPago::Rechazado`).
     - 5% de fallos de conexión / negación de servicio
       (`EstadoPago::ErrorServicio`).
     - 85% de aprobaciones (`EstadoPago::Aprobado`).
  4. Imprime en consola:
     `[MOCK PAGOS] Tx #<id> | $<monto> -> APROBADO (50ms)`.
  5. Escribe un registro append-only en `logs/pagos.jsonl` (base para el futuro
     proceso batch mensual).
  6. Envía la `RespuestaPago` por el socket.

---

## 6. Fase 5: Servidor `mock_mail` (`src/bin/mock_mail.rs`)

Servidor TCP simple de notificación:

- **Dirección**: `127.0.0.1:9002`.
- **Concurrencia**: Hilos nativos por conexión.
- **Comportamiento**:
  1. Recibe `PedidoMail`.
  2. Imprime en consola:
     `[MOCK MAIL] Enviado a <email> | Evento <id> | Tickets: <ids>`.
  3. Registra en `logs/mails.log`.
  4. Responde `RespuestaMail { enviado: true }`.

---

## 7. Fase 6: Experimento Comparativo (RPC Binario vs NDJSON)

### Concepto Teórico

- **NDJSON**: Serialización basada en texto JSON delimitado por `\n`.
  Legible, pero transporta nombres de campos repetidos y exige parsing UTF-8.
- **RPC Binario Ligero**: Formato minimalista sobre TCP sin librerías pesadas:
  - Byte 0: `OpCode` (ej: `0x01` = PedidoPago, `0x02` = RespuestaPago).
  - Bytes 1..4: `PayloadLength` (u32 en big-endian).
  - Bytes 5..N: Carga binaria empaquetada.

### Binario de Benchmark (`src/bin/benchmark_protocolo.rs`)

Implementar un ejecutable que:

1. Se conecte a un servidor de prueba o al mock.
2. Ejecute $N = 10.000$ operaciones de pago en **Modo NDJSON**.
3. Ejecute $N = 10.000$ operaciones de pago en **Modo RPC Binario**.
4. Recolecte y compare:
   - **Bytes totales transferidos en red**.
   - **Tiempo total y CPU consumido en serialización y parsing**.
   - **Throughput (operaciones por segundo)**.
   - **Latencia promedio y percentil 99 (p99)**.

---

## 8. Fase 7: Entregables y Verificación de Calidad

Antes de dar por finalizada la tarea, ejecutar en Ubuntu:

```bash
# Formato de código
cargo fmt --check

# Linter estricto (cero warnings)
cargo clippy --all-targets -- -D warnings

# Tests y documentación
cargo test
cargo doc --no-deps

# Verificar ausencia de unsafe
! grep -rn "unsafe" src/
```

### Documentación de Resultados

- Crear `docs/experimentos/01_benchmark_protocolo_rpc_vs_json.md` con la tabla
  comparativa de métricas obtenidas.
- Registrar el prompt y las correcciones de diseño en
  `docs/prompts/02_implementacion_mocks_y_benchmark_protocolo.md` usando la
  plantilla oficial.
