# Guía de Integración: Persistencia (WAL y Batch) en `nodo_backend` y Cluster

Esta guía resume cómo conectar el módulo `tp_besteffort::persistencia` (Integrante B) con `nodo_backend.rs` y `src/cluster/` sin tener que leer toda la implementación interna.

---

## 1. Mapa rápido de tipos públicos

Todos se importan directamente desde `tp_besteffort::persistencia::*`:

- **WAL en disco:**
  - `GestorWal`: administra los archivos `wal_evento_{evento_id}.jsonl` (thread-safe, 1 lock por evento).
  - `RegistroWalEvento` y `TipoOperacionWal`: contrato NDJSON compartido con replicación de cluster (`timestamp` y `expira_ts` en **milisegundos Unix**, igual que `Evento`).
- **Decorador de motor y replicación:**
  - `MotorConWal`: implementa `MotorReserva` envolviendo `MotorMutex` o `MotorMpsc`.
  - `ReplicadorWal`: trait que implementa el módulo de cluster para replicar cada `RegistroWalEvento` y esperar el ACK de al menos 1 réplica.
- **Recuperación y failover:**
  - `ReconstructorWal`: reconstruye `EstadoEvento` desde el WAL tolerando colas truncadas por `kill -9`.
  - `EstadoRecuperado`: devuelve `estado: EstadoEvento`, `ultimo_seq`, `ultimo_pedido_id` y `operaciones_huerfanas`.
  - `ResolutorHuerfanas`: consulta las huérfanas contra `GestorPagos` y las confirma o libera en el motor.
- **Batch impositivo:**
  - `LoggerBatch`: escribe `ventas_YYYY_MM_DD.jsonl` y `pagos_YYYY_MM.jsonl`.
  - `reporte_batch` (`src/bin/reporte_batch.rs`): binario CLI para reportes diario y mensual.

---

## 2. Paso 2: Enchufar WAL local en `nodo_backend.rs`

1. **Un directorio por nodo** (importante al correr 3 nodos en la misma PC):

```rust
use std::sync::Arc;
use tp_besteffort::constantes::DIR_DATOS_DEFAULT;
use tp_besteffort::persistencia::{GestorWal, MotorConWal, ReconstructorWal};

let wal = Arc::new(GestorWal::para_nodo(DIR_DATOS_DEFAULT, config.id_nodo)?);
// Crea y usa data/nodo_{id_nodo}/wal_evento_{evento_id}.jsonl
```

1. **Recuperar estado al arrancar:**

```rust
let recuperado = ReconstructorWal::reconstruir_evento(&wal, evento_base)?;
// recuperado.estado        -> EstadoEvento con asientos, tickets e ingresos ya aplicados
// recuperado.ultimo_pedido_id -> valor inicial sugerido para el contador de pedidos en SesionCliente
// recuperado.operaciones_huerfanas -> reservas en vuelo sin cierre
```

> Nota: hoy `MotorMutex::nuevo(Vec<Evento>)` crea `EstadoEvento` vacíos. Para cargar estados ya recuperados con sus tickets e ingresos de molinete, conviene agregar un constructor `MotorMutex::desde_estados(Vec<EstadoEvento>)` (y lo mismo en `MotorMpsc` si se usa ese motor) y un método en `SesionCliente` para inicializar `ultimo_pedido` con `recuperado.ultimo_pedido_id`.

1. **Envolver el motor con `MotorConWal`:**

```rust
let motor_persistente = Arc::new(MotorConWal::nuevo(motor_en_memoria, Arc::clone(&wal)));
motor_persistente.registrar_reservas_recuperadas(&recuperado.operaciones_huerfanas)?;
let motor_persistente: Arc<dyn MotorReserva> = motor_persistente;
```

Con esto, toda llamada a `reservar_asientos`, `confirmar_reserva`, `liberar_reserva` y `validar_ingreso` pasa a escribirse en disco con `sync_data` antes de retornar.

1. **Log de ventas diario (opcional en `OrquestadorCompra` o `SesionCliente`):**
   Al confirmarse una compra exitosa, registrar un `RegistroVentaDiaria` con `LoggerBatch::registrar_venta(...)` para que `reporte_batch --tipo diario` tenga datos reales.

---

## 3. Paso 3: Replicación con Quórum, Catch-Up y Elección por `seq` (Integrado)

Ya integrado en `src/cluster/` y `src/bin/nodo_backend.rs`:

- **Quórum de mayoría (`ReplicadorCluster`):** En un cluster de $N$ nodos, el Líder persiste en su WAL local y envía `MensajeControl::SyncWal` en paralelo a los followers exigiendo $\lfloor N/2 \rfloor$ ACKs (1 ACK en 3 nodos, 2 ACKs en 5 nodos) con timeout de `500 ms`. Si no alcanza quórum, `MotorConWal` aborta y revierte la RAM.
- **Recepción en Followers (`ServidorControl` + `AplicadorWalNodo`):** Al recibir `SyncWal`, el Follower llama a `MotorConWal::aplicar_registro_replicado` (idempotente por `seq` y con continuidad estricta `seq == ultimo_seq + 1` en `WalEvento::aplicar_replicado` para impedir gaps: si falta algún registro previo responde `Error` y no cuenta como ACK), avanza el contador compartido `ultimo_pedido` para evitar colisiones tras failover y recién entonces responde `RespuestaControl::Ack`.
- **Catch-up automático (`SincronizadorWal`):**
  - Cuando un Follower se levanta o reconoce un nuevo Líder, pide `MensajeControl::PedirSync { progreso }` al Líder en lotes acotados (`RegistrosSync`) y aplica todos los registros faltantes.
  - Cuando un nodo asume como nuevo Líder, ejecuta `SincronizadorWal::sincronizar_con_pares` contra los demás pares vivos para absorber cualquier registro puntual de otro evento que algún Follower hubiera recibido antes de la caída.
- **Elección Chang-Roberts por frescura (`NodoControl`):** El token `MensajeControl::Eleccion` circula `(mejor_seq, mejor_id)` usando `GestorWal::total_seq()`, garantizando que un nodo atrasado nunca desplace a uno con el WAL más actualizado.

---

## 4. Comandos útiles del binario `reporte_batch`

```bash
# Reporte diario desde data/ventas_2026_11_22.jsonl
cargo run --bin reporte_batch -- --tipo diario --fecha 2026-11-22 --dir data --salida data/reporte_diario.csv

# Reporte mensual desde data/pagos_2026_11.jsonl (o fallback automático a logs/pagos_mes.jsonl)
cargo run --bin reporte_batch -- --tipo mensual --periodo 2026-11 --dir data --formato json --salida data/reporte_mensual.json

# Reporte mensual directo sobre el log que genera mock_pagos
cargo run --bin reporte_batch -- --tipo mensual --entrada logs/pagos_mes.jsonl
```
