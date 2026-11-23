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

## 3. Paso 3: Conectar con replicación y failover (`src/cluster/`)

### En el Líder (replicación semi-sincrónica)

Implementar `ReplicadorWal` en el canal de replicación del cluster y pasarlo a `MotorConWal::con_replicador`:

```rust
use tp_besteffort::persistencia::{ErrorPersistencia, RegistroWalEvento, ReplicadorWal};

impl ReplicadorWal for CanalReplicacionCluster {
    fn replicar(&self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia> {
        // 1. Broadcast SyncWal(registro) a todos los Followers
        // 2. Esperar ACK de al menos 1 réplica con timeout (ej. 500 ms)
        // 3. Si falla el quórum, devolver Err(...) -> MotorConWal revierte la reserva en RAM
        Ok(())
    }
}
```

```rust
let motor_persistente: Arc<dyn MotorReserva> = Arc::new(MotorConWal::con_replicador(
    motor_en_memoria,
    Arc::clone(&wal),
    Arc::clone(&canal_replicacion),
));
```

### En los Followers (recepción de `SyncWal`)

Al recibir un `RegistroWalEvento` del Líder:

1. Llamar a `wal.aplicar_replicado(&registro)?`. Es idempotente por `seq` (`Ok(true)` si se escribió por primera vez, `Ok(false)` si ya existía).
2. Si devolvió `Ok(true)`, aplicar la mutación en el motor local en RAM.
3. Responder `ACK` al Líder recién después de que `aplicar_replicado` haya retornado `Ok`.

### Al ganar elección Chang-Roberts (nuevo Líder)

Cuando un Follower pasa a `RolNodo::Lider`:

```rust
use tp_besteffort::persistencia::{ReconstructorWal, ResolutorHuerfanas};

for evento_id in wal.listar_eventos_en_disco()? {
    let registros = wal.leer_evento(evento_id)?;
    let huerfanas = ReconstructorWal::detectar_operaciones_huerfanas(&registros);
    if !huerfanas.is_empty() {
        let resumen = ResolutorHuerfanas::resolver(&huerfanas, motor.as_ref(), pagos.as_ref());
        // resumen.confirmadas, resumen.liberadas, resumen.pendientes
    }
}
```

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
