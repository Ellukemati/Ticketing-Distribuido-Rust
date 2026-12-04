# Informe de Correcciones Post-Defensa — Grupo BestEffort

Este documento resume, **punto por punto**, las correcciones realizadas a partir
de la devolución de la cátedra tras la defensa oral. Su objetivo es facilitar la
revisión directa sin necesidad de releer todo el
[`docs/informe_final.md`](informe_final.md) (que igualmente se mantuvo actualizado
para reflejar la arquitectura vigente).

## Resumen de correcciones

| Observación de la cátedra | Solución implementada | Evidencia / Archivos clave | Estado |
| :--- | :--- | :--- | :--- |
| **1. Analytics de lectura bloquean operaciones sobre el evento** | Eliminación de pedidos históricos (`reservas_activas`) + caché perezosa *single-flight* [`CacheAnalytics`](../src/concurrencia/cache_analytics.rs) (TTL `250 ms` configurable, sin hilos extra). | [`03_analytics/reporte.md`](experimentos/03_analytics/reporte.md), `src/concurrencia/cache_analytics.rs`, `src/concurrencia/foto_eventos.rs`, `src/red/sesion_cliente.rs` | Implementado y medido |
| **2. Falta consenso completo con 5 o más nodos** | Integración de `term` / `commit_index` y truncado de sufijos divergentes en `src/cluster/` y `src/persistencia/`. | *(A completar al integrar la rama de consenso)* | En rama de consenso |
| **3. Todos los nodos tienen toda la data de todos los eventos** | Distribución / sharding de eventos entre nodos y enrutamiento por evento. | *(A completar al integrar la rama de sharding)* | En rama de sharding |
| **4. Lock del evento durante cualquier operación** | **En memoria:** [`MotorDesacoplado`](../src/concurrencia/motor_desacoplado.rs) separa `Mutex<Evento>` (asientos) de [`RegistroTickets`](../src/concurrencia/registro_tickets.rs) **100 % *lock-free*** (molinetes). **En WAL:** desacople de I/O en `MotorConWal` en la rama de persistencia. | [`02_concurrencia/reporte.md`](experimentos/02_concurrencia/reporte.md), `src/concurrencia/motor_desacoplado.rs`, `src/concurrencia/registro_tickets.rs`, `src/red/motor_recuperado.rs`, `src/bin/nodo_backend.rs` | Capa RAM lista y medida; capa WAL en rama de persistencia |
| **Nota: Idempotencia y almacenamiento de pedidos históricos** | Se reemplazó `Evento.pedidos` por `reservas_activas`: al confirmar una venta el pedido se elimina de memoria (`contar_por_estado` pasa a $O(\text{activas})$). | [`04_reglas_dominio.md`](diseno/04_reglas_dominio.md), `src/dominio/evento.rs` | Implementado y medido |
| **Nota: Claridad del modelo de concurrencia de eventos** | Mapa único y explícito por capa (eventos en RAM vs. actores del plano de control vs. red Tokio vs. prototipos de comparación). | Sección 6 de este documento, [`informe_final.md`](informe_final.md) y [`09_mapa_tecnico_del_sistema.md`](desarrollo/09_mapa_tecnico_del_sistema.md) | Documentado |

---

## 1. Analytics de lectura no bloquean operaciones sobre el evento

### Diagnóstico (evidencia del baseline)

Para cuantificar el problema real antes de tocar código, extendimos
`benchmark_analytics` con un escenario de estadio al 80 % de ocupación:
**50.000 asientos con 40.000 ventas confirmadas precargadas** (1 asiento por
pedido). Sobre el código previo a las correcciones
([`resumen_baseline_con_vendidas.md`](experimentos/03_analytics/resumen_baseline_con_vendidas.md)):

- Cada llamada a `listar_eventos` recorría los 40.000 pedidos históricos del
  `HashMap` bajo `Mutex<EstadoEvento>`, tardando **`188 µs`** (más de 7× lo que
  costaba recorrer el `Vec` de 50.000 asientos).
- Con **1 solo lector sin pausa**, el throughput de ventas de `MotorMutex` colapsó
  de **3.468.471 a 76 ventas/s (−100,0 %, p99 = `976,7 ms`)**.
- Incluso con **4 lectores a ritmo fijo (1 consulta/ms)** las ventas cayeron
  **−62,8 %** (`mutex`) y **−66,0 %** (`mpsc`).

### Corrección implementada

1. **Eliminación de pedidos confirmados en `Evento` (`reservas_activas`):**
   `Evento::confirmar` remueve la reserva cerrada y `Evento::contar_por_estado`
   recorre únicamente las reservas temporales activas ($O(|\text{reservas activas}|)$).
   Solo con este cambio, la lectura directa al motor bajó de **`188 µs` a
   `0,32 µs`** (~588× más rápida) y la caída a ritmo fijo desapareció.
2. **Desacople de lecturas con [`CacheAnalytics`](../src/concurrencia/cache_analytics.rs):**
   envuelve `ConsultarAnalytics` y `ListarEventos` en `SesionCliente` mediante una
   foto compartida [`FotoEventos`](../src/concurrencia/foto_eventos.rs)
   (`Arc<Vec<ResumenEvento>>` + `tomada_en: Instant`), sin hilos extra:
   - Dentro del TTL (`cache_analytics_ms = 250 ms` por defecto, configurable en
     `.ini` y `--cache-analytics-ms`, desactivable con `0`), los lectores solo
     toman `RwLock::read()`, clonan el `Arc` y sueltan el lock antes de serializar.
   - Al vencer el TTL, exactamente un lector gana el turno con
     `refrescando.compare_exchange(false, true, AcqRel, Acquire)` (*single-flight*,
     blindado contra pánicos con `catch_unwind`) y refresca contra el motor; el
     resto de los lectores concurrentes sigue sirviendo la foto anterior sin
     esperar.
   - La frescura de la foto se informa al cliente en el campo `edad_ms` de
     `AnalyticsResponseJson` y en la salida de `cliente_analytics`.

### Resultados antes vs. después (50.000 asientos, 40.000 vendidas previas)

| Escenario | Antes (`mutex` baseline) | Después solo `reservas_activas` | Después `desacoplado+cache(250ms)` |
| :--- | :--- | :--- | :--- |
| 0 lectores (base) | 3.468.471 ventas/s (p99 `9,7 µs`) | 3.365.595 ventas/s (p99 `9,7 µs`) | **3.504.399 ventas/s** (p99 `9,7 µs`) |
| 1 lector sin pausa | **76 ventas/s** (−100,0 %, p99 `977 ms`) | 2.593.725 ventas/s (−22,9 %, p99 `10,9 µs`) | **3.463.916 ventas/s (−1,2 %, p99 `9,7 µs`, 5,33 M consultas/s)** |
| 4 lectores (1/ms) | 1.288.820 ventas/s (−62,8 %, p50 cons. `192,6 µs`) | 3.479.240 ventas/s (+3,4 %, p50 cons. `0,70 µs`) | **3.421.890 ventas/s (−2,4 %, p50 cons. `0,26 µs`)** |
| 8 lectores sin pausa | **28 ventas/s** (−100,0 %, p99 `1,0 s`) | 912.592 ventas/s (−72,9 %, p99 `24,2 µs`) | **2.754.874 ventas/s (−21,4 %\*, p99 `12,6 µs`, 7,86 M consultas/s)** |

\* Con 8 lectores sin pausa + 4 vendedores hay 12 hilos girando al 100 % de CPU en
un procesador de 6 núcleos físicos / 12 hilos SMT (11,6 núcleos medios): la caída
residual es saturación de CPU, no bloqueo sobre `Evento`.

Detalle completo en [`docs/experimentos/03_analytics/reporte.md`](experimentos/03_analytics/reporte.md).

---

## 2. Consenso completo con 5 o más nodos

Sección reservada para documentar los cambios de consenso tipo Raft (`term`,
`commit_index`, `prev_log_index` y truncado de sufijos divergentes) al integrar
la rama correspondiente de `src/cluster/` y `src/persistencia/`.

---

## 3. Particionamiento de eventos entre nodos

Sección reservada para documentar el esquema de asignación de eventos por nodo
y enrutamiento de solicitudes al integrar la rama de sharding.

---

## 4. Eliminación del lock único del evento durante cualquier operación

### 4.1 Capa en memoria: `MotorDesacoplado` + `RegistroTickets` *lock-free* (completada)

En el diseño anterior (`MotorMutex`), un único `Mutex<EstadoEvento>` serializaba
asientos, reservas, tickets y validaciones en molinetes. Se implementó
[`MotorDesacoplado`](../src/concurrencia/motor_desacoplado.rs) (ya conectado en
[`MotorRecuperado`](../src/red/motor_recuperado.rs) y
[`nodo_backend`](../src/bin/nodo_backend.rs)), que separa ambos dominios por evento:

- **Asientos y `reservas_activas`:** `Mutex<Evento>` acotado únicamente a
  operaciones breves en RAM (`sugerir`, `reservar`, `confirmar`, `liberar`).
- **Tickets y molinetes ([`RegistroTickets`](../src/concurrencia/registro_tickets.rs)):**
  estructura **100 % *lock-free*** sin `unsafe` basada en arreglos contiguos por
  asiento (`estados: Vec<AtomicU8>`, `duenos: Vec<AtomicU64>`, `ingresados:
  AtomicUsize` — **9 bytes por asiento**):
  - `emitir` solo habilita desde `NO_EMITIDO` (`dueno.store(Relaxed)` seguido de
    `estado.store(EMITIDO, Release)` antes de soltar `Mutex<Evento>`), evitando
    reactivar tickets usados en replays.
  - `puede_ingresar` y `validar_ingreso` jamás tocan `Mutex<Evento>` ni alocan
    memoria (parseo canónico en cero alocaciones con validación de evento, rango
    `1..=N`, `PedidoId == 0` y rechazo de ceros a la izquierda, signos u overflow).
  - `validar_ingreso` consume con un único `compare_exchange(EMITIDO, USADO,
    AcqRel, Acquire)` garantizando exactamente un ganador entre N molinetes
    concurrentes; solo el ganador incrementa `ingresados`.
  - `listar_eventos` lee `tickets.ingresados()` **antes** de adquirir
    `Mutex<Evento>`, garantizando siempre `ingresados <= vendidos` por relación
    *happens-before*.

Resultados empíricos (100.000 llamadas, promedio de 5 corridas en Ryzen 5 5600):

| Escenario | Hilos | `MotorMutex` | `MotorMpsc` | **`MotorDesacoplado`** | Mejora sobre `mutex` |
| :--- | ---: | ---: | ---: | ---: | :--- |
| E1 (evento caliente) | 4 | 3.593.809 ops/s (p50 `0,29 µs`) | 486.516 ops/s | **5.481.383 ops/s** (p50 `0,24 µs`) | **+52,5 %** throughput, −52 % ctx vol. |
| E1 (evento caliente) | 16 | 2.172.869 ops/s (p50 `1,96 µs`) | 581.167 ops/s | **3.423.385 ops/s** (p50 `0,44 µs`) | **+57,5 %** throughput, p50 **4,5× menor** |
| E1 (evento caliente) | 64 | 2.184.331 ops/s (p50 `2,91 µs`, `12,8 MiB`) | 578.659 ops/s (`14,3 MiB`) | **3.426.010 ops/s** (p50 `0,44 µs`, `10,0 MiB`) | **+56,8 %** throughput, p50 **6,6× menor**, **−22 % RAM** |
| E2 (50 eventos) | 64 | 22.735.218 ops/s (p99 `3,75 µs`, `12,9 MiB`) | 768.556 ops/s (`27,5 MiB`) | **29.702.405 ops/s** (p99 `1,10 µs`, `9,9 MiB`) | **+30,6 %** throughput, p99 **−71 %**, **−23 % RAM** |

Sobre por qué se conservó `Mutex<Evento>` (y no `RwLock<Evento>`) para asientos:
una vez sacados los molinetes (*lock-free*) y analytics (`CacheAnalytics`), sobre
`Evento` solo quedan escrituras breves de nanosegundos y `sugerir_asientos`; para
secciones críticas tan cortas, `Mutex` evita el overhead y el riesgo de *writer
starvation* de `pthread_rwlock` en Linux.

Detalle completo en [`docs/experimentos/02_concurrencia/reporte.md`](experimentos/02_concurrencia/reporte.md).

### 4.2 Capa de persistencia (`MotorConWal`)

En el nodo con persistencia, `MotorConWal` (`src/persistencia/`) todavía retiene
un `Mutex` por evento durante `sync_data()` y la replicación TCP de quórum.
Liberar ese lock durante el I/O forma parte del cambio coordinado en la rama de
persistencia; el motor en memoria (`MotorDesacoplado`) ya está completamente
desacoplado y preparado para ese esquema.

---

## 5. Nota sobre idempotencia y eliminación de pedidos históricos

En la versión presentada inicialmente, `Evento` retenía indefinidamente todos los
pedidos confirmados en un `HashMap` para devolver `PedidoYaConfirmado` ante
reintentos. Esto tenía dos problemas señalados por la cátedra:

1. Mezclaba la idempotencia del cobro externo con el estado del inventario en
   memoria, haciendo crecer el `HashMap` sin límite con las ventas del evento.
2. Degradaba severamente las consultas de estado (`188 µs` con 40.000 ventas).

**Cambio aplicado en [`src/dominio/evento.rs`](../src/dominio/evento.rs) y
[`docs/diseno/04_reglas_dominio.md`](diseno/04_reglas_dominio.md):**

- `Evento` ahora mantiene únicamente `reservas_activas`: solo los pedidos
  temporales pendientes de confirmar o liberar.
- Al confirmar una venta, los asientos pasan a `Vendido`, se emiten los tickets y
  la entrada del pedido se elimina de `reservas_activas`.
- Se eliminó la variante muerta `ErrorReserva::PedidoYaConfirmado`: un reintento
  de `confirmar` sobre un pedido ya cerrado devuelve `ReservaNoVigente`, y
  `liberar` sobre un pedido cerrado o inexistente es *no-op* (`Ok(())`) sin tocar
  asientos `Vendido`.
- La idempotencia frente a reintentos de cobro y *failover* sigue resuelta donde
  corresponde: en el `transaccion_id` determinista (`TX-{evento}-P{pedido}`)
  junto al caché de idempotencia y modo `solo_consulta` de `mock_pagos`.

---

## 6. Claridad del modelo de concurrencia del sistema

Para despejar cualquier ambigüedad sobre los modelos usados en cada parte del
servidor (y por qué en la presentación convivían referencias a *mutex* y *actores*):

| Capa del sistema | Modelo de concurrencia | Componentes concretos |
| :--- | :--- | :--- |
| **Inventario y molinetes en RAM** | **Memoria compartida desacoplada + atómicos *lock-free*** | `MotorDesacoplado`: `Mutex<Evento>` por evento (asientos y `reservas_activas`) + `RegistroTickets` *lock-free* (molinetes). |
| **Analytics y cartelera** | **Foto compartida con refresco perezoso *single-flight*** | `CacheAnalytics` + `FotoEventos`: `RwLock<Option<FotoEventos>>` + `AtomicBool`, sin hilos extra. |
| **Plano de control del cluster** | **Modelo de actores** | `NodoControl` (hilo único dueño de `EstadoCluster` alimentado por canales `mpsc` de heartbeats y elección Chang-Roberts). |
| **Red de clientes** | **I/O asíncrono con contrapresión acotada** | `ServidorTcpAsync` (`Tokio` + `Semaphore(1024)` antes de `accept()`) + `spawn_blocking` hacia `SesionCliente`. |
| **Prototipos comparados (no usados en producción)** | **Líneas base históricas y test diferencial** | `MotorMutex` y `MotorMpsc` se conservan únicamente para reproducir los benchmarks comparativos y la suite diferencial. |

---

## 7. Cómo verificar estas correcciones

```bash
# Auditoría estricta de cátedra, formato, linter, tests completos y documentación
python3 scripts/auditar_reglas.py
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
cargo doc --no-deps

# Demo automática completa con analytics en vivo (16 verificaciones)
./scripts/demo.sh --auto --analytics-en-linea

# Reproducir benchmarks de analytics y concurrencia
cargo run --release --bin benchmark_analytics -- \
  --salida docs/experimentos/03_analytics/datos_crudos_post_correcciones.csv \
  > docs/experimentos/03_analytics/resumen_post_correcciones.md
./scripts/correr_benchmark_concurrencia.sh todo
```
