# Informe Final — Sistema Distribuido de Ticketing (Grupo BestEffort)

- **Materia:** Programación Concurrente — FIUBA (2026 2C)
- **Grupo:** BestEffort (Matias Ezequiel Dundic, Gerónimo Fanti, Oliverio Mourier)
- **Lenguaje y restricciones:** Rust `stable`, cero bloques `unsafe`, un `struct`/`enum` por archivo en `src/`, cero warnings de `cargo clippy` y `cargo doc`.
- **Correcciones post-defensa:** para revisar punto por punto los cambios aplicados tras la devolución de la cátedra, ver [`docs/informe_correcciones.md`](informe_correcciones.md).

---

## 1. Resumen del Sistema

Implementamos un sistema distribuido de venta de entradas para múltiples eventos con tolerancia a fallos, validación en molinetes, analíticas en vivo, notificaciones por mail y reportes impositivos batch.

Cada componente corre en su **propio proceso independiente** por CLI y se comunica exclusivamente por **sockets TCP (NDJSON)** y archivos de texto (`.ini`, `.jsonl`, `.log`, `.csv`):

- **`nodo_backend`**: nodo del cluster. Atiende clientes por TCP asíncrono (`Tokio`), ejecuta `MotorDesacoplado` + `CacheAnalytics`, persiste mediante el actor `EscritorWal` (*group commit*, sin locks en I/O), particiona eventos en shards determinísticos (`UbicacionShard`, `factor_replicacion = 3` por defecto), replica por grupo con `epoca`/`commit_seq` y `SyncWalLote`, corre el plano de control en anillo (heartbeats, Chang-Roberts y vista dinámica `(ronda, vivos)` con quórum de mayoría) y reconcilia compras huérfanas tras un failover de shard.
- **`mock_pagos`**: simulador TCP del procesador de pagos con latencia configurable, flags deterministas de rechazo/error, caché de idempotencia acotado (FIFO) y modo `solo_consulta` para reconciliar compras en vuelo sin cobrar doble.
- **`mock_mail`**: simulador TCP del servicio de correos con latencia y fallas configurables.
- **`cliente_analytics`**: terminal CLI que consulta métricas en vivo del cluster (local + *scatter-gather*, con modo tablero `--limpiar`).
- **`cliente_carga`**: generador de carga concurrente con pool acotado de workers (`256` hilos) y caché de líder por `evento_id` para probar contención sobre el mismo asiento, molinetes repetidos, ráfagas multi-evento y sobrecarga aleatoria.
- **`reporte_batch`**: proceso batch CLI que genera los reportes impositivos diario (ventas concretadas por evento) y mensual (operaciones con el procesador de pagos agrupadas por estado) en CSV o JSON.

---

## 2. Arquitectura y Flujo de una Compra

```mermaid
flowchart LR
    C["Clientes / Molinetes / Analytics"] <-->|"TCP NDJSON\n(NoSoyLider por shard)"| L["Líder del Shard\n(Tokio + MotorConWal)"]
    L <-->|"SyncWal / SyncWalLote (Quórum R/2+1)\nHeartbeats + Vista (ronda, vivos)"| F["Réplicas del Shard\n(Lecturas + Scatter-Gather)"]
    L <-->|"TCP NDJSON\n(sin locks)"| P["Mock Pagos\n(Idempotente)"]
    L -->|"Cola async\n(retries + backoff)"| M["Mock Mail"]
    L -.->|"EscritorWal + Logs Batch"| D[("Disco local")]
    D -.-> B["reporte_batch\n(Diario / Mensual)"]
```

Para no bloquear el servidor mientras se espera la red externa o el disco, toda compra usa un **protocolo de reserva en dos fases con TTL** y un pipeline **sin locks durante I/O**:

1. **Fase 1 (Reserva tentativa + WAL + quórum por shard):** `preparar` valida los asientos bajo un lock breve en RAM, los marca en estado tentativo (`PendienteReserva`) y **suelta el lock antes de todo I/O**. Luego `EscritorWal` persiste `Reservar` en lote (*group commit*), `ReplicadorCluster` lo replica en orden al grupo del shard esperando quórum $R_{\text{efectivo}} / 2 + 1$, y al confirmarse quórum `completar` pasa los asientos a `Reservado { pedido, vence }`.
2. **Fase 2 (Cobro externo, lento, sin locks):** `OrquestadorCompra` envía la solicitud a `mock_pagos` con un `transaccion_id` determinista (`TX-{evento}-P{pedido}`). Durante los 50–80 ms del cobro, otros clientes siguen comprando otros asientos sin bloqueo.
3. **Fase 3 (Confirmación o liberación):**
   - **Pago aprobado:** el mismo pipeline (`Confirmando → WAL → quórum → Vendido`) emite los tickets y encola el envío de mail en segundo plano (`NotificadorMailEnCola`).
   - **Pago rechazado:** se ejecuta `Liberar` (`Liberando → WAL → quórum → Libre`).
   - **Pago incierto (timeout o caída):** no se sabe si el cobro se hizo. El cliente recibe un error al instante y la reserva queda con su vencimiento (TTL). Solo se reconcilia con `mock_pagos` si cae el líder del shard (ver la sección 5); si no, al vencer el TTL el asiento puede revenderse.

---

## 3. Decisiones de Diseño y Evidencia Empírica

Todas las decisiones centrales se evaluaron con prototipos y benchmarks reproducibles:

### 3.1 Protocolo de red: NDJSON vs Protobuf

- **Evidencia:** [`docs/experimentos/01_protocolos/reporte.md`](experimentos/01_protocolos/reporte.md) y [`datos_crudos.csv`](experimentos/01_protocolos/datos_crudos.csv) (`benchmark_protocolo`).
- **Resultados:** en loopback con tramas típicas (~60 B JSON vs ~10 B Protobuf, ambas debajo del MTU de 1.500 B), los dos empatan en **~16–17 µs (>57.000 ops/s)**. Protobuf solo saca ventaja al superar el MTU (450 asientos en un mensaje: 25.800 vs 10.500 ops/s); con 10 ms de latencia de red emulada, ambos rinden idéntico (~98,6 ops/s).
- **Decisión:** **NDJSON sobre TCP crudo** como protocolo canónico por su rendimiento sobrado y auditabilidad directa desde consola (`nc`, logs `.jsonl`).

### 3.2 Concurrencia en memoria para eventos: evolución a `MotorDesacoplado`

- **Evidencia:** [`docs/experimentos/02_concurrencia/reporte.md`](experimentos/02_concurrencia/reporte.md) (390 corridas, 100.000 llamadas por corrida en Ryzen 5 5600 / Ubuntu 24.04).
- **Por qué descartamos `MotorMpsc` (actores por evento) y evolucionamos desde `MotorMutex`:**
  - En la comparación inicial, `MotorMutex` superó a `MotorMpsc` entre 4× y 48× por evitar el ida y vuelta de canales en operaciones de nanosegundos. Sin embargo, `MotorMutex` seguía protegiendo asientos y molinetes bajo un mismo `Mutex<EstadoEvento>`.
  - Para eliminar ese acoplamiento, implementamos **`MotorDesacoplado`**, que divide cada evento en dos dominios: `Mutex<Evento>` acotado a asientos y `reservas_activas` (eliminando el historial de pedidos confirmados), y **`RegistroTickets` 100 % *lock-free*** (arreglos atómicos `Vec<AtomicU8>` + `Vec<AtomicU64>` de 9 bytes por asiento) para `puede_ingresar` y `validar_ingreso`.
- **Resultados empíricos (100.000 llamadas):**
  - En evento caliente (E1) con 64 hilos: **`MotorDesacoplado`** alcanza **3,43 M ops/s** (p50 `0,44 µs`, `10,0 MiB`), frente a **2,18 M ops/s** de `MotorMutex` (p50 `2,91 µs`, `12,8 MiB`) y **579 k ops/s** de `MotorMpsc` (p50 `107,8 µs`). Reduce cambios de contexto voluntarios un **43 %** y CPU por llamada un **34 %**.
  - En 50 eventos repartidos (E2) con 64 hilos: **`MotorDesacoplado`** escala hasta **29,70 M ops/s** (p99 `1,10 µs`, `9,9 MiB`), +30,6 % sobre `MotorMutex` (**22,74 M ops/s**) y 38,6× sobre `MotorMpsc` (**769 k ops/s**, `27,5 MiB`).
- **Mapa claro de modelos de concurrencia del sistema:**
  - **Eventos en memoria:** `MotorDesacoplado` (`Mutex<Evento>` + `RegistroTickets` *lock-free*) + `CacheAnalytics` (foto compartida *single-flight*).
  - **Persistencia WAL y replicación:** actor `EscritorWal` (*group commit* FIFO) + `CoordinadorOrdenReplicacion` + `ReplicadorCluster` (1 worker TCP por par con `SyncWalLote`) + `GestorWal` con lecturas *lock-free*.
  - **Plano de control del cluster:** modelo de actores en `NodoControl` (hilo único + canales de heartbeats y elección Chang-Roberts con vista dinámica `(ronda, vivos)`).
  - **Red de clientes:** Tokio `async` + `spawn_blocking` hacia `SesionCliente`.
  - **`MotorMutex` y `MotorMpsc`:** se conservan únicamente como prototipos comparados y referencia de pruebas diferenciales.

### 3.3 Analytics, cartelera y eliminación del historial de pedidos

- **Evidencia:** [`docs/experimentos/03_analytics/reporte.md`](experimentos/03_analytics/reporte.md).
- **Hallazgo clave:** al medir un estadio al 80 % de ocupación (**50.000 asientos con 40.000 ventas confirmadas previas**), conservar todos los pedidos históricos en `Evento.pedidos` hacía que cada consulta tardara `188 µs` bajo el lock del evento, provocando inanición absoluta en `MotorMutex` (caída de **3,47 M a 76 ventas/s, −100,0 %**, p99 de `1 s`) y una pérdida de **−62,8 %** incluso a ritmo fijo (4 lectores × 1/ms).
- **Solución en dos capas:**
  1. **`Evento.reservas_activas`:** se eliminó el almacenamiento de pedidos ya confirmados; `Evento::confirmar` cierra la reserva y `contar_por_estado` pasa a $O(|\text{reservas activas}|)$, reduciendo la lectura directa de `188 µs` a **`0,32 µs`**.
  2. **`CacheAnalytics` (foto perezosa *single-flight*, sin hilos extra):** envuelve `ConsultarAnalytics` y `ListarEventos` en `SesionCliente` sirviendo un `Arc<Vec<ResumenEvento>>` con TTL configurable (`cache_analytics_ms = 250 ms` por omisión; `0` desactiva la caché) y reportando la frescura en `edad_ms`. Bajo 50.000 asientos y 40.000 vendidas, `desacoplado+cache(250ms)` sostiene **3,46 M ventas/s (−1,2 %)** con 1 lector sin pausa (**45.578×** frente al baseline) y **2,75 M ventas/s** (p99 `12,6 µs`, **7,86 M consultas/s**) con 8 lectores sin pausa, además de las **lecturas locales en Followers**.

### 3.4 Persistencia, WAL shardeado sin locks en I/O y consistencia

- **Diseño:** [`docs/diseno/09_reentrega_persistencia_quorum_sharding.md`](diseno/09_reentrega_persistencia_quorum_sharding.md) (evolución de [`06_guia_integracion_wal_backend.md`](diseno/06_guia_integracion_wal_backend.md)).
- **WAL shardeado por evento:** cada nodo mantiene `wal_evento_{id}.jsonl` y `epoca_evento_{id}.meta` únicamente para los eventos de sus shards dentro de `{dir_datos}/nodo_{id}/`, con secuencia estrictamente consecutiva (`seq = ultimo_seq + 1`), lectura en streaming *lock-free* y saneamiento automático de líneas truncadas por `kill -9`.
- **Cero locks durante I/O (`MotorConWal` + `EscritorWal`):** `MotorConWal` envuelve a `MotorDesacoplado` usando estados tentativos (`PendienteReserva`, `Confirmando`, `Liberando`, `ESTADO_VALIDANDO`) y el actor `EscritorWal` (*group commit* de hasta 64 escrituras locales por evento, respetando orden FIFO). Si no se alcanza quórum dentro del timeout, nunca se trunca ni reutiliza `seq` (`ErrorReserva::OperacionIncierta`); si falla `escribir_local`, se descarta el estado tentativo en RAM.

### 3.5 Cluster, sharding por evento, quórum y tolerancia a fallos

- **Diseño:** [`docs/diseno/07_diseno_plano_control_cluster.md`](diseno/07_diseno_plano_control_cluster.md), [`docs/diseno/09_reentrega_persistencia_quorum_sharding.md`](diseno/09_reentrega_persistencia_quorum_sharding.md) y [`docs/desarrollo/11_vista_dinamica_y_cache_lider.md`](desarrollo/11_vista_dinamica_y_cache_lider.md).
- **Plano de control en anillo con vista dinámica `(ronda, vivos)`:** heartbeats periódicos (`1 s`, timeout `3 s`) y elección **Chang-Roberts** propagando los nodos alcanzables en `vivos`. Solo se instala un `Coordinador` si la lista cumple mayoría estricta (`UbicacionShard::tiene_quorum_vista`), evitando *split-brain*. En `nodo_backend`, una caída confirmada por `MonitorHeartbeat` (`MiembroCaidoHeartbeat`) de cualquier miembro en `vivos` dispara elección para recomputar la vista y hacer failover del shard que lideraba.
- **Sharding determinístico por evento (`UbicacionShard`):** cada evento se asigna a $R_{\text{efectivo}} = \min(R, N)$ réplicas consecutivas (`factor_replicacion = 3` por defecto); el líder del shard es la primera réplica viva. Las escrituras sobre eventos ajenos responden `NoSoyLider { lider_id, direccion, evento_id }` (que `ClienteCarga` sigue y cachea por evento), mientras que `ListarEventos` y `ConsultarAnalytics` combinan resúmenes locales con *scatter-gather* (`PedirResumen`) solo para los eventos que el nodo no replica.
- **Consistencia con $N \ge 5$ nodos sin Raft:** separación persistido (`ultimo_seq`) vs. comprometido (`commit_seq`, `AvanzarCommit`), *fencing* por `epoca` persistida atómicamente, idempotencia por `(seq, epoca)` con truncado de sufijo no comprometido (`Divergencia`), *catch-up* histórico (`PedirSync`) y replicación ordenada por turno con *batching* (`SyncWalLote`, 1 RTT + 1 `fsync` por lote).
- **Barrera de promoción y reconciliación de huérfanas por shard:** al cambiar la vista, si el nodo pasa a liderar nuevos shards (`liderazgo_recien_asumido`), la barrera `promoviendo` (`AtomicUsize`) rechaza escrituras transitoriamente mientras absorbe registros faltantes de las réplicas vivas del shard, compromete pendientes locales y ejecuta `ResolutorHuerfanas` contra `mock_pagos` en modo `solo_consulta = true` (revisando primero el historial del WAL).

### 3.6 Notificaciones por mail y reportes impositivos

- **Mails asíncronos no bloqueantes:** `NotificadorMailEnCola` desacopla el envío de la venta mediante una cola acotada y workers en segundo plano con reintentos y *backoff* exponencial acotado. Si el servicio de mail está caído, la compra igual se confirma y los fallos definitivos se persisten en `mails_fallidos_nodo_{id}.jsonl`.
- **Reportes batch (`reporte_batch`):** cada venta confirmada y cada cobro resuelto se registran en archivos JSONL rotados por fecha/mes (`LoggerBatch`), tolerando líneas truncadas al cierre. `ProcesadorBatch` consolida totales e impuestos por evento (con precios configurables por evento en el `.ini`) y por estado de pago.

### 3.7 Concurrencia de red y estabilidad bajo carga

- **`ServidorTcpAsync` (`Tokio`):** atiende cada conexión en una tarea Tokio liviana sin límite artificial de conexiones, con timeouts de I/O de `60 s`, tope de `64 KiB` por línea y apagado ordenado ante `SIGINT`/`SIGTERM`.
- **`ClienteCarga`:** usa un pool acotado de `256` workers con cursor atómico para despachar ráfagas de miles de clientes sin agotar `RLIMIT_NPROC`.

---

## 4. Verificación, Demos y Uso de IA

- **Suite automatizada y CI:** todas las ramas se validan con `pre-commit` y GitHub Actions ejecutando auditoría de reglas de cátedra (`0 unsafe`, 1 tipo por archivo), `cargo fmt`, `cargo clippy --all-targets -- -D warnings`, `cargo doc --no-deps`, `markdownlint-cli2` y tests unitarios y de integración (incluyendo pruebas diferenciales `MotorMutex` vs `MotorMpsc` vs `MotorDesacoplado`, failover de shards, WAL sin locks, quórum con $N \ge 5$, mocks y scripts).
- **Demos reproducibles en 4 terminales:** [`scripts/demo.sh`](../scripts/demo.sh) (8 pasos: camino feliz multi-evento con precios distintos, 100 clientes por la misma entrada, 100 molinetes con el mismo ticket, ráfaga de 150 compras, fallas de pagos y mail, caída del líder de shard con `kill -9` en medio de un cobro + reconciliación de huérfanas, reinicio con WAL y reportes impositivos) y [`scripts/demoMultiplesEventos.sh`](../scripts/demoMultiplesEventos.sh) (cluster de 5 nodos, compras en paralelo y sobrecarga aleatoria). Guía operativa en [`docs/desarrollo/08_guia_demo_presentacion.md`](desarrollo/08_guia_demo_presentacion.md).
- **Uso documentado de IA:** todas las sesiones relevantes de diseño, implementación, auditoría y correcciones del equipo están registradas en [`docs/prompts/`](prompts/) (registros `#01` a `#14`).

---

## 5. Limitaciones Conocidas y Trabajo Futuro

**Cobros inciertos.** Si el servicio de pagos no responde (timeout o caída), el sistema no puede saber si el cobro se hizo. El cliente recibe un error y la reserva queda con su TTL (120 s por defecto). La única reconciliación existente es `ResolutorHuerfanas`, que consulta a `mock_pagos` con `solo_consulta` y confirma o libera cada reserva en vuelo, pero **solo corre cuando un nodo es promovido a líder de shard**. De ahí salen dos limitaciones:

1. **Sin failover, el cobro incierto nunca se reconcilia.** No hay un reintento periódico ni uno al vencer el TTL: nadie vuelve a consultar el pago. Si el cobro se hizo, el cliente queda cobrado sin entrada y, pasado el TTL, el asiento puede venderse a otro (el vencimiento es perezoso y no se registra en el WAL).
2. **Con failover, la reconciliación puede no alcanzar y no hay reembolso.** El protocolo de pagos solo tiene cobrar y consultar. Si la consulta dice "aprobado" pero el asiento ya fue tomado, la reserva queda sin resolver (`pendientes`) y no se puede devolver el dinero. Además, `solo_consulta` supone que el servicio de pagos recuerda sus transacciones, como uno real, pero `mock_pagos` guarda su caché de idempotencia solo en memoria (aunque anota cada cobro en su log): si se reinicia responde "no registrada" y el resolutor libera la reserva aunque el cobro se haya hecho.

El camino de evolución es un estado explícito de "cobro pendiente de resolver" en el WAL, un reintento periódico de la consulta que no libere el asiento hasta tener una respuesta firme, y una operación de reembolso. En el mock bastaría con cargar su log al arrancar.

**Frescura acotada de analytics y batch síncrono.** `CacheAnalytics` sirve fotos con una frescura acotada por `cache_analytics_ms` (`250 ms` por omisión, configurable o desactivable con `0`), y `LoggerBatch` aún ejecuta `sync_data` por venta/pago bajo `Mutex` (un actor con *group commit* similar a `EscritorWal` sería la evolución natural si los logs batch se volvieran cuello de botella).

---

## 6. Índice de Artefactos de Referencia

- Informe de correcciones post-defensa: [`docs/informe_correcciones.md`](informe_correcciones.md)
- Arquitectura y decisiones iniciales: [`docs/diseno/01_arquitectura_y_decisiones_diseno.md`](diseno/01_arquitectura_y_decisiones_diseno.md)
- Persistencia sin locks, consistencia $N \ge 5$ y sharding: [`docs/diseno/09_reentrega_persistencia_quorum_sharding.md`](diseno/09_reentrega_persistencia_quorum_sharding.md)
- Vista dinámica `(ronda, vivos)` y caché de líder: [`docs/desarrollo/11_vista_dinamica_y_cache_lider.md`](desarrollo/11_vista_dinamica_y_cache_lider.md)
- Plano de control del cluster: [`docs/diseno/07_diseno_plano_control_cluster.md`](diseno/07_diseno_plano_control_cluster.md)
- Mejoras aplicadas y limitaciones: [`docs/diseno/08_mejoras_y_limitaciones_conocidas.md`](diseno/08_mejoras_y_limitaciones_conocidas.md)
- Mapa técnico y sincronización del sistema: [`docs/desarrollo/09_mapa_tecnico_del_sistema.md`](desarrollo/09_mapa_tecnico_del_sistema.md)
- Guía de demos en vivo: [`docs/desarrollo/08_guia_demo_presentacion.md`](desarrollo/08_guia_demo_presentacion.md)
- Experimentos: [`01_protocolos`](experimentos/01_protocolos/reporte.md), [`02_concurrencia`](experimentos/02_concurrencia/reporte.md), [`03_analytics`](experimentos/03_analytics/reporte.md)
- Registros de IA: [`docs/prompts/`](prompts/)
