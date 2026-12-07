# Guía de Integración Pendiente para el Equipo (Reentrega)

> [!NOTE]
> Documento histórico de coordinación interna. Todos los puntos de integración
> descriptos aquí (vista dinámica `(ronda, vivos)` en `NodoControl`, promoción
> por shard, caché de líder en `ClienteCarga`, replicación ordenada con
> `SyncWalLote` y pruebas de punta a punta) fueron completados e integrados.
> Ver [`docs/informe_correcciones.md`](../informe_correcciones.md) y
> [`docs/desarrollo/11_vista_dinamica_y_cache_lider.md`](11_vista_dinamica_y_cache_lider.md).

Este documento resume en formato directo qué quedó implementado en la rama
`reentrega-persistencia-cluster` y qué piezas puntuales faltan integrar por
**Oliverio** y **Gero**. Incluye un mapa acotado de los archivos tocados en cada
área para que puedan revisar solo lo relevante sin marearse con el diff completo.

---

## 1. Resumen en 1 Minuto: Qué Cambió y Por Qué

1. **Cero locks de evento durante I/O de disco o red:**
   - Antes `MotorConWal` retenía un `Mutex` por evento durante `sync_data` y el
     quórum TCP. Ahora el motor en memoria marca el recurso en estado tentativo
     bajo un lock corto (o CAS atómico en molinetes), lo suelta, un actor
     dedicado (`EscritorWal`) persiste con *group commit* y `ReplicadorCluster`
     replica sin ningún lock de dominio tomado.
   - `GestorWal` pasó a ser solo lectura en streaming (no bloquea `PedirSync`).
2. **Consistencia con 5 o más nodos sin implementar Raft:**
   - Las réplicas persisten cada `SyncWal` en disco pero solo aplican en RAM
     hasta el `commit_seq` anunciado por el líder del shard.
   - Si no hay quórum dentro del timeout, el líder no trunca ni reutiliza `seq`:
     responde `ErrorReserva::OperacionIncierta`.
   - Cada registro lleva `epoca` (ronda de vista) con *fencing* persistido en
     `epoca_evento_{id}.meta`. Al reincorporarse un nodo con sufijo divergente,
     recibe `Divergencia` y reconstruye solo ese evento.
3. **Sharding determinístico por evento (`R` configurable, 3 por defecto):**
   - `UbicacionShard` asigna $R_{\text{efectivo}} = \min(R, N)$ réplicas por
     evento sobre el anillo (`evento_id % N`). Cada nodo carga y persiste solo
     sus eventos.
   - `PedidoId` pasa a ser independiente por evento.
   - `ListarEventos` y `ConsultarAnalytics` juntan resúmenes locales
     (`CacheAnalytics`) y remotos (`PedirResumen`) con timeout acotado.

### Mapa rápido: qué archivos toqué en sus áreas

| Área | Archivos modificados / nuevos | Qué se tocó exactamente |
| :--- | :--- | :--- |
| **Gero (Dominio y Motores)** | `src/dominio/{estado_asiento,evento,reserva_activa,operacion_motor,preparacion,motor_transaccional}.rs`<br>`src/concurrencia/{registro_tickets,motor_desacoplado,motor_mutex}.rs` | Estados tentativos (`PendienteReserva`, `Confirmando`, `Liberando`, `ESTADO_VALIDANDO`), `ReservaActiva` + `ultimo_pedido` en `Evento` y trait `MotorTransaccional`. |
| **Oliverio (Cluster y Red)** | `src/cluster/{ubicacion_shard,estado_cluster,mensaje_control,respuesta_control,servidor_control,sincronizador_wal,replicador_cluster}.rs`<br>`src/protocolo/respuesta_servidor.rs`<br>`src/red/{sesion_cliente,config_red,aplicador_wal_nodo}.rs`<br>`src/bin/nodo_backend.rs` | `UbicacionShard`, `EstadoCluster::ids_vivos()` (puente temporal), `AvanzarCommit`, `Divergencia`, `PedirResumen`, `NoSoyLider` con `evento_id`, y carga parcial de eventos. |

---

## 2. Qué Queda Pendiente para Oliverio (Plano de Control y Clientes)

### 2.1 Vista dinámica `(ronda, vivos)` en `Eleccion` y `Coordinador`

Hoy `EstadoCluster::ids_vivos()` (`src/cluster/estado_cluster.rs`) devuelve todos
los miembros configurados como puente temporal para no romper los tests existentes
de `NodoControl`. Lo que falta conectar es:

1. **Agregar `vivos: Vec<u32>` al protocolo de control:**
   - En `src/cluster/mensaje_control.rs`, sumar `#[serde(default)] vivos: Vec<u32>`
     a `MensajeControl::Eleccion` y `MensajeControl::Coordinador`.
2. **Juntar nodos vivos en el anillo (`src/cluster/nodo_control.rs`):**
   - Al propagar `Eleccion`, cada nodo agrega su `id_propio` a `vivos` si no
     estaba.
   - Al cerrar la vuelta, publicar `(ronda, vivos)` en `Coordinador` solo si
     `UbicacionShard::tiene_quorum_vista(&vivos)` es `true` (mayoría estricta).
   - Guardar `vivos: Vec<u32>` en `EstadoCluster` y hacer que
     `EstadoCluster::ids_vivos()` devuelva esa vista real.
3. **Promoción por shard en `src/bin/nodo_backend.rs`:**
   - Hoy el observador de `NodoControl` dispara la promoción (`promoviendo`,
     `sincronizar_con_pares`, `comprometer_pendientes_locales`,
     `ResolutorHuerfanas`) solo cuando cambia el `lider` global.
   - Con la vista dinámica `(ronda, vivos)`, disparar esa misma rutina cada vez
     que cambie la vista y el nodo local pase a ser
     `ubicacion.lider(evento_id, &vivos)` de algún evento nuevo, actualizando
     `motor_wal.actualizar_epoca(ronda)`.
4. **Limpieza opcional de `mejor_seq` en `Eleccion`:**
   - `nodo_backend` ya no pasa `total_seq` a `NodoControl`. Si querés
     simplificar `Eleccion`, se puede retirar `mejor_seq` y su test unitario en
     `nodo_control.rs`.

### 2.2 Caché de líder por `evento_id` en clientes (opcional)

- `RespuestaServidor::NoSoyLider` ya incluye `evento_id: Option<u32>` (solo se
  serializa cuando existe) y `pedir_al_lider` ya sigue `direccion: Some(...)`, así
  que los clientes ya funcionan sin cambios.
- Como optimización opcional, en `src/red/cliente_carga.rs` se puede cachear la
  última dirección de líder por `evento_id` para evitar redirecciones repetidas en
  ráfagas multi-evento.

---

## 3. Qué Queda Pendiente para Gero (Dominio y Benchmarks)

### 3.1 Revisión de compatibilidad con `CacheAnalytics` y benchmarks

- Revisar en `src/dominio/evento.rs` y `src/concurrencia/motor_desacoplado.rs`
  que los nuevos estados tentativos (`PendienteReserva`, `Confirmando`,
  `Liberando`) mantengan las invariantes esperadas en `contar_por_estado` y
  `CacheAnalytics`.

### 3.2 Benchmark comparativo antes/después (WAL + replicación)

- Correr el experimento de latencia (`p50`/`p99`) y *throughput* sobre un mismo
  evento con WAL + replicación comparando el esquema anterior (lock retenido
  durante `fsync` + RTT) frente al pipeline actual con *group commit*, y guardar
  la tabla de resultados en `docs/experimentos/`.

---

## 4. Cierre Conjunto Antes de Entregar

1. Una vez integrada la vista dinámica `(ronda, vivos)`, correr una prueba E2E
   con 5 procesos reales (`configs/cluster_5_nodos.ini` con
   `factor_replicacion = 3`) verificando sharding, failover de un shard y
   *scatter-gather* en `cliente_analytics`.
2. Actualizar `docs/informe_final.md` y
   `docs/diseno/08_mejoras_y_limitaciones_conocidas.md` incorporando los cambios
   de reentrega y los resultados del benchmark.
