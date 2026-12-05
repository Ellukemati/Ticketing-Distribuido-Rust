# Reentrega: Persistencia sin Locks en I/O, Consistencia con N ≥ 5 y Sharding por Evento

Este documento describe de forma directa los cambios de arquitectura implementados
en la rama `reentrega-persistencia-cluster` para resolver las correcciones de la
primera entrega: eliminar los locks de evento durante I/O de disco y red, corregir
la divergencia con 5 o más nodos sin implementar Raft, y particionar los eventos
entre los nodos del cluster.

---

## 1. Cero Locks de Dominio Durante I/O de Disco o Red

### Problema que corregimos

- `MotorConWal` mantenía tomado un `Mutex` por evento mientras ejecutaba
  `write_all` + `sync_data` en disco y mientras esperaba los ACKs de replicación
  por red. Cualquier otra operación sobre ese evento quedaba bloqueada detrás del
  disco y de la red.
- `GestorWal` retenía `Mutex<WalEvento>` durante `sync_data`, haciendo esperar
  también a las lecturas de catch-up (`PedirSync`).
- Si la mutación en memoria fallaba después de escribir el WAL, RAM y disco
  quedaban desincronizados.

### Cómo funciona ahora (estado tentativo + actor escritor con *group commit*)

**Invariante central:** un recurso (asiento, reserva o ticket) en estado tentativo
no puede ser tocado por ninguna otra operación hasta comprometerse o descartarse.
Por eso, dos operaciones en vuelo sobre el mismo evento jamás comparten recursos y
**conmutan** en el WAL: su orden relativo en disco no cambia el resultado final.

```mermaid
sequenceDiagram
    participant W as Worker
    participant M as MotorTransaccional
    participant E as EscritorWal (actor)
    participant R as ReplicadorCluster
    participant C as AplicadorCommits
    W->>M: preparar(op) [lock corto o CAS]
    M-->>W: Preparacion (recurso en estado tentativo)
    W->>E: EscribirLocal (sin locks de dominio)
    E->>E: group commit (asigna seq + epoca, 1 fsync por lote)
    E-->>W: RegistroWalEvento + commit_seq previo
    W->>R: replicar_con_commit (sin locks de dominio)
    R-->>W: Quórum alcanzado
    W->>C: completar_hasta(evento, seq) [lock corto, infalible]
```

### Componentes principales

- **Estados tentativos en el dominio:** `EstadoAsiento` suma `PendienteReserva`,
  `Confirmando` y `Liberando` (`src/dominio/estado_asiento.rs`), y
  `RegistroTickets` suma `ESTADO_VALIDANDO` mediante CAS atómico sin locks
  (`src/concurrencia/registro_tickets.rs`).
- **Metadatos de reserva en `Evento`:** `Evento` guarda `ReservaActiva`
  (`asientos`, `vence`, `cliente_id`, `monto`) y su propio contador
  `ultimo_pedido`, eliminando el mapa duplicado de reservas en `MotorConWal`.
- **Contrato `MotorTransaccional`** (`src/dominio/motor_transaccional.rs`):
  separa `preparar` (valida y marca estado tentativo), `completar` (infalible),
  `descartar` y `aplicar_comprometido`. Implementado en `MotorDesacoplado` y
  `MotorMutex`.
- **Actor `EscritorWal` con *group commit*** (`src/persistencia/escritor_wal.rs`):
  único dueño de los archivos `WalEvento` (sin `Mutex<WalEvento>`). Agrupa hasta
  64 escrituras pendientes por pasada y ejecuta un único `write_all` + `sync_data`
  por evento en el lote.
- **Lecturas *lock-free* en `GestorWal`** (`src/persistencia/gestor_wal.rs`):
  `leer_evento`, `leer_desde_seq`, `ultimo_seq`, `registros_faltantes_filtrados` y
  `consultar_estado_compra` leen en streaming sin esperar al `fsync`.
- **Consulta histórica desde WAL (`EstadoCompraWal`):** permite a
  `ResolutorHuerfanas::resolver_con_wal` resolver compras huérfanas consultando
  el WAL sin conservar pedidos ya vendidos en `Evento`.

---

## 2. Consistencia con 5 o Más Nodos (sin Implementar Raft)

### Problema que corregimos

En un cluster de 5 nodos (quórum = 2 ACKs de réplicas), si solo una réplica
contestaba ACK antes del timeout, el líder truncaba su WAL y reutilizaba el mismo
`seq` para la siguiente compra. Esa réplica ya había aplicado el `seq` viejo en
RAM y disco, descartaba el nuevo registro por idempotencia basada solo en `seq` y
quedaba divergente para siempre.

### Reglas del nuevo protocolo de replicación

1. **Persistir en disco no es aplicar en RAM:** `SyncWal` incluye `commit_seq` y
   `AvanzarCommit` propaga avances cuando no hay tráfico nuevo. Cada réplica
   persiste en disco y responde `Ack`, pero solo aplica en RAM los registros con
   `seq <= commit_seq`. `RegistrosSync` también incluye `commits` para avanzar
   registros ya persistidos durante el catch-up.
2. **El líder nunca revoca un registro enviado ni reutiliza `seq`:** si no se
   alcanza quórum dentro del timeout, el líder no trunca su WAL ni reutiliza ese
   número de secuencia; responde `ErrorReserva::OperacionIncierta` y el registro
   queda pendiente hasta comprometerse o resolverse al cambiar el líder.
3. ***Fencing* por época:** cada `RegistroWalEvento` lleva `epoca` (la ronda de
   vista del cluster). Cada evento persiste su `epoca_maxima` en
   `epoca_evento_{id}.meta` y rechaza `SyncWal`/`AvanzarCommit` de épocas viejas
   con `ErrorPersistencia::EpocaObsoleta`.
4. **Idempotencia por `(seq, epoca)`:** en el sufijo no comprometido
   (`seq > commit_seq`), si llega el mismo `seq` con una época mayor, la réplica
   trunca desde ese `seq` (que nunca tocó RAM) y acepta el nuevo registro.
5. **Reincorporación con `Divergencia`:** `PedirSync` envía
   `(ultimo_seq, epoca_ultimo)` por evento. Si el líder del shard tiene una época
   estrictamente mayor sobre un sufijo divergente, responde
   `RespuestaControl::Divergencia { evento_id, commit_seq }`; la réplica trunca
   hasta `commit_seq` y reconstruye en RAM solo ese evento.
6. **Catch-up al asumir un nuevo líder:** dentro de la barrera `promoviendo`, el
   nuevo líder absorbe registros faltantes de las réplicas vivas y ejecuta
   `comprometer_pendientes_locales` antes de atender clientes.
7. **Elección desacoplada de `total_seq`:** `nodo_backend` deja de pasar
   `wal.total_seq()` a `NodoControl`, evitando que una réplica con registros no
   comprometidos sea favorecida en la elección.

> [!NOTE]
> Este diseño no implementa Raft (`RequestVote`, timeouts aleatorios ni elección
> por log): conserva la elección Chang-Roberts en anillo y suma únicamente
> separación entre persistido y comprometido, no reutilización de `seq` y
> *fencing* por época.

---

## 3. Sharding Determinístico por Evento

- **Asignación por anillo (`src/cluster/ubicacion_shard.rs`):** con los nodos
  ordenados por `id`, cada evento tiene $R_{\text{efectivo}} = \min(R, N)$
  réplicas consecutivas empezando en `evento_id % N` (`R = 3` por defecto,
  configurable vía `[cluster] factor_replicacion` o `--factor-replicacion`). El
  **líder del shard** es la primera réplica del grupo presente en la vista de
  nodos vivos.
- **Carga parcial y replicación por grupo:** cada nodo carga en memoria y persiste
  en disco únicamente los eventos donde es réplica. `ReplicadorCluster::con_sharding`
  replica solo a las réplicas del grupo del evento con quórum
  $R_{\text{efectivo}}/2 + 1$.
- **`PedidoId` por evento:** cada `Evento` mantiene su propio contador de pedidos
  reconstruido desde su WAL, evitando colisiones de `TX-{evento}-P{pedido}` cuando
  conviven varios líderes de shard en paralelo.
- **`PedirSync` filtrado y redirección con `evento_id`:** `PedirSync` filtra por
  los eventos asignados al nodo y `RespuestaServidor::NoSoyLider` incluye el
  `evento_id` para redirigir directo al líder de ese shard.
- **Listado y analytics (*scatter-gather* con `PedirResumen`):** `SesionCliente`
  combina los resúmenes locales (desde `CacheAnalytics`) con `PedirResumen`
  enviado a los líderes remotos con timeout acotado, marcando `[no disponible]`
  si el líder de algún shard no responde.

---

## 4. Tests de Regresión

En `tests/test_reentrega_persistencia_cluster.rs`:

- `disco_lento_no_bloquea_lecturas_en_ram_ni_lecturas_del_wal`
- `escenario_corrector_5_nodos_un_solo_ack_no_diverge_y_converge`
- `epoca_vieja_es_rechazada_por_fencing`
- `lider_depuesto_trunca_sufijo_divergente_y_queda_igual_al_nuevo_lider`
- `sharding_failover_de_shard_scatter_gather_y_redireccion`
- `consulta_estado_compra_desde_wal_y_resolutor_idempotente`
