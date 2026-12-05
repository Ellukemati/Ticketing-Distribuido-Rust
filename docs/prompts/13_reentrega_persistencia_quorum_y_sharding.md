# Registro de Interacción con IA #13 - Reentrega: Persistencia sin Locks en I/O, Consistencia con N ≥ 5 y Sharding por Evento

- **Fecha**: 2026-12-04
- **Integrante(s)**: Matias Ezequiel Dundic
- **Componente / Decisión**: Persistencia WAL (`EscritorWal`, `MotorConWal`,
  `GestorWal`), Consistencia con $N \ge 5$ (`epoca`, `commit_seq`, *fencing*,
  `Divergencia`) y Sharding por evento (`UbicacionShard`, `ReplicadorCluster`,
  `PedirResumen`)
- **Modelo / Herramienta utilizada**: Asistente de IA en IDE sobre rama
  `reentrega-persistencia-cluster`

---

## 1. Contexto y Objetivo de la Consulta

Tras las correcciones recibidas en la primera entrega del TP, el equipo dividió el
trabajo de reentrega y me correspondieron tres ejes principales sobre la capa de
persistencia y replicación:

1. **Eliminar la retención de locks de evento durante I/O:** `MotorConWal` retenía
   un `Mutex` por evento durante `sync_data` y la espera de quórum por TCP, y
   `GestorWal` retenía `Mutex<WalEvento>` bloqueando lecturas de catch-up.
2. **Resolver la divergencia con 5 o más nodos sin implementar Raft:** evitar que
   un fallo de quórum dejara a una réplica con un registro aplicado en RAM y con
   el mismo `seq` reutilizado por el líder.
3. **Particionar los eventos por shard entre los nodos del cluster:** evitar que
   todos los nodos carguen y repliquen el 100 % de los eventos, manteniendo un
   factor de replicación configurable (`R = 3` por defecto) y compatibilidad con
   clusters de 2 nodos.

---

## 2. Prompts Utilizados

### Prompt 1 (análisis de alternativas y diseño sobre el código actual)

```text
Necesito ayuda para planificar e implementar las correcciones de reentrega en
mis módulos (persistencia WAL, replicación con quórum y sharding por evento).
Antes de escribir código, revisá src/persistencia/, src/cluster/,
src/dominio/motor_reserva.rs y src/bin/nodo_backend.rs, y proponeme alternativas
de diseño para:
1. Sacar todo I/O de disco y de red fuera del Mutex del evento en MotorConWal.
2. Resolver la divergencia en clusters de 5 o más nodos sin implementar Raft.
3. Diseñar sharding por evento con factor de replicación configurable,
   respetando AGENTS.md y la integración con el PR #13 (MotorDesacoplado y
   CacheAnalytics).
```

### Prompt 2 (definición de semántica ante falta de quórum, factor de replicación y analytics)

```text
Qué implica responder "Incierto" cuando no se alcanza quórum frente a rechazar
de antemano? Si el líder sigue reintentando los envíos a las réplicas, cómo se
acotan los timeouts y la cola para que no bloquee al cliente ni crezca sin
límite? Además, hagamos configurable el factor de replicación (3 por defecto)
sin romper el mínimo de 2 nodos, y combinemos CacheAnalytics con scatter-gather
para listado y analytics.
```

### Prompt 3 (implementación modular, tests de regresión y auditoría posterior)

```text
Ya creé la rama reentrega-persistencia-cluster desde main con el PR #13
mergeado. Implementá las correcciones de persistencia sin locks en I/O,
consistencia con época y commit_seq, y sharding determinístico por evento, con
tests de regresión para el escenario de 5 nodos, disco lento y failover de
shard. Después auditá los comentarios, la terminología (líder/réplica), posibles
optimizaciones en el hot path y la documentación de integración para el equipo.
```

---

## 3. Resumen de la Respuesta / Propuesta de la IA

1. **Pipeline transaccional sin locks en I/O:** estados tentativos en
   `EstadoAsiento` (`PendienteReserva`, `Confirmando`, `Liberando`) y
   `RegistroTickets` (`ESTADO_VALIDANDO` lock-free), metadatos `ReservaActiva` y
   `ultimo_pedido` en `Evento`, trait `MotorTransaccional` en `MotorDesacoplado`
   y `MotorMutex`, actor `EscritorWal` con *group commit* (sin `Mutex<WalEvento>`),
   `SeguidorCommit`, `AplicadorCommits`, lecturas *lock-free* en `GestorWal` y
   consulta `EstadoCompraWal` desde el WAL para `ResolutorHuerfanas`.
2. **Consistencia con $N \ge 5$ sin Raft:** `epoca` y `commit_seq` en
   `RegistroWalEvento` / `SyncWal`, `AvanzarCommit`, `commits` en `RegistrosSync`,
   `OperacionIncierta` sin reutilizar `seq`, *fencing* persistido en
   `epoca_evento_{id}.meta`, idempotencia por `(seq, epoca)` con truncado de
   sufijo no comprometido y mensaje `Divergencia` con reconstrucción de un único
   evento en `SincronizadorWal`.
3. **Sharding determinístico por evento:** `UbicacionShard` con
   $R_{\text{efectivo}} = \min(R, N)$, carga parcial de eventos en `nodo_backend`,
   replicación por grupo en `ReplicadorCluster`, `PedidoId` por evento,
   `PedirSync` filtrado, `NoSoyLider` con `evento_id` y *scatter-gather*
   (`PedirResumen`) en `SesionCliente` y `ServidorControl`.

---

## 4. Análisis Crítico, Errores y Correcciones de los Alumnos

> [!IMPORTANT]
> Durante la revisión del código y los tests de regresión se detectaron y
> corrigieron cinco puntos concretos (tres de protocolo y dos de rendimiento /
> claridad).

- **Problemas detectados en las primeras versiones:**
  1. **Detección de `Divergencia` sin verificar autoridad por época:** la primera
     versión de `GestorWal::detectar_divergencia` devolvía `Some(0)` si el nodo
     consultado no tenía archivo WAL, provocando que un nodo atrasado ordenara
     truncar al nuevo líder en el test multi-evento.
  2. **`RegistrosSync` vacío no propagaba `commit_seq`:** en el escenario de 5
     nodos con 1 solo ACK, la réplica que ya tenía los registros en disco no
     aplicaba en RAM al reconectarse porque `RegistrosSync` volvía vacío sin
     anunciar el nuevo `commit_seq`.
  3. **Dos escaneos completos de disco por cada `SyncWal`:** `MotorConWal`
     llamaba dos veces a `wal.ultimo_seq()` (que abre y escanea el archivo WAL)
     alrededor de cada `aplicar_replicado`, y `EscritorWal` clonaba el payload de
     cada escritura antes de pasarla a `registrar_lote`.
  4. **Incompatibilidad con la semántica del PR #13:** `confirmar_reserva`
     repetida ahora devuelve `ReservaNoVigente`, lo que requería adaptar
     `ResolutorHuerfanas` consultando el historial en el WAL (`EstadoCompraWal`).
  5. **Terminología inconsistente y etiquetas internas:** varios comentarios y
     docs mezclaban `primario`/`secundario` con `líder`/`réplica` y conservaban
     etiquetas internas del plan de trabajo.
- **Correcciones y mejoras aplicadas:**
  1. Se restringió `detectar_divergencia` a disparar `Divergencia` únicamente
     cuando el nodo consultado posee época estrictamente mayor sobre el evento.
  2. Se incorporó `#[serde(default)] commits: Vec<(u32, u64)>` en `RegistrosSync`
     para avanzar `commit_seq` incluso cuando la réplica ya tiene las líneas en
     disco.
  3. Se hizo que `EscritorWal::aplicar_replicado` devuelva
     `(hubo_cambio_en_disco, registros_comprometidos)` en $O(1)$ desde RAM
     (eliminando los dos escaneos de disco por `SyncWal`) y se eliminaron los
     clones de payload en el *group commit* moviendo los valores con `unzip()`.
  4. Se implementó `MotorTransaccional` tanto en `MotorDesacoplado` como en
     `MotorMutex` y se integró `ResolutorHuerfanas::resolver_con_wal`.
  5. Se unificó la terminología a `líder` / `réplica` (renombrando los métodos de
     `UbicacionShard` a `lider`, `lider_con_quorum_vista` y
     `eventos_lider_del_nodo`) y se limpiaron los comentarios y documentos para
     que queden claros y auto-explicativos.

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada**: consolidar las correcciones de persistencia sin locks en
  I/O, consistencia con $N \ge 5$ sin Raft y sharding por evento en
  `reentrega-persistencia-cluster`, con auditoría completa y guía de integración
  para el resto del equipo.
- **Archivos principales**:
  - `src/dominio/{estado_asiento,asiento,error_reserva,evento,reserva_activa,resumen_evento,operacion_motor,preparacion,motor_transaccional,mod}.rs`
  - `src/concurrencia/{registro_tickets,estado_evento,motor_desacoplado,motor_mutex}.rs`
  - `src/persistencia/{registro_wal_evento,error_persistencia,estado_compra_wal,solicitud_escritura,seguidor_commit,aplicador_commits,wal_evento,escritor_wal,gestor_wal,replicador_wal,motor_con_wal,reconstructor_wal,resolutor_huerfanas,mod}.rs`
  - `src/cluster/{ubicacion_shard,mensaje_control,respuesta_control,aplicador_wal,servidor_control,sincronizador_wal,replicador_cluster,estado_cluster,nodo_control,mod}.rs`
  - `src/protocolo/respuesta_servidor.rs`
  - `src/red/{aplicador_wal_nodo,config_red,motor_recuperado,sesion_cliente,resumen_peticion}.rs`
  - `src/bin/nodo_backend.rs`, `src/constantes.rs`
  - `tests/{test_reentrega_persistencia_cluster,test_persistencia_wal,test_replicacion_cluster}.rs`
  - `docs/diseno/09_reentrega_persistencia_quorum_sharding.md`
  - `docs/desarrollo/10_guia_integracion_reentrega_equipo.md`
