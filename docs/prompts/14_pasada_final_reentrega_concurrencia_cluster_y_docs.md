# Registro de Interacción con IA #14 - Pasada Final Post-Merge: Replicación Ordenada, Failover de Shards, Demo y Documentación

- **Fecha**: 2026-12-06
- **Integrante(s)**: Matias Ezequiel Dundic, Gerónimo Fanti, Oliverio Mourier
- **Componente / Decisión**: Replicación ordenada con *batching* (`EscritorWal`,
  `CoordinadorOrdenReplicacion`, `ReplicadorCluster`, `WalEvento`), *catch-up*
  histórico vs. *fencing* (`SincronizadorWal`, `ServidorControl`), failover de
  líder de shard por heartbeat (`MonitorHeartbeat`, `NodoControl`,
  `nodo_backend`), `SesionCliente`, `scripts/demo.sh` y alineación documental
- **Modelo / Herramienta utilizada**: Asistentes de IA en IDE sobre `main` y
  rama `reentrega-pasada-final`

---

## 1. Contexto y Objetivo de la Consulta

Luego de mergear a `main` las tres ramas de la reentrega (`MotorDesacoplado` +
`CacheAnalytics`, persistencia sin locks + consistencia $N \ge 5$ + sharding, y
vista dinámica `(ronda, vivos)` + caché de líder), al probar el sistema integrado
se detectaron tres problemas principales:

1. `cargo test` no compilaba por un desfasaje de firma en `tests/falsos/servidor_async.rs`.
2. `./scripts/demo.sh --auto` fallaba en las compras del evento 1, en las 150
   compras simultáneas (`0/1 ACKs` por `SecuenciaInvalida`) y en el failover del
   paso 6.
3. Parte de la documentación (`informe_final.md`, `informe_correcciones.md`,
   `README.md`, `08_mejoras_y_limitaciones_conocidas.md` y
   `09_mapa_tecnico_del_sistema.md`) había quedado desactualizada respecto a los
   últimos merges.

El objetivo fue consolidar el diagnóstico de los tres integrantes, corregir los
bugs de concurrencia y distribución sin reintroducir locks durante I/O, arreglar
los scripts de demo y dejar consistente toda la documentación antes de entregar.

---

## 2. Prompts Utilizados

### Prompt 1 (auditoría general del repositorio — Matias)

```text
Abrí una nueva rama en este repo para hacer la entrega final. Quiero que
escanees todo, busques mejoras, optimizaciones, errores, cosas que se puedan
ordenar mejor en el código, mejoras de redacción sin perder simplicidad,
mejoras de concurrencia sin cambiar el diseño (o si lo cambia avisame), código
muerto y pruebas que no sirvan. Mergeamos las ramas de reentrega a main recién:
¿está todo actualizado al día incluidos los docs y el informe_correcciones?
```

### Prompt 2 (revisión de los fallos de `demo.sh` — Gerónimo)

```text
Corrí ./scripts/demo.sh --auto después de mergear a main y fallaron varias
cosas: las compras en evento 1, las 150 compras simultáneas y el failover.
Revisá los logs en target/demo/logs/ y el código para ver qué es culpa del
script y qué son bugs reales, y proponé cómo arreglarlo.
```

### Prompt 3 (diagnóstico paralelo de la demo — Oliverio)

```text
Fijate por qué están fallando los pasos de scripts/demo.sh con el sharding
nuevo, sobre todo el paso 4 donde las 150 compras no confirmaron ninguna y el
paso 6 cuando se mata al líder.
```

---

## 3. Resumen de las Propuestas de la IA

Al cruzar los tres análisis se identificaron y priorizaron los siguientes puntos:

1. **Replicación ordenada + *batching* (`SyncWalLote`) + `avanzar_commit` $O(k)$:**
   - En `EscritorWal`, el *group commit* despertaba hasta 64 hilos a la vez que
     competían por encolar en `ReplicadorCluster`, provocando `SecuenciaInvalida`
     en las réplicas (`0/1 ACKs`). Además, `WalEvento::avanzar_commit` releía el
     WAL desde byte 0 en cada escritura ($O(N^2)$), `EscritorWal::ejecutar_actor`
     reordenaba `EscribirLocal` antes que `TruncarHasta`/`AvanzarCommit`, y un
     par caído con cola llena bloqueaba el encolado hacia los pares sanos.
   - Se propuso asignar un `turno` monotónico por evento en `EscritorWal`,
     encolar con `CoordinadorOrdenReplicacion` usando solo `try_send` (sin locks
     en I/O ni bloqueo por par caído), agrupar hasta 64 `SyncWal` contiguos en
     `SyncWalLote`, guardar el registro en `WalEvento::no_comprometidos` para
     resolver `avanzar_commit` en RAM y respetar barreras FIFO en `EscritorWal`.
2. **Separar *push* (`SyncWal`, fencing estricto) de *pull* (`PedirSync`, histórico):**
   - Al subir `epoca_maxima` antes de hacer catch-up, `aplicar_replicado_con_epoca`
     rechazaba registros históricos de épocas anteriores con `EpocaObsoleta`, y
     `SincronizadorWal` pasaba `registro.seq` en vez de `0` como `commit_seq`.
   - Se propuso una ruta dedicada (`aplicar_catchup_con_epoca`) que acepta
     registros con `registro.epoca <= epoca_maxima` aplicando en RAM solo lo
     confirmado por el mapa `commits` (filtrado por `eventos_filtro` en
     `ServidorControl`).
3. **Failover de líder de shard no-global y guard de *split-brain*:**
   - Distinguir `EventoControl::MiembroCaidoHeartbeat` (caída confirmada tras
     timeout de `MonitorHeartbeat`) de `EventoControl::SucesorCaido` (error
     puntual de `EnlaceSucesor`), activando `.con_reeleccion_al_caer_miembro(true)`
     en `nodo_backend`.
   - Hacer *shard-aware* el `disparador_gap(evento_id)` y el catch-up de
     seguidores en `nodo_backend`, y verificar `estado.lider.is_some()` +
     `UbicacionShard::lider_con_quorum_vista` en `SesionCliente`.
4. **Falsos positivos, scripts, tests y documentación:**
   - Responder `RespuestaServidor::Error` ante `ErrorReserva::OperacionIncierta`
     para que `ClienteCarga` lo cuente como error y no como rechazo de negocio.
   - Actualizar `scripts/demo.sh` y `scripts/demoMultiplesEventos.sh` para seguir
     `NoSoyLider`, validar 150 exitosos / 1 ingreso real, matar al líder del
     shard del evento 1 y mantener compatibilidad con Bash 3.2 (macOS).
   - Alinear `informe_correcciones.md`, `informe_final.md`, `README.md`,
     `08_mejoras_y_limitaciones_conocidas.md` y `09_mapa_tecnico_del_sistema.md`.

---

## 4. Intervención, Validaciones y Correcciones del Equipo

- **Cruce de diagnósticos y priorización:** el equipo contrastó los tres
  análisis y descartó soluciones que rompían la arquitectura de la reentrega
  (como volver a serializar `replicar_con_commit` bajo un `Mutex` por evento o
  postergar `actualizar_epoca` abriendo una ventana de *split-brain*).
- **Prevención de tormentas de elecciones:** se adoptó la observación de
  distinguir `MonitorHeartbeat` de `EnlaceSucesor` para que un fallo transitorio
  de envío durante una ráfaga de 150 compras no dispare elecciones innecesarias,
  conservando además intacto el test `caida_de_un_seguidor_no_dispara_eleccion`.
- **Bug detectado al escribir los tests de regresión:** el nuevo test
  `caida_por_heartbeat_de_lider_de_shard_no_global_dispara_eleccion` expuso que
  `NodoControl::nuevo` inicializaba `ronda_resuelta = 0` incluso cuando el
  `EstadoCluster` inicial ya tenía líder en ronda `> 0`, haciendo que
  `eleccion_en_curso()` devolviera `true`. Se corrigió inicializando
  `ronda_resuelta` desde `estado.ronda` cuando `estado.lider.is_some()`.
- **Limpieza de comentarios e independencia del código:** se eliminaron
  referencias a documentos internos y PRs en comentarios de `src/` y `tests/`,
  código muerto sin llamadores y puertos hardcodeados en `test_mocks_servicios.rs`.
- **Verificación integral:**
  - `python3 scripts/auditar_reglas.py`, `cargo fmt --check`,
    `cargo clippy --all-targets -- -D warnings`,
    `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`, `markdownlint-cli2` y
    `cargo test` completo pasaron con 0 errores y 0 warnings.
  - `./scripts/demo.sh --auto --analytics-en-linea` completó las 16
    verificaciones en verde (0 fallidas, 0 limitaciones conocidas), incluyendo
    las 150 compras simultáneas y el failover del nodo 2 (líder del shard del
    evento 1) con reconciliación automática de la compra en vuelo.

---

## 5. Conclusión

La integración final resolvió los fallos de concurrencia bajo ráfaga, el
*catch-up* histórico tras cambios de época y el failover de cualquier líder de
shard, manteniendo cero locks durante I/O y dejando el código, los tests, los
scripts de demo y la documentación completamente alineados para la entrega.
