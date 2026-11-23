# Registro de Interacción con IA #07 - Motor de Persistencia, Sharded WAL y Procesos Batch

- **Fecha**: 2026-11-22
- **Integrante(s)**: Matias Ezequiel Dundic
- **Componente / Decisión**: Sharded WAL por evento (`src/persistencia/`), recuperación tras caídas (*Crash Recovery*), detección y resolución de operaciones huérfanas en *failover*, y binario `reporte_batch`.
- **Modelo / Herramienta utilizada**: Antigravity (Gemini 4 Neon)

---

## 1. Contexto y Objetivo de la Consulta

Tras definir en equipo la versión final de la arquitectura distribuida en [`docs/diseno/03_plan_trabajo_distribuido_en_pasos.md`](../diseno/03_plan_trabajo_distribuido_en_pasos.md), correspondía implementar de forma autónoma la parte del **Integrante B** en la rama `wal`, sin romper ni modificar los módulos ya desarrollados por otros compañeros (`src/dominio/`, `src/concurrencia/`, `src/compra/`, `src/red/`, `src/cluster/` y `src/bin/nodo_backend.rs`).

Los objetivos concretos fueron:

1. Implementar el **Sharded WAL** en formato NDJSON (`data/wal_evento_{id}.jsonl`) con sincronización en disco y soporte de replicación idempotente por `seq`.
2. Implementar la **reconstrucción de estado** desde disco (*Crash Recovery*) y la **detección/resolución de operaciones huérfanas** para *failover*.
3. Dejar un adaptador `MotorConWal` y el contrato `ReplicadorWal` listos para integrar en `nodo_backend` y el cluster sin refactorizar código existente.
4. Implementar los logs y el binario CLI `reporte_batch` para los reportes impositivos diario y mensual.

---

## 2. Prompts Utilizados

### Prompt 1

```text
Luego de discutir con mis compañeros llegamos a la version final de la implementacion del sistema de nodos y backups distribuido en el proyecto. lee el doc 08_plan_trabajo_distribuido_en_pasos y los otros archivos de desarrollo con la info y consigna y practicas que usamos en el proyecto y con eso tenido en cuenta, ayudame a desarrollar e implementar por completo la parte de Integrante B: El Motor de Persistencia y WAL (Disco y Recuperación), que es lo que me toca. tené en cuenta lo ya implementado en todo el repo, no rompas nada ni desarmes cosas hechas por otras personas. en todo caso avisame y preguntame antes de proceder
```

### Prompt 2 (preguntas de diseño sobre cantidad de logs y recuperación)

```text
cuantos logs hay a la vez? para que? no hay uno solo para todos los eventos y transacciones?
```

```text
igual al ser 1 lider que maneja todos los eventos, no habria que recuperar todos si se cae?
```

```text
en cada log de cada evento se registran operaciones al vuelo y transacciones completadas no? todo en el mismo?
```

### Prompt 3 (alcance previo a merge a `main` y guía de integración)

```text
quiero dejar bien completo esta parte autonoma del wal asi mergeo a main y mi compañero que esta en nodo backend luego lo integra. que nos queda o podemos sumar? o ya estamos? y a futuro que queda hacer?
```

```text
bien, implementá esos agregados que me comentaste y dejá en un doc 11 en docs lo que pueda servirle a mi compañero para implementar esto con el backend. luego generá el documento de prompt, sin exagerar nada ni gold plating. mantenelo simple y segui la template y los primeros 2 docs de prompt son mios. pone en integrante "Matias Ezequiel Dundic"
```

### Prompt 4 (correcciones tras revisión del equipo y optimizaciones)

```text
Un compañero revisó el PR y señaló que MotorConWal aplicaba en memoria y escribía al WAL sin un lock común (pudiendo invertir el orden entre liberar y reservar el mismo asiento) y que un fallo de disco en confirmar dejaba la memoria en Vendido. Arreglá ambos puntos, revisá todo nuestro código (persistencia, mocks y benchmark) buscando mejoras u optimizaciones reales y corregí todo lo encontrado.
```

---

## 3. Resumen de la Respuesta / Propuesta de la IA

Antes de escribir código, la IA leyó la documentación y el código existente y planteó:

1. **Alternativas de concurrencia para el Sharded WAL:**
   - `RwLock<HashMap<u32, Arc<Mutex<WalEvento>>>>` (soltando el `RwLock` antes de tomar el `Mutex` de cada archivo para evitar deadlocks y permitir paralelismo entre eventos distintos) vs un hilo escritor por evento con canal `mpsc`.
2. **Alternativa de concurrencia para el proceso batch:**
   - Procesamiento MapReduce por archivo usando `std::thread::scope` cuando hay múltiples logs de entrada, sin estado compartido mutable.
3. **Tres definiciones de integración consultadas antes de editar:**
   - Reconstruir `EstadoEvento` desde `src/persistencia/` sin tocar `src/dominio/evento.rs` ni `src/concurrencia/estado_evento.rs`.
   - Dejar `nodo_backend.rs` sin cambios en esta rama para evitar conflictos con la rama del cluster.
   - Usar milisegundos Unix en `timestamp` y `expira_ts` para mantener consistencia directa con `Evento` y `TTL_RESERVA_MS_DEFAULT`.
4. Posteriormente se agregaron `ReplicadorWal`, `GestorWal::para_nodo` (para aislar `data/nodo_{id}/` en pruebas locales con múltiples procesos) y `ResolutorHuerfanas` usando el trait `GestorPagos` existente.

---

## 4. Análisis Crítico, Errores y Correcciones de los Alumnos

> [!IMPORTANT]
> En esta sección se documenta la supervisión activa del equipo sobre la IA.

- **Alineación con el dominio existente sin pisar código ajeno:**
  - En el plan inicial se mencionaba `Evento::desde_wal(...)`, pero en el código real los tickets e ingresos de molinete viven en `EstadoEvento` y no en `Evento`, y el motor trabaja con `PedidoId` (`u64`) mientras el WAL usa `transaccion_id` (`TX-{evento}-P{pedido}`). Se acordó no modificar `src/dominio/` ni `src/concurrencia/`, y resolver el mapeo y la reconstrucción íntegramente dentro de `src/persistencia/`.
- **Clarificación de arquitectura de logs:**
  - Se revisó por qué se mantienen separados los archivos `wal_evento_{id}.jsonl` (1 por evento, con operaciones en vuelo y cerradas en el mismo archivo append-only) respecto de los logs batch (`ventas_YYYY_MM_DD.jsonl` y `pagos_YYYY_MM.jsonl`), confirmando que en operación normal evita contención de `Mutex` + `fsync` entre eventos y en reinicio en frío permite recuperar los eventos en paralelo.
- **Lints y reglas de la cátedra:**
  - Al ejecutar `cargo clippy --all-targets -- -D warnings` aparecieron 3 advertencias en `procesador_batch.rs` (`unwrap_or_else` innecesario, `or_insert_with(Default::default)` e import sin usar), que se corrigieron de inmediato.
  - Se verificó con `scripts/auditar_reglas.py`, `cargo fmt --check`, `cargo doc --no-deps` y `cargo test` que se cumplieran 1 `struct`/`enum` por archivo, cero `unsafe` y cero warnings.
- **Correcciones tras revisión del equipo y auto-auditoría posterior:**
  - La primera versión de `MotorConWal` mutaba memoria y escribía al WAL sin un lock común por evento: bajo contención sobre el mismo asiento, `ReservaTemporal(P2)` podía quedar antes de `ReservaCancelada(P1)` rompiendo el replay, y un fallo al confirmar dejaba la RAM en `Vendido`. Se corrigió usando un único `Arc<Mutex<HashMap<PedidoId, Vec<u32>>>>` por evento que serializa RAM + WAL y ejecuta verdadero Write-Ahead en `confirmar_reserva` y `liberar_reserva` (más `registrar_reservas_recuperadas` tras reinicio).
  - En `WalEvento::abrir_con_opciones` faltaba truncar físicamente (`set_len`) la cola truncada tras `kill -9` antes de abrir en `append`, y la lectura cargaba todas las líneas en un `Vec<String>`. Se pasó a lectura en streaming con buffer reutilizable y truncado físico al reabrir.
  - En `ReconstructorWal` se purgaron de `operaciones_huerfanas` las reservas vencidas ya desalojadas por otro pedido; en `ProcesadorBatch` se acotaron los workers a `available_parallelism()` con lectura en streaming; en `ServidorMockMail` y `ServidorMockPagos` se separó el `Mutex` del log fuera del lock de caché; y en `RunnerBenchmark` se agregó `Barrier` y reparto exacto de iteraciones.

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada**: Se adoptó `GestorWal` con `RwLock<HashMap<u32, Arc<Mutex<WalEvento>>>>`, `MotorConWal` con lock por evento + verdadero Write-Ahead y hook opcional `ReplicadorWal`, `ResolutorHuerfanas` para failover, y `ProcesadorBatch` acotado con `std::thread::scope`, dejando la rama `wal` lista para integrar en `nodo_backend`.
- **Archivos creados/modificados**:
  - `.gitignore`, `Cargo.toml`, `src/lib.rs`, `src/constantes.rs`
  - `src/persistencia/mod.rs`
  - `src/persistencia/error_persistencia.rs`, `tipo_operacion_wal.rs`, `registro_wal_evento.rs`
  - `src/persistencia/wal_evento.rs`, `gestor_wal.rs`, `replicador_wal.rs`, `motor_con_wal.rs`
  - `src/persistencia/operacion_huerfana.rs`, `estado_recuperado.rs`, `reconstructor_wal.rs`, `resumen_failover.rs`, `resolutor_huerfanas.rs`
  - `src/persistencia/registro_venta_diaria.rs`, `registro_pago_batch.rs`, `logger_batch.rs`
  - `src/persistencia/resumen_evento_diario.rs`, `reporte_diario.rs`, `resumen_estado_pago.rs`, `reporte_mensual.rs`, `procesador_batch.rs`
  - `src/bin/reporte_batch.rs`
  - `src/mocks/servidor_mock_mail.rs`, `src/mocks/servidor_mock_pagos.rs`
  - `src/benchmark/runner_benchmark.rs`
  - `tests/test_persistencia_wal.rs`, `tests/test_reporte_batch.rs`
  - `docs/diseno/06_guia_integracion_wal_backend.md`
  - `docs/prompts/07_motor_persistencia_wal_y_batch.md`
