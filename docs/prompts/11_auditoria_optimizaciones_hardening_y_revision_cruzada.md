# Registro de Interacción con IA #11 - Auditoría Integral, Optimizaciones, Hardening y Revisión Cruzada

- **Fecha**: 2026-11-23
- **Integrante(s)**: Matias Ezequiel Dundic (con validación del equipo BestEffort)
- **Componente / Decisión**: Auditoría completa del repositorio, cierre de condiciones de carrera y bugs de diseño (#1–#22), conexiones TCP persistentes en `ReplicadorCluster`, barrera de promoción, lecturas en Followers, Write-Ahead en `validar_ingreso`, apagado ordenado (`SIGINT`/`SIGTERM`), hardening de red/mocks/batch, depuración de tests y centralización de constantes operacionales.
- **Modelo / Herramienta utilizada**: Flujo de revisión cruzada entre dos agentes de IA (auditoría paralela + implementación iterativa + re-auditoría de diffs).

---

## 1. Contexto y Objetivo de la Consulta

Con el sistema distribuido funcionando de punta a punta y antes de la entrega y defensa oral, el equipo decidió realizar una **auditoría técnica exhaustiva** sobre todo el repositorio (`src/dominio`, `src/concurrencia`, `src/persistencia`, `src/cluster`, `src/compra`, `src/mocks`, `src/red` y `src/bin`) combinando un agente auditor independiente con un agente implementador en tres iteraciones sucesivas.

Los objetivos fueron:

1. Detectar condiciones de carrera, posibles divergencias WAL ↔ RAM ↔ Followers, problemas de crash safety, fugas o picos de memoria y bugs de CLI/configuración.
2. Separar mejoras localizadas (sin cambios de diseño) de limitaciones estructurales, evaluar costo/beneficio de cada una y decidir en equipo cuáles implementar antes de la entrega.
3. Auditar la suite de tests para eliminar pruebas legacy redundantes de la semana 1 y agregar cobertura específica sobre las mejoras incorporadas.
4. Verificar cada pasada mediante revisión cruzada del `git diff` completo y todas las compuertas de calidad de la cátedra.

---

## 2. Prompts Utilizados

### Prompt 1 (auditoría completa separando cambios localizados vs cambios de diseño)

```text
Buscá mejoras de código, optimización, condiciones de carrera, memoria o lo que veas posible en el repo, sin hacer cambios de diseño o en todo caso aclaramelo y trae una lista. si lo ves asequible
```

### Prompt 2 (evaluación de lecturas en Followers, limpieza de tests y selección de limitaciones)

```text
y ahora mismo los followers no sirven info de lectura al cliente? redireccionan al lider siempre? que tan costoso seria cambiarlo?
```

```text
sobre los tests, crees que son demasiados? cubren lo importante? no queiro que haya ia slop, gold plating ni tests que cubren casos ridiculos o muy particulares. que sean los necesarios e improtantes, ni mas ni menos. auditalos todos
```

```text
hace todos los cambios menos el punto 7 de las limitaciones conocidas. limpiá los tests sobrantes, redundantes o poco utiles que hablamos antes. documentá todo en un doc, no tengas miedo de cambiar cosas de otros, mis compañeros ya me dieron el ok
```

### Prompt 3 (primera revisión cruzada del diff por un segundo agente)

```text
implemente todas las correcciones menos una y agregando tests pertinentes. podes chequear que efectivamente arregle todo lo que me dijiste, decirme lo que no y ver si hay alguna mejora o correccion mas?
```

### Prompt 4 (implementación del resto salvo consenso completo tipo Raft + consulta de alcance)

```text
dame una tabla con todas las correcciones y arreglo de limitaciones pendientes, su dificultad del 1 al 10 y lo que arreglaria. optimizaciones tambien
```

```text
hace todo menos el concenso completo con term. eso que implicaria? necesitaria un crate? cuantas lineas serian?
el resto arreglalo e implementalo todo, editando los documentos que corresponda
```

### Prompt 5 (centralización de constantes y segunda revisión cruzada final)

```text
conviene mover TODAS las constantes a un archivo centralizado de constantes.rs? si es asi, hacelo
```

```text
volvi a arreglar cosas, volve a chequear todo porfa
```

```text
tengo estos arreglos y revision del otro cliente. hace todo lo que te parezca bien y decime si algo no lo haces. esta todo lo que venimos arreglando y haciendo en el doc de mejoras y limitaciones? que quede registrado todo esto que venimos haciendo, sobretodo si cambio el diseño
```

---

## 3. Resumen de las Propuestas y Pasadas Implementadas

### Pasada 1 — Correcciones localizadas y 6 limitaciones estructurales

- **Persistencia y WAL:** congelado de `seq_ronda` en `NodoControl::adoptar_ronda`; tracking de `(asientos, vence)` en `MotorConWal` para re-reservas tras vencimiento; reversión del WAL local (`WalEvento::truncar_hasta` / `GestorWal::revertir_ultimo`) al fallar el quórum; `read_until(b'\n')` tolerante a UTF-8 partido y líneas sin `\n` en `WalEvento`; lectura bajo `Mutex` en `GestorWal::leer_evento`; presupuesto de `48 KiB` en `registros_faltantes`; validación estricta `seq != ultimo_seq + 1` en `ReconstructorWal`.
- **Cluster y red:** catch-up reactivo ante `SecuenciaInvalida` (`AplicadorWalNodo::con_disparador_gap`); barrera de promoción `promoviendo` en `SesionCliente`/`nodo_backend`; lecturas (`ListarEventos`, `SugerirAsientos`) servidas por Followers; retorno inmediato de `ReplicadorCluster` al alcanzar `acks_requeridos`; verdadero Write-Ahead en `validar_ingreso` vía `MotorReserva::puede_ingresar`; campo `solo_consulta` en `SolicitudPagoJson` / `ServidorMockPagos` usado por `ResolutorHuerfanas`.
- **Limpieza de tests:** eliminación de 3 suites legacy redundantes de semana 1 (`test_motor_reserva_mock.rs`, `test_concurrencia_mock.rs`, `test_dominio_reserva.rs`), recorte de `test_traza_peticiones.rs` de 18 a 5 tests esenciales y adición de tests para quórum rápido, gap reactivo, barrera de promoción, Write-Ahead en molinete y `solo_consulta`.

### Pasada 2 — Hardening completo, conexiones persistentes, apagado ordenado y optimizaciones

- **Conexiones TCP persistentes y colas acotadas:** `ReplicadorCluster` refactorizado a un worker persistente por par con `mpsc::sync_channel(64)` (`src/cluster/trabajo_replicacion.rs`) y serialización sin clonar `RegistroWalEvento`; `MotorMpsc` migrado a `sync_channel(4096)` y fan-out paralelo en `listar_eventos`; `ServidorControl` acotado a `128` conexiones simultáneas.
- **Apagado ordenado y red:** `ServidorTcpAsync` con `Semaphore(1024)`, timeouts I/O (`60 s`) y tolerancia a errores transitorios de `accept()`; manejo de `SIGINT`/`SIGTERM` vía `tokio::signal` en `nodo_backend` (agregando únicamente los features `"time"` y `"signal"` al `tokio` ya autorizado en `Cargo.toml`).
- **CLI, mocks, batch y hot paths:** propagación real de `ttl_reserva_segundos`, respeto de `--puerto` en modo cluster, `nodos_cluster_desde_archivo` en `cliente_analytics`, compuerta `(Mutex, Condvar)` sin deadlock en `ClienteCarga`, fallback IPv6/IPv4 en `conexion_lineas::abrir`, hardening de `ServidorMockPagos`/`ServidorMockMail` (timeouts `30 s`, lectura acotada, `File` reutilizable, `println!` fuera del lock, respuesta ante JSON inválido), crash safety + cacheo de `File` en `LoggerBatch`/`ProcesadorBatch`, streaming $O(1)$ en `WalEvento`, una sola pasada en `Evento::sugerir_asientos`, `Evento::contar_por_estado` en $O(|\text{pedidos}|)$ y buffer reutilizado en `benchmark_protocolo.rs`.

---

## 4. Análisis Crítico, Hallazgos de Revisión Cruzada y Decisiones del Equipo

> [!IMPORTANT]
> Esta sección documenta el valor real de la supervisión humana y la revisión cruzada: dos auditorías sucesivas sobre el código generado detectaron errores sutiles que pasaron inicialmente `cargo test` y fueron corregidos antes del cierre.

### Hallazgos corregidos tras la 1.ª revisión cruzada

1. **Micro-ventana y solapamiento en la barrera `promoviendo`:** `NodoControl::publicar_cambios` publicaba `RolNodo::Lider` antes de invocar al observador, y un `AtomicBool` podía apagarse prematuramente ante una oscilación `Lider -> Seguidor -> Lider`. **Corrección:** se invoca `al_cambiar_lider` *antes* de publicar en `self.publicado` y se cambió a `Arc<AtomicUsize>` (`fetch_add`/`fetch_sub`).
2. **WAL del Follower sin rollback si falla `aplicar_ram()`:** se agregó `aplicar_replicado_con_offset` y `revertir_ultimo` en `MotorConWal::aplicar_registro_replicado_wal`.
3. **Hilos detached sin cota en `ReplicadorCluster`:** ante un Follower en *blackhole*, spawnear un hilo por escritura podía agotar `RLIMIT_NPROC`. **Corrección:** se reemplazó por workers persistentes por par alimentados por `sync_channel(64)`.
4. **Eliminación de `MotorReservaMock` legacy:** primero se corrigió su default de `puede_ingresar()` y luego, tras auditar si quedaba código residual de la semana 1, se eliminó `src/dominio/motor_reserva_mock.rs` migrando los 2 tests restantes (`test_red_sesion.rs` y `test_servidor_tcp_async.rs`) a `MotorMutex`.
5. **Cola con espacios sin `\n` en `WalEvento::escanear_streaming`:** se marcó `texto.is_empty() && !termina_en_salto` como cola corrupta para truncarla físicamente al reabrir.

### Hallazgos corregidos tras la 2.ª revisión cruzada

1. **Divergencia WAL/RAM al revertir re-reserva fallida (`motor_con_wal.rs`):** faltaba `activas.remove(&pedido)` junto a `liberar_reserva` tras fallar `persistir_y_replicar`. **Corrección:** agregado `activas.remove(&pedido)`.
2. **Auto-sync del Líder contra sí mismo (`nodo_backend.rs`):** `disparador_gap` no verificaba `id_lider == id_propio` y `SincronizadorWal` recibía un aplicador con `disparador_gap`. **Corrección:** corte temprano si `id_lider == id_propio` y `AplicadorWalNodo` separado sin disparador para `SincronizadorWal`.
3. **Semántica de conexiones persistentes (`replicador_cluster.rs`, `servidor_control.rs`):**
   - `RespuestaControl::Error` (rechazo de aplicación, p. ej. `SecuenciaInvalida`) cerraba y reconectaba un socket TCP sano; se separó `Ok(false)` (NACK de protocolo) de `Err` (error de transporte).
   - Se agregó `limite: Instant` en `TrabajoReplicacion` para descartar trabajos vencidos acumulados en cola.
   - Se elevó el timeout de inactividad de lectura en `ServidorControl` a `60 s` (`TIMEOUT_INACTIVIDAD_CONTROL_SEGUNDOS`) para amortizar efectivamente la conexión persistente.
4. **Instantánea estática de huérfanas en failover (`nodo_backend.rs`):** `huerfanas_pendientes` solo reflejaba el arranque local e ignoraba `ReservaTemporal` replicadas luego por `SyncWal`. **Corrección:** se implementó `MotorConWal::huerfanas_activas()`, que obtiene en tiempo real las reservas en vuelo (locales y replicadas) al promover Líder.
5. **Orden de chequeo en `SesionCliente::redireccion()`:** se evaluaba `promoviendo` antes de `!estado.es_lider()`, omitiendo la dirección del nuevo líder si el nodo perdía liderazgo mientras promovía. **Corrección:** se evalúa `!estado.es_lider()` primero.
6. **Limpieza y robustez adicional:** desalojo FIFO con `VecDeque` en el caché de `ServidorMockPagos` (en vez de `clear()`), blindaje con `catch_unwind` para garantizar `fetch_sub`/`store(false)` en hilos de fondo, y actualización de doc-comments en `evento.rs` y `procesador_batch.rs`.

### Decisiones explícitas de alcance del equipo

- **Consenso completo con `term`/`commit_index` (Raft) fuera de alcance:** el equipo analizó el costo (~700–1.100 líneas y reescritura del protocolo de elección/log matching) frente al beneficio puntual (solo aplica a clusters de $N \ge 5$ nodos donde exactamente 1 Follower confirma antes de perder mayoría) y decidió documentarlo como única limitación futura en `docs/diseno/08_mejoras_y_limitaciones_conocidas.md`.
- **Centralización selectiva en `src/constantes.rs`:** se centralizaron las 9 constantes operacionales/ajustables (límites de conexiones, colas, timeouts y presupuestos) desduplicando `TIMEOUT_CONEXION_MOCK_SEGUNDOS`, pero se mantuvieron privadas en cada módulo las constantes internas de implementación para preservar encapsulamiento.

---

## 5. Conclusión y Verificación Final

- **Compuertas de calidad ejecutadas (todas en verde):**
  - `python3 scripts/auditar_reglas.py` → `0 unsafe`, 1 `struct`/`enum` por archivo en todo `src/`.
  - `cargo fmt --check` → OK.
  - `cargo clippy --all-targets -- -D warnings` → 0 warnings.
  - `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` → 0 warnings.
  - `cargo test` → suite completa en verde.
  - `npx markdownlint-cli2 "**/*.md" "!target/**" "!.git/**" "!node_modules/**"` → 0 issues.
- **Documentación actualizada:**
  - `docs/diseno/08_mejoras_y_limitaciones_conocidas.md`
  - `docs/README.md`
  - `docs/prompts/11_auditoria_optimizaciones_hardening_y_revision_cruzada.md`
