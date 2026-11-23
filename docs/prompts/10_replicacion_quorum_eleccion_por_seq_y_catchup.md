# Registro de Interacción con IA #10 - Replicación con Quórum de Mayoría, Elección por `seq` y Catch-Up

- **Fecha**: 2026-11-23
- **Integrante(s)**: Matias Ezequiel Dundic
- **Componente / Decisión**: Replicación semi-sincrónica del WAL con quórum de mayoría (`ReplicadorCluster`), aplicación en Followers (`AplicadorWalNodo`), elección Chang-Roberts por `(total_seq, id_nodo)`, catch-up (`SincronizadorWal`) y continuidad estricta sin gaps.
- **Modelo / Herramienta utilizada**: Antigravity (Gemini 4 Neon)

---

## 1. Contexto y Objetivo de la Consulta

Tras recibir las devoluciones del corrector (que subrayó la importancia de justificar el quórum de confirmación según el algoritmo de replicación elegido) y tras mergear en `main` el plano de control del cluster y la demo, faltaba conectar la replicación real del WAL entre Líder y Followers y blindar el failover ante nodos atrasados o reiniciados.

Los objetivos concretos fueron:

1. Implementar replicación semi-sincrónica con **quórum de mayoría** ($\lfloor N/2 \rfloor$ ACKs de followers, timeout `500 ms`) en `nodo_backend`.
2. Extender `ServidorControl` y `MotorConWal` para que los Followers apliquen `SyncWal` en disco + RAM y avancen su `ultimo_pedido` compartido.
3. Optimizar Chang-Roberts en `NodoControl` para elegir por `(total_seq, id_nodo)` y evitar que un nodo atrasado desplace a uno al día.
4. Implementar catch-up automático (`PedirSync` / `RegistrosSync`) tanto para Followers recuperados como para un nuevo Líder multi-evento (`sincronizar_con_pares`), garantizando continuidad estricta sin gaps (`seq == ultimo_seq + 1`).

---

## 2. Prompts Utilizados

### Prompt 1 (evaluación de respuestas del corrector y diseño del failover)

```text
Buenas, le hice unas preguntas al corrector y me las respondio. que crees que cambia sobre lo que venimos haciendo?
[Respuestas sobre envío de mail con exponential backoff, sincronización del WAL, quórum de ACKs, informe escrito unificado y exposición oral]
```

```text
como manejamos que un nodo se levante? necesito que esto sea de fierro, creemos que es medio vulnerable a caidas y levantamientos. que un follower se levante lo primero que debe hacer es recuperar datos. puede generarse en algun punto que haya una eleccion de lider y alguien tenga el log mas al dia que otros? se comparan timestamps? estamos hablando de hacer quorum en vez de 1 ack, donde el lider espere a que la mayoria (o 1 si son 2) nodos den ack para seguir, y si no aborta
```

### Prompt 2 (discusión sobre Chang-Roberts puro vs elección por `seq`)

```text
si la eleccion se dispara y no entran en discusion los nodos en modo sincronizando y si los que estan en modo replica, se podria pensar que estan todos "al dia"? SE PUEDE evitar tener que modificar el chang roberts? mi compañero quiere evitarlo aunque para mi es lo mejor.
```

### Prompt 3 (implementación en rama `optimizacion-eleccion` y sincronización del nuevo Líder)

```text
en esta nueva rama, implementá esto que hablamos, documentalo donde haga falta actualizando tambien los docs que hay. Quiero que leas la guia @06_guia_integracion_wal_backend.md e implementes los cambios necesarios para realizar la integracion de WAL con los nodos backend tanto para el lider como los followers
```

```text
una vez el lider con mayor suma de secuencias asume, compara su mapa de secuencias con el del resto para ver si esta al dia con todos los logs y si no lo esta pedir las diferencias puntuales?
```

### Prompt 4 (detección de gaps en secuencias)

```text
como nos aseguramos de que no haya gaps en medio de las secuencias? o eso se asegura con todos los backups?
```

---

## 3. Resumen de la Respuesta / Propuesta de la IA

- Propuso reemplazar la espera fija de 1 ACK por quórum de mayoría (`nodos.len() / 2` ACKs de followers en `ReplicadorCluster`), abortando y revirtiendo en RAM si no se alcanza mayoría.
- Propuso extender `MensajeControl` con `mejor_seq` en `Eleccion`, `SyncWal` y `PedirSync`, y `RespuestaControl` con `RegistrosSync` y `Error`.
- Conectó `ReplicadorCluster`, `AplicadorWalNodo`, `SincronizadorWal` y `GestorWal::total_seq` en `nodo_backend.rs` y `NodoControl` manteniendo compatibilidad total con los tests previos del cluster.
- Implementó `SincronizadorWal::sincronizar_con_pares` para que un nuevo Líder absorba diferencias puntuales multi-evento al asumir.

---

## 4. Análisis Crítico, Errores y Correcciones de los Alumnos

> [!IMPORTANT]
> En esta sección se documenta la supervisión activa del equipo sobre la IA.

- **Serialización de `HashMap<u32, u64>` dentro de un enum internamente etiquetado (`#[serde(tag = "control")]`):**
  - La primera versión de `MensajeControl::PedirSync` usaba `HashMap<u32, u64>` y falló en el test de integración real sobre TCP porque `serde_json` recibe claves JSON como `String` dentro de enums internamente etiquetados. Se corrigió cambiando el cable a `Vec<(u32, u64)>`.
- **Sincronización del nuevo Líder en escenario multi-evento:**
  - Al revisar el flujo, el alumno consultó qué pasaba si el nuevo Líder tenía mayor `total_seq` pero otro Follower tenía un registro más nuevo de un evento puntual. Se agregó `SincronizadorWal::sincronizar_con_pares` disparado cuando `rol == RolNodo::Lider` y su test multi-evento.
- **Bug de gaps en `WalEvento::aplicar_replicado`:**
  - A partir de la pregunta del alumno sobre cómo asegurar ausencia de huecos, se detectó que `aplicar_replicado` aceptaba cualquier `seq > ultimo_seq` (pudiendo dejar un gap permanente si llegaba un `SyncWal` antes de terminar `PedirSync`). Se corrigió exigiendo continuidad estricta `registro.seq == ultimo_seq + 1` y agregando el test de regresión `replicacion_follower_rechaza_gaps_en_secuencia`.

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada**: Se integró replicación semi-sincrónica con quórum de mayoría (`N / 2` ACKs), elección Chang-Roberts por `(total_seq, id_nodo)`, catch-up automático en Followers y nuevo Líder, y validación estricta sin gaps en `WalEvento`.
- **Archivos creados/modificados**:
  - `src/constantes.rs`
  - `src/persistencia/gestor_wal.rs`, `src/persistencia/wal_evento.rs`, `src/persistencia/motor_con_wal.rs`
  - `src/cluster/mod.rs`, `mensaje_control.rs`, `respuesta_control.rs`, `conexion_control.rs`, `servidor_control.rs`, `nodo_control.rs`
  - `src/cluster/aplicador_wal.rs`, `replicador_cluster.rs`, `sincronizador_wal.rs`
  - `src/red/mod.rs`, `aplicador_wal_nodo.rs`, `motor_recuperado.rs`, `sesion_cliente.rs`
  - `src/bin/nodo_backend.rs`
  - `tests/test_replicacion_cluster.rs`, `tests/test_persistencia_wal.rs`
  - `docs/diseno/03_plan_trabajo_distribuido_en_pasos.md`, `docs/diseno/06_guia_integracion_wal_backend.md`
  - `docs/prompts/10_replicacion_quorum_eleccion_por_seq_y_catchup.md`
