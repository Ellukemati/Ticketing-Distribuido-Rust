# Registro de IA #03 - Arquitectura Distribuida, Sharded WAL y Plan de Trabajo en Pasos

- **Fecha**: 2026-11-10
- **Integrante(s)**: Matias Dundic
- **Componente / Decisión**: Arquitectura del Cluster (Líder-Seguidor vs Token Ring), Jerarquía de Concurrencia (1 Hilo por Evento), Persistencia (Sharded WAL y replicación por transacción) y Plan de Trabajo Modular en 3 Pasos.
- **Modelo / Herramienta utilizada**: Antigravity

---

## 1. Contexto y Objetivo de la Consulta

El equipo se reunió para definir la arquitectura de distribución y concurrencia del sistema de venta masiva de entradas deportivas de cara a los próximos entregables y al primer Check-in.

Los objetivos centrales de la sesión fueron:

1. Evaluar la viabilidad teórica de implementar un esquema de **Token Ring** frente a **Líder-Seguidor** para la exclusión mutua distribuida y la tolerancia a fallos.
2. Analizar el modelo de **1 hilo por evento** en memoria RAM, identificando riesgos de contención e inanición frente a llamadas de red lentas a mocks externos (Pagos y Mails).
3. Esclarecer la **jerarquía de componentes e hilos** dentro del proceso `nodo_backend`.
4. Justificar la **homogeneidad y simetría de nodos** y definir para quiénes y cuándo aplica la elección de líder.
5. Diseñar la estrategia de **logging y sincronización transaccional (Write-Ahead Log)** evitando sobreventa ante caídas del servidor.
6. Estructurar un **plan de trabajo dividido en 3 fases temporales** para 3 integrantes, garantizando avance en paralelo sin dependencias bloqueantes.

---

## 2. Prompts Utilizados

### Prompt 1 (Planteo de Token Ring y 1 Hilo por Evento)

```text
estamos charlando la distribucion en nodos y servidor para avanzar en el diseño.
pensamos en un token ring y un hilo por evento, pero no mucho mas.
ayudas segun la consigna que esta en docs a diseñar posibilidades para plantear
planes al respecto?
```

### Prompt 2 (Jerarquía Interna del Servidor)

```text
yo no entiendo la arquitectura de fondo. planteamos que haya un hilo escritor
lider, conectado a los que hacen procesamientos de eventos.
me ayudas a entender la jerarquia?
```

### Prompt 3 (Simetría de Nodos y Elección de Líder)

```text
tiene sentido que todos los nodos sean "iguales" y sepan hacer todo?
como aplicaria y para quienes la eleccion de lider?
```

### Prompt 4 (Estrategia de Logging y Sincronización)

```text
como dividiriamos los loggings para poder llevar una sincronizacion?
```

### Prompt 5 (Persistencia Local del WAL)

```text
todos los nodos escriben el wal?
```

### Prompt 6 (Gestión de Transacciones y Sharded Log)

```text
y las transacciones se encargan los hilos de evento? se manejan con un log de
transacciones cada uno? tiene sentido?
```

### Prompt 7 (Sincronización por Transacción vs Heartbeat)

```text
como hariamos la sincronizacion del log principal del lider en sharded log?
una vez por transaccion tiene sentido? o por hweartbeat?
```

### Prompt 8 (Plan de Trabajo en Pasos)

```text
podrias hacer una division de trabajos en pasos? por ej una persona puede hacer
la arquitectura ring para todos los nodos, otro el logging wal, etc
```

---

## 3. Resumen de la Respuesta y Propuestas de la IA

La IA aportó el análisis teórico y las recomendaciones arquitectónicas para cada punto:

1. **Token Ring vs Líder-Seguidor**:
   - Desaconsejó usar Token Ring para autorizar compras por la alta latencia ($O(N)$ pasajes de token por red) y el riesgo de *lost token* si el nodo poseedor cae.
   - Recomendó usar la topología en anillo exclusivamente para el monitoreo de caídas (**Heartbeats en Anillo**) y la elección de nuevo coordinador (**Algoritmo Chang-Roberts**).
2. **Concurrencia Local (1 Hilo por Evento + Reserva en 2 Fases)**:
   - Validó que 1 hilo/actor por evento aísla el estado en memoria sin necesidad de locks compartidos.
   - Advirtió que este hilo **nunca** debe ejecutar la llamada de red al Mock de Pagos (200–500 ms), ya que bloquearía todas las consultas del evento. La reserva debe ser en 2 fases con TTL (reserva atómica rápida en RAM $\rightarrow$ llamada de red desacoplada $\rightarrow$ commit/rollback).
3. **Simetría de Nodos**:
   - Defendió una arquitectura de nodos homogéneos (todos ejecutan `nodo_backend`). La elección de líder aplica únicamente entre los nodos del cluster (por `puerto_cluster`) y no involucra a clientes externos ni a los mocks.
4. **Sharded WAL (Log Particionado por Evento)**:
   - Propuso separar el log transaccional (`wal_evento_{id}.jsonl`) de los archivos de negocio requeridos por la cátedra (`ventas_YYYY_MM_DD.jsonl` diario y `pagos_YYYY_MM.jsonl` mensual).
   - Justificó que cada nodo debe persistir su propio WAL local para no depender del disco de un nodo caído durante un *failover*.
5. **Replicación Inmediata por Transacción**:
   - Demostró que sincronizar por heartbeat violaría la consigna de cero pérdida de datos (sobreventa si el líder cae antes del siguiente tick). La sincronización debe ser inmediata ante cada reserva/venta. El heartbeat se reserva para keep-alive y verificación de secuencias (`seq`).
6. **Plan de Trabajo en 3 Pasos**:
   - Distribución de tareas para 3 integrantes (Cluster/Ring, Persistencia/WAL, Concurrencia/Transacciones) con contratos definidos (`RegistroWalEvento`) y plan de integración en 3 fases.

---

## 4. Análisis Crítico, Errores Identificados y Correcciones de los Alumnos

> [!IMPORTANT]
> En esta sección se documentan las correcciones conceptuales y decisiones adoptadas por el equipo frente a las propuestas y debates generados.

- **Descarte de Token Ring para Exclusión Mutua de Negocio**:
  - *Identificación del error*: Inicialmente se pensaba utilizar un token circulante para arbitrar las compras. Tras analizar el impacto en latencia y el problema de recuperación ante la caída del poseedor del token, el equipo resolvió utilizar el anillo **únicamente como topología de red para detección de fallas y elección de líder (Chang-Roberts)**, adoptando un esquema Líder-Seguidor para la autorización de transacciones.
- **Aislamiento de I/O Bloqueante en el Hilo de Evento**:
  - *Identificación del riesgo*: Se identificó que delegar la transacción completa al hilo del evento provocaría *starvation* de clientes durante las demoras del Mock de Pagos.
  - *Corrección del equipo*: Se adoptó formalmente el desacoplamiento: el hilo del evento sólo ejecuta mutaciones de memoria en microsegundos (`ReservarTemporal` con TTL de 60s y `Confirmar`/`Rollback`). Los workers de red asumen la espera de red de los mocks externos.
- **Adopción de Sharded Log (WAL por Evento)**:
  - *Evaluación crítica*: Se contrastó tener un WAL global de nodo vs un WAL por evento. El equipo optó por **Sharded WAL (`wal_evento_{id}.jsonl`)** porque maximiza la concurrencia en disco, elimina la contención por descriptores de archivo entre espectáculos distintos y se alinea perfectamente con la regla de diseño de "1 hilo por evento".
- **Rechazo de Sincronización por Heartbeat**:
  - *Corrección*: Se descartó la idea de sincronizar el estado aprovechando los heartbeats periódicos, ya que generaba una ventana de inconsistencia con riesgo de sobreventa (RPO > 0). Se fijó la replicación inmediata por evento.

---

## 5. Conclusión y Archivos Relacionados

- **Decisión adoptada**: Arquitectura Líder-Seguidor para estado, Anillo para elección (Chang-Roberts) y heartbeats, Concurrencia interna con 1 Hilo/Actor por Evento, Persistencia con Sharded WAL replicado por transacción, y división de tareas en 3 pasos temporales.
- **Documentos generados**:
  - Transcripción completa de la discusión: [`docs/charla_distribucion_y_concurrencia.md`](../charla_distribucion_y_concurrencia.md)
  - Plan de trabajo estructurado en pasos: [`docs/diseno/03_plan_trabajo_distribuido_en_pasos.md`](../diseno/03_plan_trabajo_distribuido_en_pasos.md)
- **Archivos de código vinculados**:
  - [`src/cluster/rol_nodo.rs`](../../src/cluster/rol_nodo.rs)
  - [`src/cluster/nodo_par.rs`](../../src/cluster/nodo_par.rs)
  - [`src/cluster/estado_cluster.rs`](../../src/cluster/estado_cluster.rs)
  - [`src/bin/nodo_backend.rs`](../../src/bin/nodo_backend.rs)
