# Arquitectura y Decisiones de Diseño (Guía de Discusión Técnica)

Este documento desglosa todas las decisiones de arquitectura que pide la sección
**Desarrollo** del enunciado, explicando las alternativas teóricas de
**Programación Concurrente y Sistemas Distribuidos**, sus pros y contras, cómo
evitar *deadlocks* y cómo evaluarlas con prototipos y métricas.

---

## 1. Vista General de la Arquitectura Distribuida

El sistema completo está compuesto por **múltiples procesos independientes** que
se comunican exclusivamente mediante **sockets TCP/UDP** y **archivos de
texto/logs**.

```mermaid
flowchart TB
    subgraph Clientes["Procesos Clientes (Generadores de Carga)"]
        C_Venta["Terminales / Web / App Venta\n(Eventos, Sugerir N, Comprar)"]
        C_Molinete["Molinetes Estadio\n(Validan ID de entrada)"]
        C_Admin["CLI Analytics\n(Consulta métricas en vivo)"]
    end

    subgraph Cluster["Cluster Backend Distribuido (Nodos Independientes)"]
        N1["Nodo Backend 1\n(Ej: Líder / Primario)"]
        N2["Nodo Backend 2\n(Ej: Réplica / Secundario)"]
        N3["Nodo Backend 3\n(Ej: Réplica / Secundario)"]
        N1 <-->|"Sockets Internos:\nReplicación, Heartbeats\ny Elección"| N2
        N2 <--> N3
        N1 <--> N3
    end

    subgraph Externos["Servicios Externos (Mocks por Socket)"]
        MP["Mock Procesador de Pagos\n(Aprueba, Rechaza, Simula Caída)"]
        MM["Mock Servidor de Mails\n(Registra envío de entradas)"]
    end

    subgraph Batch["Procesos Batch Impositivos"]
        BD["Proceso Batch Diario\n(Reporte de ventas concretadas)"]
        BM["Proceso Batch Mensual\n(Totalizador de pagos por estado)"]
    end

    C_Venta <-->|"TCP (JSON)"| Cluster
    C_Molinete <-->|"TCP (JSON)"| Cluster
    C_Admin <-->|"TCP (JSON)"| Cluster

    Cluster <-->|"TCP (JSON)"| MP
    Cluster -->|"TCP (JSON)"| MM
    Cluster -.->|"WAL / Logs"| Logs[("Logs / Estado en Disco")]
    Logs -.-> BD
    MP -.->|"Logs / Socket"| BM
```

---

## 2. Las 7 Decisiones de Diseño Clave (Opciones a Prototipar y Comparar)

El enunciado exige explícitamente tomar decisiones sobre estos puntos,
**implementar prototipos de las alternativas y medirlos (CPU, memoria, latencia
y complejidad)** para elegir la versión final.

### Decisión 1: Consistencia, Transaccionalidad y Reserva de Asientos

**El Problema**: Múltiples clientes quieren reservar conjuntos de asientos en el
mismo evento simultáneamente. La compra involucra un paso lento (cobrar en la
API de pagos externa). No puede haber sobreventa, ni cobros sin entrada, ni
entradas sin pago.

#### ¿Cómo evitamos frenar todo el servidor mientras se procesa el pago?

Usamos un **Protocolo de Reserva en Dos Fases con Expiración (TTL)** en memoria:

1. **Fase 1 (Reserva Local Atómica - RÁPIDA)**:
   - Se adquiere el acceso exclusivo a los asientos del evento.
   - Se verifica que todos los asientos pedidos estén en estado `Libre` (o que
     ninguna reserva previa siga vigente).
   - Se cambian atómicamente a `Reservado { cliente_id, expira_timestamp }` y
     **se libera el lock inmediatamente**.
   - *(Crítico para sistemas distribuidos)*: Antes de cobrar, se replica esta
     reserva (o se persiste en el log) para que si el nodo cae, otro nodo sepa
     que hay una operación en vuelo.
2. **Fase 2 (Cobro Externo - LENTA, SIN LOCKS)**:
   - El hilo/tarea se comunica por socket con el `Mock de Pagos`. Mientras
     espera la red, **otros miles de hilos pueden seguir consultando y
     reservando otros asientos**.
3. **Fase 3 (Commit o Rollback - RÁPIDA)**:
   - Si el pago fue **Aprobado**: Se vuelve a tomar el acceso atómico, se pasan
     los asientos a `Vendido { ticket_id }`, se replica la confirmación, y se
     dispara la notificación al `Mock de Mails`.
   - Si el pago fue **Rechazado o dio Error**: Se vuelven los asientos a estado
     `Libre` (Rollback).

#### Prototipos a comparar para la sincronización en memoria

- **Opción A: Memoria Compartida (`Arc<RwLock<Evento>>`)**:
  - *Cómo funciona*: Un `RwLock` por evento. Muchos hilos leen asientos libres
    en paralelo; reservar toma `write()`.
  - *Riesgo de Deadlock*: **Nulo** si siempre se toma un único lock por evento y
    nunca se llama a sockets dentro del lock.
  - *Pros*: Muy simple de implementar y muy rápido si la sección crítica dura
    microsegundos.
  - *Contras*: Posible *writer starvation* o contención si hay demasiadas
    lecturas y escrituras mezcladas.
- **Opción B: Granularidad Fina por Sector/Fila (`Vec<Mutex<Fila>>`)**:
  - *Cómo funciona*: El estadio se divide en sectores/filas, cada una con su
    propio `Mutex` o `RwLock`.
  - *Riesgo de Deadlock*: **Alto** si una compra pide asientos de 2 filas
    distintas en distinto orden. **Solución teórica**: Ordenamiento total de
    locks (lockear siempre de menor a mayor `id` de fila/asiento).
  - *Pros*: Menor contención si un estadio tiene 50.000 asientos y miles de
    escrituras simultáneas en distintas tribunas.
  - *Contras*: Mayor complejidad al buscar $N$ asientos contiguos entre filas.
- **Opción C: Modelo de Actores con Canales (`mpsc`)**:
  - *Cómo funciona*: Un único hilo "Dueño del Evento" recibe comandos
    (`Sugerir`, `Reservar`, `Confirmar`) por un canal `mpsc` y responde por un
    canal de respuesta.
  - *Riesgo de Deadlock*: **Nulo** por ausencia de memoria compartida mutada
    directamente (*share memory by communicating*).
  - *Pros*: Cero locks, cola natural de pedidos (*backpressure*), código limpio.
  - *Contras*: Todas las lecturas y escrituras de un mismo evento pasan
    secuencialmente por la cola del actor.

---

### Decisión 2: Algoritmo para "Sugerir N Asientos Contiguos"

Confirmado por `triforcexp` en Discord: el pedido del cliente es simplemente
**`Sugerir N`** asientos para un `evento_id`.

1. **Definición de Contigüidad**:
   - Si modelamos el estadio por **Filas** (ej. 100 filas de 50 asientos cada
     una), dos asientos son contiguos si están en la **misma fila** y sus
     números son consecutivos: $[k, k+1, \dots, k+N-1]$.
2. **Algoritmo de Ventana Deslizante / Racha de Libres ($O(\text{asientos})$)**:
   - Al buscar $N$ asientos en una fila, contamos cuántos asientos `Libre`
     consecutivos hay. En cuanto el contador llega a $N$, devolvemos ese rango.
   - **Fallback si no hay $N$ contiguos en ninguna fila**: Si quedan al menos
     $N$ asientos libres en el estadio pero están separados (ej. de a pares),
     devolvemos los $N$ asientos más cercanos entre sí (misma fila o filas
     adyacentes) para que la compra múltiple siga siendo posible (*"idealmente
     contiguos"* dice el enunciado).
3. **¿Sugerir ya reserva o solo sugiere?**:
   - **Opción 1 (Sugerir + Pre-reserva corta)**: `"Sugerir N"` ya deja los
     asientos pre-reservados por unos segundos para ese cliente (evita que
     cuando el cliente mande `"Comprar"` un milisegundo después ya se los hayan
     sacado).
   - **Opción 2 (Sugerir es Read-Only + Comprar N directamente)**: `"Sugerir N"`
     solo lee y devuelve IDs sugeridos; si al mandar `"Comprar [IDs]"` alguno se
     ocupó, re-intenta o sugiere de nuevo.

---

### Decisión 3: Resiliencia, Tolerancia a Fallos y Consistencia entre Nodos

**El Problema**: *"El sistema debe ser capaz de recuperarse ante la caída de
nodos individuales. Si un servidor de transacciones falla, otros nodos deben
poder retomar la gestión de las operaciones pendientes sin pérdida de datos."*

Aquí aplicamos los algoritmos clásicos de **Sistemas Distribuidos** de la
materia:

#### Alternativa A: Líder-Seguidor con Elección de Líder (Bully o Ring)

> [!NOTE]
> La concurrencia interna del plano de control (elección en anillo, heartbeat y
> cambio de rol) está decidida en `docs/diseno/07_diseno_plano_control_cluster.md`.

- **Funcionamiento normal**:
  - Existe un nodo **Líder** (ej. el de mayor ID vivo) y $K-1$ nodos
    **Réplicas**.
  - Toda operación que modifica estado (`Reservar`, `Confirmar Pago`, `Validar
    Entrada en Molinete`) pasa por el Líder.
  - Antes de responderle el OK al cliente o antes de llamar a la API de pagos,
    el Líder persiste la operación en su **WAL (Write-Ahead Log)** en disco y
    envía un mensaje de replicación (`SyncState`) a las Réplicas.
- **Qué pasa si el Líder se cae a mitad de un pago (Operación Pendiente)**:
  - Las Réplicas detectan la caída mediante **Heartbeats** periódicos con
    timeout.
  - Ejecutan el algoritmo **Bully** (o **Ring**) para elegir al nuevo Líder.
  - El nuevo Líder revisa la tabla de **Operaciones Pendientes** replicadas
    (aquellas reservas que quedaron en estado
    `ProcesandoPago { transaccion_id }`).
  - El nuevo Líder le consulta al `Mock de Pagos` por ese `transaccion_id`
    (idempotencia): si el pago se había concretado justo antes de que muriera el
    nodo viejo, confirma la venta y manda el mail; si no se cobró, libera los
    asientos. **¡Cero pérdida de datos y cero cobros sin entrada!**

#### Alternativa B: Particionado por Evento (Shards) + Réplicas Cruzadas

- Si hay 10 eventos deportivos, el **Nodo 1** es el Líder de los eventos `1..3`
  (y guarda réplica de `4..6`), el **Nodo 2** es Líder de `4..6` (y réplica de
  `7..10`), etc.
- **Ventaja clave para el requisito de Escalabilidad**: Distribuye la carga de
  escritura y reduce el tráfico de red porque no todos los nodos tienen que
  procesar cada cambio de todos los eventos simultáneamente, o bien replican
  solo al subconjunto de réplicas asignadas y propagan resúmenes (*gossip /
  batch updates*) para las consultas generales.

---

### Decisión 4: Hilos (`std::thread`) vs Async para Atender Sockets

El enunciado lo menciona explícitamente como punto a prototipar y medir:
*"Utilizar programación asincrónica o hilos para atender sockets."*

1. **Prototipo 1: Hilos Nativos del SO (`std::thread` / ThreadPool acotado)**
   - Un `TcpListener` acepta conexiones y las encola en un **ThreadPool propio**
     (armado con `std::thread` y canales `mpsc` +
     `Arc<Mutex<Receiver<TcpStream>>>`) o lanza un hilo por conexión
     persistente.
   - **Pros**: No requiere ningún crate externo (`100% std`), código secuencial
     fácil de razonar y debuggear.
   - **Contras**: Cada hilo consume stack en memoria (ej. 2MB por defecto en
     Linux, aunque configurable con `thread::Builder::new().stack_size()`) y el
     *context switch* del kernel pesa si hay 10.000 conexiones ociosas.
2. **Prototipo 2: I/O No Bloqueante / Multiplexado o Async**
   - Si la cátedra dio `tokio` en clase (verificar si está dentro de *"los
     utilizados en las clases"*), se compara un servidor con
     `tokio::net::TcpListener` y `tokio::spawn`. Si solo se usa `std`, se puede
     comparar contra un modelo de **Pool de Workers con Sockets en modo
     `set_nonblocking(true)`** *event-driven*.
   - **Métricas a medir en nuestro experimento**:
     - Con 100, 1.000 y 5.000 clientes concurrentes: ¿Cuánta RAM (RSS) consume
       cada prototipo? ¿Cuál es el tiempo de respuesta promedio y p99?

---

### Decisión 5: Validación de Ingresos en Molinetes (Día del Partido)

**El Problema**: Miles de hinchas apoyan su entrada (`ticket_id`) al mismo
tiempo. Hay que responder en milisegundos si pasa o no pasa, y **garantizar que
una entrada no se use dos veces**.

- **Diseño de Alta Velocidad**:
  - Una vez emitida una entrada, su `ticket_id` se registra en un diccionario de
    acceso $O(1)$ (`HashMap<TicketId, EstadoTicket>` donde `EstadoTicket` es
    `Valido` o `Usado { timestamp, molinete_id }`).
  - Cuando llega `ValidarIngreso(evento_id, ticket_id)`:
    - Se busca en $O(1)$ y en una única operación atómica se verifica
      `estado == Valido` y se muta a `Usado`.
    - Si dos personas mandan el mismo `ticket_id` en el mismo microsegundo por
      dos molinetes distintos, la exclusión mutua garantiza que el primero vea
      `Valido` $\rightarrow$ lo pase a `Usado` (responde `OK_INGRESO`), y el
      segundo vea `Usado` (responde `RECHAZADO_YA_UTILIZADO`).
- **Optimización de Tráfico de Red**:
  - Las validaciones de molinetes actualizan atómicamente un contador atómico
    (`AtomicUsize` o estado del evento) para que el endpoint de **Analytics en
    Vivo** pueda leer cuántos ingresaron sin tener que recorrer todo el estadio.

---

### Decisión 6: API de Analytics en Tiempo Real

**El Problema**: Proveer información en tiempo real de las ventas y del estado
de ingreso para los eventos en vivo sin degradar el rendimiento de las compras
ni de los molinetes.

- **Opción A (Consulta On-Demand / Pull sobre Contadores Pre-calculados)**:
  - En lugar de recorrer los 50.000 asientos cada vez que alguien pide analytics
    (lo cual tomaría un lock de lectura largo), cada evento mantiene
    **contadores agregados actualizados incrementalmente** (`asientos_totales`,
    `asientos_libres`, `asientos_reservados`, `entradas_vendidas`,
    `recaudacion_total`, `ingresos_molinete`).
  - Leer el estado para Analytics es $O(1)$ y prácticamente instantáneo.
- **Opción B (Streaming / Push por Socket - Pub/Sub)**:
  - Un cliente de Analytics se conecta por TCP y se "suscribe". Cada vez que un
    nodo procesa $X$ ventas o cada $500\text{ ms}$, un hilo publicador envía un
    snapshot JSON por el socket a los monitores conectados.

**Resolución (implementación actual)**: se adoptó la Opción A, consulta *pull* por
el mismo socket de clientes (`ConsultarAnalytics`), con estas precisiones:

- **Ingresos:** cada evento lleva un contador `ingresados` dentro de su estado,
  que se incrementa en la misma operación (bajo el mismo lock) que marca el
  ticket como usado. Consultarlo es O(1) y, como el WAL se reproduce con
  `validar_ingreso`, se recupera solo tras una caída.
- **Disponibilidad:** el evento mantiene un contador de vendidos y recorre los
  pedidos del evento, porque el vencimiento de las reservas depende del instante de
  la consulta y no se puede mantener en un contador. El costo es proporcional a la
  cantidad de pedidos (vigentes y ya vendidos), no a la de asientos. Se midió en
  [`docs/experimentos/03_analytics/reporte.md`](../experimentos/03_analytics/reporte.md)
  antes y después de este cambio: cuando la consulta recorría todos los asientos, un
  evento de 50.000 con lectores sin freno dejaba a `MotorMutex` en decenas de ventas
  por segundo (inanición del `Mutex`); con el contador, esas mismas condiciones dan
  entre 0,8 y 2,4 millones de ventas por segundo, y a ritmo de monitor el efecto no se
  distingue del ruido. Esa medición no confirma ventas (el evento tiene a lo sumo 4
  pedidos), así que no cubre un evento con muchas ventas ya hechas, donde el recorrido
  crece con ellas.
- **Recaudación por evento:** precio por asiento por entradas vendidas. El monto
  real de cada compra ya se guarda en el WAL (en la reserva), pero la recaudación
  todavía no se reconstruye a partir de él.
- **Cobros y ventas del nodo:** contadores atómicos (`EstadisticasCompras`) que
  alimenta el orquestador a través de `RegistroCompras`. Viven en memoria y
  arrancan en cero con cada nodo.
- **Opción B descartada:** el servidor es pedido/respuesta por línea, y una
  suscripción obligaría a que cada conexión tenga un hilo emisor y estado
  propio. Consultas pull repetidas dan el mismo efecto en tiempo real.

---

### Decisión 7: Procesos Batch Impositivos (Diario y Mensual)

**El Problema**:

1. **Proceso Diario**: Reportar todas las ventas concretadas en el día.
2. **Proceso Mensual**: Totalizar las operaciones realizadas con el procesador
   de pagos, agrupadas por su estado final (`Aprobado`, `Rechazado`,
   `Pendiente/Cancelado`, etc.).

- **Diseño Desacoplado Basado en Logs Estructurados (Append-Only CSV/NDJSON)**:
  - Cada vez que el backend concreta una venta, escribe una línea en un archivo
    de log de ventas (ej. `data/ventas_YYYY_MM_DD.jsonl` o `.csv`).
  - Cada vez que el procesador de pagos (o el registro de pagos del sistema)
    procesa un cobro, registra la transacción con su estado final en
    `data/pagos_YYYY_MM.jsonl`.
  - **El Proceso Batch (`reporte_batch`)** es un binario independiente en Rust
    que se ejecuta por CLI (ej. `cargo run --bin reporte_batch -- --tipo diario`
    o `--tipo mensual`), lee y procesa en paralelo (ej. usando un pool de hilos
    **MapReduce** sobre los archivos de logs de los distintos nodos/días) y
    genera el archivo de reporte impositivo final en disco e imprime el resumen
    por consola.

---

## 3. Análisis Teórico para Defender en los Check-ins

En las entregas parciales y final, los docentes van a preguntar: *"¿Por qué su
solución no tiene deadlocks ni race conditions?"*

1. **Ausencia de Race Conditions (Condiciones de Carrera sobre Memoria)**:
   - Garantizada estáticamente por el sistema de tipos de Rust (`Send` y `Sync`)
     y la prohibición de bloques `unsafe`. Ningún dato mutable es accedido sin
     un primitivo de sincronización (`Mutex`, `RwLock`, `Atomic*`) o
     transferencia de *ownership* por canales.
2. **Ausencia de Deadlocks (Condiciones de Coffman)**:
   - Para que exista un *deadlock* deben cumplirse las 4 condiciones de Coffman
     (*Exclusión Mutua*, *Hold and Wait*, *No Preemption*, *Espera Circular*).
   - **Cómo rompemos *Hold and Wait* y *Espera Circular***:
     - **Regla #1**: Nunca se realiza una llamada de red (I/O por socket a
       Pagos, Mails u otro Nodo) mientras se sostiene un `MutexGuard` o
       `RwLockWriteGuard`. Los locks solo protegen cambios de estado en memoria
       RAM (microsegundos).
     - **Regla #2**: Si en algún prototipo se necesita adquirir más de un lock
       (por ejemplo, lock de dos filas o de dos estructuras), se impone un
       **orden total estricto de adquisición** (siempre por ID ascendente).
3. **Ausencia de Starvation / Inanición**:
   - Al mantener las secciones críticas de escritura libres de I/O bloqueante y
     usar colas FIFO en los canales o reservas con TTL acotado, ningún cliente
     ni reserva caída puede bloquear indefinidamente un asiento ni un hilo del
     pool.
