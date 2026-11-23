# Plan de Trabajo en Pasos y Asignación de Tareas (Cluster y Concurrencia)

Este documento define la división modular del trabajo entre los 3 integrantes del equipo para implementar el cluster distribuido en anillo, la persistencia con Sharded WAL, la política de replicación semi-sincrónica y el motor concurrente de eventos.

---

## 1. Visión General de la División por Módulos

```mermaid
flowchart TD
    subgraph RolA["Integrante A: Cluster, Ring y Elección"]
        A1["Topología en Anillo (TCP puerto_cluster)"]
        A2["Heartbeats y Detección de Caídas"]
        A3["Elección de Líder (Chang-Roberts)"]
        A4["Canal de Replicación de WAL entre Nodos"]
    end

    subgraph RolB["Integrante B: Persistencia, WAL y Batch"]
        B1["Módulo Sharded WAL (wal_evento_X.jsonl)"]
        B2["Parser y Reconstructor de Estado desde Disco"]
        B3["Detección de Transacciones en Vuelo (Failover)"]
        B4["Logs y Binarios para Batch Diario y Mensual"]
    end

    subgraph RolC["Integrante C: Concurrencia de Eventos y Transacciones"]
        C1["Motor de Evento (1 Hilo/Actor con mpsc)"]
        C2["Algoritmo Sugerir N Contiguos + Reserva con TTL"]
        C3["Orquestador de Transacción (Llamada al Mock de Pagos)"]
        C4["Integración en nodo_backend para Clientes/Molinetes"]
    end

    RolC -->|"Emite eventos de cambio"| RolB
    RolB -->|"Pasa registros a replicar"| RolA
```

---

## 2. Arquitectura Operativa del Cluster: Líder vs Followers

Para evitar duplicaciones de asientos e inconsistencias, el sistema adopta un modelo **Líder-Seguidor simétrico** (todos los nodos ejecutan el mismo binario `nodo_backend`, pero cumplen roles diferenciados en tiempo de ejecución).

```mermaid
flowchart LR
    Cliente["Clientes / Terminales"]
    Lider["Nodo Líder\n(Escrituras Exclusivas)"]
    Follower["Nodos Followers\n(Lecturas y Backup)"]
    MP["Mock Pagos"]
    DiscoL["Disco WAL Líder"]
    DiscoF["Disco WAL Follower"]

    Cliente -->|"1. Consultas Cartelera / Asientos Libres (Lectura)"| Follower
    Cliente -->|"2. Comprar / Reservar / Molinetes (Escritura)"| Lider
    
    Lider -->|"3. Escribe antes"| DiscoL
    Lider -->|"4. SyncWal (Broadcast)"| Follower
    Follower -->|"5. Escribe local"| DiscoF
    Follower -->>|"6. ACK (1 réplica)"| Lider
    Lider <-->|"7. Cobra"| MP
    Follower -.->|"Monitorea con Heartbeats"| Lider
```

### El Rol del Nodo Líder (Autoridad de Escritura)

- **Maneja TODOS los eventos simultáneamente**: No es "un nodo por evento", sino **un hilo por evento dentro de la memoria del Líder**. Si existen 50 eventos, el Líder gestiona 50 hilos/actores en paralelo.
- **Exclusividad de Escritura (Cero Sobreventa)**: Toda operación que muta el estado del sistema (`ReservarTemporal`, `VentaConfirmada`, `ReservaCancelada` y validación en `MolineteIngreso`) pasa obligatoriamente por el Líder. Al haber un único decisor global, es físicamente imposible vender la misma butaca dos veces.
- **Orquestación de Pagos y Mails**: Coordina la reserva preliminar en RAM, el cobro por TCP con el Mock de Pagos y el despacho con el Mock de Mails.
- **Emisión de Heartbeats**: Envía periódicamente un ping liviano a los followers con el último número de secuencia (`seq`) conocido.

### El Rol de los Nodos Followers (Lecturas, Backup y Vigilancia)

- **Atienden Consultas de Sólo Lectura (Descargan al Líder)**: Responden peticiones de cartelera, consulta de asientos libres y sugerencias read-only (`Sugerir N`). Si reciben una orden de compra o molinete, responden con `REDIRECCION_LIDER { host, puerto }` para que el cliente vaya al Líder.
- **Consumo de Replicación y Backup Local**: Reciben cada mutación (`SyncWal`), la escriben inmediatamente en su propio archivo local `wal_evento_{id}.jsonl`, actualizan su estado en RAM y responden con un `ACK`.
- **Vigilancia con Heartbeats y Timeout**: Tienen un temporizador que se reinicia con cada heartbeat del Líder. Si se vence el timeout (ej. 2 segundos sin pings), declaran que el Líder cayó e inician la elección Chang-Roberts en el anillo para que uno de ellos tome el mando.

---

## 3. Política de Replicación: Semi-Sincrónica con Quórum de Mayoría ($\lfloor N/2 \rfloor + 1$)

La sincronización entre nodos se realiza bajo un esquema **Semi-Sincrónico con Quórum de Mayoría**:

1. El Líder persiste la mutación en su propio archivo WAL local.
2. Hace broadcast del mensaje `SyncWal` a todas las réplicas por el socket de control del cluster.
3. **Espera el ACK de al menos $\lfloor N/2 \rfloor$ réplicas** (con $N = 3$ nodos, Líder + 1 réplica = 2/3; con $N = 5$, Líder + 2 réplicas = 3/5) antes de confirmar la operación al cliente.
4. En las elecciones Chang-Roberts, los candidatos se comparan por **`(total_seq, id_nodo)`** para asegurar que el nodo con el WAL más al día sea elegido Líder, y los nodos que se reincorporan ejecutan catch-up (`PedirSync`) contra el Líder actual.

### ¿Por qué NO Asincrónica? (El Peor Caso Posible)

Si la replicación fuera asincrónica (*fire-and-forget* sin esperar ACK):

- El Líder cobra la entrada en Pagos, le dice "Éxito" al Cliente A y coloca el paquete en el socket hacia las réplicas.
- Si el Líder se apaga violentamente (`kill -9` o corte de luz) **antes de que los bytes salgan físicamente de la placa de red**, la compra nunca llega a los followers.
- Al asumir una réplica como nuevo Líder, esa butaca figura libre y se la vuelve a vender a un Cliente B $\rightarrow$ **Venta Fantasma y Sobreventa en el estadio**, violando el requisito crítico del TP de no perder transacciones.

### ¿Por qué TCP no es suficiente? (Principio Fin a Fin)

El método `stream.write_all()` de TCP devuelve `Ok(())` en microsegundos tan pronto los bytes entran al buffer de memoria del kernel del sistema operativo. Esto **no garantiza** que la réplica haya leído los datos ni que los haya guardado en su disco con `fsync`. El `ACK` explícito a nivel de aplicación es la única garantía de que la réplica ya tiene la transacción a salvo en su archivo WAL local.

### Manejo de Timeout en la Espera del ACK (Prevención de Deadlock)

Para evitar que el Líder se cuelgue si una réplica muere en plena venta:

- La espera del ACK tiene un **timeout acotado** (ej. $500\text{ ms}$).
- En un cluster de 3 nodos (1 Líder y 2 Réplicas), si una réplica cae pero la otra contesta dentro del timeout, **la venta avanza con éxito sin ninguna interrupción**.
- Si ninguna réplica responde al cabo del timeout, el Líder detecta que el cluster está degradado y aborta la transacción para proteger la consistencia.

### Orden Estricto de Write-Ahead Logging (WAL)

**Primero se escribe en el log en disco, y después se ejecuta o se confirma.** Antes de llamar al Mock de Pagos se escribe `RESERVA_INICIADA`; una vez aprobado el pago se escribe `VENTA_CONFIRMADA`; y recién con el registro a salvo en disco y replicado con ACK, se le entrega la entrada al cliente.

---

## 4. Responsabilidades Detalladas por Integrante

### Integrante A: La Red Distribuida (Ring, Heartbeats y Elección)

Se encarga de la comunicación **inter-nodos** a través del puerto privado del cluster (`puerto_cluster`).

- **Módulos asignados**: [`src/cluster/`](../../src/cluster/)
- **Entregables concretos**:
  1. **Topología en Anillo**: Conexión TCP saliente hacia el nodo sucesor según la configuración del cluster (`NodoPar`).
  2. **Heartbeats Periódicos**: Hilo emisor de pings con timeout. Si el sucesor no responde, salta al siguiente nodo del anillo y declara la caída.
  3. **Elección Chang-Roberts**: Circulación del mensaje `Eleccion([ids])` por el anillo. Al completarse la vuelta, el nodo vivo con mayor ID es proclamado nuevo Líder.
  4. **Emisor/Receptor de Replicación con ACK**: Despacho de `SyncEventoMsg` hacia las réplicas cuando el nodo actúa como Líder, recepción del ACK de la primera réplica con timeout de 500 ms, y en las réplicas recepción de la mutación para delegar el guardado y responder el ACK.

---

### Integrante B: El Motor de Persistencia y WAL (Disco y Recuperación)

Se encarga de la persistencia atómica en disco, de reconstruir la memoria RAM tras un reinicio y de procesar los reportes impositivos.

- **Módulos asignados**: `src/persistencia/` y `src/bin/reporte_batch.rs`
- **Entregables concretos**:
  1. **Gestor de Sharded WAL**: Manejo append-only de archivos `data/wal_evento_{id}.jsonl` en formato NDJSON (`serde_json`).
  2. **Recuperador de Estado (Crash Recovery)**: Función `Evento::desde_wal(...)` que lee el archivo de punta a punta y reconstruye las butacas y estados en memoria.
  3. **Identificador de Operaciones Huérfanas**: Filtro que detecta aquellas reservas temporales que quedaron en vuelo (sin `VENTA_CONFIRMADA` ni `RESERVA_CANCELADA`) para que el nuevo líder las verifique contra el mock de pagos.
  4. **Logs y Binarios Batch**: Generación de `data/ventas_YYYY_MM_DD.jsonl` y `data/pagos_YYYY_MM.jsonl`, junto al binario ejecutable de reportes batch diario y mensual.

---

### Integrante C: Concurrencia Local y Transacciones (1 Hilo por Evento)

Se encarga de la lógica de asientos en memoria y de orquestar el cobro sin frenar el servidor.

- **Módulos asignados**: [`src/dominio/`](../../src/dominio/), `src/concurrencia/` y [`src/red/`](../../src/red/)
- **Entregables concretos**:
  1. **Actor / Worker por Evento**: Tarea/hilo dedicado por `evento_id` con canal `mpsc` que posee el `Vec<Asiento>` en RAM (cero locks de memoria compartida).
  2. **Lógica de Asientos**: Algoritmo de ventana deslizante para "Sugerir $N$" contiguos en la misma fila y reserva temporal con timestamp de expiración (TTL).
  3. **Orquestador de Compra (2PC Local)**: El worker de red recibe la petición del cliente:
     - Solicita la reserva rápida en memoria al hilo del evento.
     - Llama por TCP al Mock de Pagos (puerto 9001).
     - Si aprueba: confirma la venta en el evento y notifica al Mock de Mails (puerto 9002).
     - Si rechaza o da timeout: solicita la liberación de asientos al hilo del evento.
  4. **Integración con Clientes**: Exposición de endpoints en [`nodo_backend.rs`](../../src/bin/nodo_backend.rs), permitiendo que los followers sirvan lecturas y redireccionen compras hacia el Líder.

---

## 5. Plan de Integración en 3 Pasos Temporales

### Paso 1: Desarrollo Autónomo con Mocks y Tests Unitarios (Días 1 y 2)

Cada integrante avanza en su propia rama de Git sin dependencias cruzadas:

- **Integrante A**:
  - Levanta 3 procesos locales simulando nodos.
  - Verifica que los mensajes de anillo circulen y que al matar un proceso con `Ctrl+C` se detecte el timeout y corra la elección Chang-Roberts correctamente.
- **Integrante B**:
  - Crea tests unitarios escribiendo 100 eventos de prueba en un archivo `wal_evento_test.jsonl`.
  - Cierra el archivo, lo vuelve a abrir y valida que la reconstrucción del estado en RAM devuelva exactamente los asientos esperados.
- **Integrante C**:
  - Implementa el actor del evento con canales `mpsc` y `oneshot`.
  - Corre tests unitarios con 20 hilos concurrentes compitiendo por sugerencias y reservas sobre el mismo evento para asegurar ausencia de condiciones de carrera.

---

### Paso 2: Integración Local en 1 Nodo (Día 3)

Se integran los módulos del **Integrante B** y del **Integrante C** dentro de una instancia de `nodo_backend`:

1. Al ejecutarse una reserva temporal en el Hilo del Evento (C), se invoca al gestor de WAL (B) para realizar el append atómico en disco (Write-Ahead).
2. Se ejecuta una compra completa de punta a punta comunicándose con los mocks reales de Pagos (`cargo run --bin mock_pagos`) y Mail (`cargo run --bin mock_mail`).
3. Se simula una caída apagando el proceso local: al reiniciar el nodo, se comprueba que el estado de asientos se restaure fielmente leyendo el archivo WAL local.

---

### Paso 3: Integración Distribuida del Cluster Completo (Día 4)

Se suma el **Integrante A** con la infraestructura inter-nodos:

1. **Replicación Semi-Sincrónica Activa**:
   - Cada reserva realizada en el Líder (C) se guarda en su WAL (B) y se despacha inmediatamente por el canal de replicación (A) hacia las réplicas.
   - El Líder espera el ACK de al menos 1 réplica antes de responderle al cliente.
   - Las réplicas guardan la entrada en su propio `wal_evento_{id}.jsonl` local y actualizan sus mapas en RAM.
2. **Prueba de Resiliencia ante Caídas (Requisito Crítico de Cátedra)**:
   - Se inician 3 terminales con 3 nodos backend (`ID 1`, `ID 2`, `ID 3`).
   - Se lanza una carga concurrente de compras con `cliente_ventas`.
   - Se interrumpe violentamente el Líder (`kill -9`).
   - **Validación final**:
     - Las réplicas detectan la caída mediante los heartbeats del anillo.
     - Se ejecuta la elección Chang-Roberts y se consagra al nuevo Líder.
     - El nuevo Líder lee su WAL local, detecta operaciones en vuelo, verifica su estado contra el Mock de Pagos y reanuda la venta sin duplicación ni pérdida de asientos.

---

## 6. Contrato de Interfaz Compartida (El Struct de Acuerdo)

Para comenzar a codificar inmediatamente sin esperarse, todos los módulos respetarán el siguiente modelo de datos común (respetando la regla de 1 struct/enum por archivo):

```rust
/// Registro atómico de transacción para el Sharded WAL y replicación de cluster.
pub struct RegistroWalEvento {
    /// Identificador del recital o partido.
    pub evento_id: u32,
    /// Número de secuencia monótonamente creciente propio del evento.
    pub seq: u64,
    /// Timestamp Unix en segundos de la operación.
    pub timestamp: u64,
    /// Identificador unívoco de la transacción de compra.
    pub transaccion_id: String,
    /// Detalle específico de la operación realizada.
    pub tipo: TipoOperacionWal,
}
```

```rust
/// Tipo de mutación registrada sobre los asientos de un evento.
pub enum TipoOperacionWal {
    /// Bloqueo provisorio de asientos con límite temporal (TTL).
    ReservaTemporal {
        cliente_id: u32,
        asientos: Vec<u32>,
        expira_ts: u64,
    },
    /// Venta concretada exitosamente tras cobro en el Mock de Pagos.
    VentaConfirmada {
        asientos: Vec<u32>,
        ticket_ids: Vec<String>,
    },
    /// Liberación de asientos por rechazo de pago o expiración de TTL.
    ReservaCancelada {
        asientos: Vec<u32>,
        motivo: String,
    },
    /// Entrada validada e invalidada para reingreso en el molinete.
    MolineteIngreso {
        ticket_id: String,
        molinete_id: u32,
    },
}
```
