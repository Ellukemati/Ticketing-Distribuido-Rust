# Plan de Trabajo en Pasos y Asignación de Tareas (Cluster y Concurrencia)

Este documento define la división modular del trabajo entre los 3 integrantes del equipo para implementar el cluster distribuido en anillo, la persistencia con Sharded WAL y el motor concurrente de eventos.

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

## 2. Responsabilidades Detalladas por Integrante

### Integrante A: La Red Distribuida (Ring, Heartbeats y Elección)

Se encarga de la comunicación **inter-nodos** a través del puerto privado del cluster (`puerto_cluster`).

- **Módulos asignados**: [`src/cluster/`](../src/cluster/)
- **Entregables concretos**:
  1. **Topología en Anillo**: Conexión TCP saliente hacia el nodo sucesor según la configuración del cluster (`NodoPar`).
  2. **Heartbeats Periódicos**: Hilo emisor de pings con timeout. Si el sucesor no responde, salta al siguiente nodo del anillo y declara la caída.
  3. **Elección Chang-Roberts**: Circulación del mensaje `Eleccion([ids])` por el anillo. Al completarse la vuelta, el nodo vivo con mayor ID es proclamado nuevo Líder.
  4. **Emisor/Receptor de Replicación**: Envío de `SyncEventoMsg` hacia las réplicas cuando el nodo actúa como Líder, y recepción en las réplicas para delegar el guardado.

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

- **Módulos asignados**: [`src/dominio/`](../src/dominio/), `src/concurrencia/` y [`src/red/`](../src/red/)
- **Entregables concretos**:
  1. **Actor / Worker por Evento**: Tarea/hilo dedicado por `evento_id` con canal `mpsc` que posee el `Vec<Asiento>` en RAM (cero locks de memoria compartida).
  2. **Lógica de Asientos**: Algoritmo de ventana deslizante para "Sugerir $N$" contiguos en la misma fila y reserva temporal con timestamp de expiración (TTL).
  3. **Orquestador de Compra (2PC Local)**: El worker de red recibe la petición del cliente:
     - Solicita la reserva rápida en memoria al hilo del evento.
     - Llama por TCP al Mock de Pagos (puerto 9001).
     - Si aprueba: confirma la venta en el evento y notifica al Mock de Mails (puerto 9002).
     - Si rechaza o da timeout: solicita la liberación de asientos al hilo del evento.
  4. **Integración con Clientes**: Exposición de los endpoints en [`nodo_backend.rs`](../src/bin/nodo_backend.rs) para terminales de venta y molinetes.

---

## 3. Plan de Integración en 3 Pasos Temporales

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

1. Al ejecutarse una reserva temporal en el Hilo del Evento (C), se invoca al gestor de WAL (B) para realizar el append atómico en disco.
2. Se ejecuta una compra completa de punta a punta comunicándose con los mocks reales de Pagos (`cargo run --bin mock_pagos`) y Mail (`cargo run --bin mock_mail`).
3. Se simula una caída apagando el proceso local: al reiniciar el nodo, se comprueba que el estado de asientos se restaure fielmente leyendo el archivo WAL local.

---

### Paso 3: Integración Distribuida del Cluster Completo (Día 4)

Se suma el **Integrante A** con la infraestructura inter-nodos:

1. **Replicación Activa**:
   - Cada reserva realizada en el Líder (C) se guarda en su WAL (B) y se despacha inmediatamente por el canal de replicación (A) hacia las réplicas.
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

## 4. Contrato de Interfaz Compartida (El Struct de Acuerdo)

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
