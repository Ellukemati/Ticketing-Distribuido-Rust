# Especificación de Procesos, Mocks y Protocolo de Sockets

Este documento detalla **qué programas (binarios) debemos construir**, cómo
funcionan los **Mocks externos bien simples** (que reciban por socket, impriman
en terminal y puedan simular fallos) y cómo estructurar el proyecto respetando
la regla de **1 struct por archivo**.

---

## 1. Mapa de Binarios del Proyecto (Procesos Independientes)

El enunciado establece que:

> *"Cada instancia de cada aplicación debe ejecutarse en un proceso
> independiente. Todas las entradas y salidas de las aplicaciones deberán ser
> vía sockets, consola, o en su defecto archivos de texto (csv, json, etc.)."*

En un mismo workspace o proyecto de Cargo (`src/bin/`), podemos tener los
siguientes ejecutables que se corren en distintas terminales:

- **`nodo_backend`**:
  - *Rol*: Servidor principal de ticketing (se levantan $N$ instancias, ej.
    `nodo_backend --id 1 --config config.ini`). Gestiona eventos, reservas,
    pagos, molinetes, analytics y replicación entre nodos.
  - *I/O*: Escucha TCP para clientes y para otros nodos. Habla TCP con
    `mock_pagos` y `mock_mail`. Escribe WAL/logs en disco.
- **`mock_pagos`**:
  - *Rol*: Servidor de mocking de la API externa de pagos. Recibe solicitudes de
    cobro por socket TCP, imprime en terminal el resultado, registra en un log
    (para el batch mensual) y simula aprobaciones, rechazos, demoras o caídas.
  - *I/O*: Escucha TCP (ej. puerto `9001`), imprime en `stdout` y guarda log en
    `logs/pagos.jsonl`.
- **`mock_mail`**:
  - *Rol*: Servidor de mocking de envío de correos. Recibe la orden de enviar
    las entradas digitales al usuario, imprime en consola la confirmación y
    puede simular fallos/timeout.
  - *I/O*: Escucha TCP (ej. puerto `9002`), imprime en `stdout` y guarda log en
    `logs/mails.jsonl`.
- **`cliente_ventas`**:
  - *Rol*: Simulador de terminales de venta / web / app móvil. Puede correrse en
    modo interactivo por consola o en **modo stress** (lanzando $M$ hilos
    concurrentes que piden listar eventos, `"Sugerir N"` y comprar).
  - *I/O*: Se conecta por TCP a los nodos backend. Imprime resultados y métricas
    de tiempo en consola.
- **`cliente_molinete`**:
  - *Rol*: Simulador de los molinetes del estadio el día del partido. Envía
    ráfagas concurrentes de `ValidarIngreso(evento_id, ticket_id)` (incluyendo
    intentos de fraude re-usando el mismo `ticket_id`).
  - *I/O*: Se conecta por TCP a los nodos backend. Imprime ingresos exitosos y
    rechazos por entrada duplicada.
- **`cliente_analytics`**:
  - *Rol*: Consola de monitoreo en tiempo real. Consulta periódicamente (o
    recibe por stream) las ventas e ingresos en vivo de cada partido y los
    imprime en terminal.
  - *I/O*: Se conecta por TCP al backend e imprime tabla en `stdout`.
- **`proceso_batch`**:
  - *Rol*: Proceso impositivo diario y mensual (`--modo diario` o
    `--modo mensual`). Lee los registros de ventas y de pagos, totaliza y genera
    el reporte impositivo en CSV/JSON y consola.
  - *I/O*: Lee archivos de log/sockets y genera `reporte_diario.csv` o
    `reporte_mensual.csv`.

---

## 2. Diseño Ultra-Sencillo de los Mocks (`mock_pagos` y `mock_mail`)

Como bien marcaste, **los servicios externos tienen que ser programas muy
sencillos que impriman en terminal resultados o errores al recibir mensajes**.
Pero además, el enunciado pide:

> *"...los cuales registrarán en sus logs las operaciones, debiendo los mismos
> también poder simular fallas y negaciones de servicio."*

### ¿Cómo hacer que `mock_pagos` sea simple y cumpla el 100% del enunciado?

Configuramos `mock_pagos` con parámetros simples en `config.ini` o flags CLI:

- `tasa_rechazo = 0.10` (10% de las tarjetas son rechazadas por fondos
  insuficientes).
- `tasa_error_servicio = 0.05` (5% simula una negación de servicio / cierre de
  conexión).
- `latencia_ms = 50` (hace un `thread::sleep(Duration::from_millis(50))` antes
  de contestar para que podamos probar la concurrencia de nuestro backend
  mientras espera el pago).

Lo que hace `mock_pagos` al recibir una línea JSON por socket:

1. Lee el JSON:
   `{"transaccion_id": 1042, "cliente_id": 7, "evento_id": 1, "monto": 15000}`.
2. Mira si ya procesó ese `transaccion_id` antes (idempotencia por si un nodo
   backend cayó y el nuevo líder re-consulta el estado).
3. Decide el estado (`Aprobado`, `Rechazado`, `ErrorServicio`).
4. **Imprime en terminal**:

   ```text
   [MOCK PAGOS] Tx #1042 | Cliente 7 | $15000 -> APROBADO (48ms)
   [MOCK PAGOS] Tx #1043 | Cliente 9 | $30000 -> RECHAZADO: Sin fondos
   [MOCK PAGOS] Tx #1044 | Cliente 2 | $15000 -> ERROR: Denegación de servicio
   ```

5. Escribe una línea en `logs/pagos_mes.jsonl` (que después usará el **Proceso
   Batch Mensual** para agrupar por estado final).
6. Le responde por el socket al backend:
   `{"transaccion_id": 1042, "estado": "Aprobado"}\n`.

### ¿Cómo funciona `mock_mail`?

Exactamente igual de sencillo:

1. Recibe por socket TCP el JSON con `cliente_email`, `evento_id`, `asientos` y
   `tickets_ids`.
2. Si no toca simular falla, **imprime en terminal**:

   ```text
   [MOCK MAIL] Enviado a hincha10@fiuba.ar | Evento 1 | Asientos [14, 15]
   ```

3. Guarda el registro en `logs/mails_enviados.log` y devuelve
   `{"enviado": true}\n`.

---

## 3. Protocolo de Comunicación sobre Sockets TCP

En la materia se evaluará la decisión entre dos opciones de protocolo mediante
pruebas comparativas de métricas:

### Alternativa 1: NDJSON (Newline Delimited JSON) sobre TCP

Aprovecha la confirmación de la cátedra para el uso de `serde_json`. Cada
mensaje es una línea de texto terminada en `\n`. Es legible directamente en
consola y trivial de inspeccionar con herramientas estándar de red.

### Alternativa 2: RPC Binario Compacto sobre TCP (OpCode + Length + Payload)

Aborda la crítica al *overhead* de JSON mencionada en clase. La trama se modela
de forma minimalista sin dependencias complejas:

- **1 byte**: `op_code` (ej: `0x01` Listar, `0x02` Sugerir, `0x03` Comprar,
  `0x04` Molinete).
- **4 bytes**: `payload_len` en formato big-endian (`u32::to_be_bytes()`).
- **N bytes**: Carga útil serializada en binario (o campos fijos tipados).

### Benchmark Comparativo a Ejecutar

Para la entrega y los check-ins, mediremos 10.000 operaciones con ambos modos:

- **Ancho de banda**: Bytes totales enviados y recibidos por socket.
- **Rendimiento de CPU**: Microsegundos invertidos en serializar y deserializar.
- **Throughput / Latencia p99**: Peticiones atendidas por segundo en estrés.

### Mensajes de Dominio Cliente y Backend (Independientes del Formato)

1. **`ListarEventos`**:
   - Request: `{"tipo": "ListarEventos"}`
   - Response: Lista de eventos con nombre, cantidad de asientos libres,
     reservados y vendidos en tiempo real, ordenados por id:
     `{"tipo": "EventosListados", "eventos": [{"evento_id": 1, "nombre": "Final", "asientos_totales": 20, "asientos_libres": 17, "asientos_reservados": 0, "asientos_vendidos": 3}]}`
2. **`SugerirAsientos` (El "Sugerir N" confirmado en Discord)**:
   - Request: `{"tipo": "SugerirAsientos", "evento_id": 1, "cantidad": 3}`
   - Response:
     `{"tipo": "AsientosSugeridos", "evento_id": 1, "asientos": [20, 21, 22]}`
3. **`ComprarAsientos`**:
   - Request:
     `{"tipo": "ComprarAsientos", "evento_id": 1, "asientos": [20, 21, 22]}`
   - Response Éxito:
     `{"tipo": "CompraExitosa", "tx_id": 501, "tickets": ["T1", "T2", "T3"]}`
   - Response Error:
     `{"tipo": "ErrorCompra", "motivo": "NoDisponible" | "PagoRechazado"}`
4. **`ValidarIngreso` (Molinete)**:
   - Request:
     `{"tipo": "ValidarIngreso", "evento_id": 1, "ticket_id": "EVT1-A20-991"}`
   - Response:
     `{"tipo": "ResultadoIngreso", "permitido": true}` (o `false` si ya fue
     usado o no existe).
5. **`ConsultarEstado`**:
   - Request: `{"tipo": "ConsultarEstado"}` (sin campos).
   - Response: quién es el nodo y a quién reconoce como líder. Lo contesta
     cualquier nodo, sin redirigir:
     `{"tipo": "EstadoNodo", "nodo_id": 3, "es_lider": true, "lider_id": 3, "direccion_lider": "127.0.0.1:8084"}`.
     No aparece en la traza de peticiones.
6. **`ConsultarAnalytics`**:
   - Request: `{"tipo": "ConsultarAnalytics"}` (sin campos: responde todos los
     eventos).
   - Response: métricas de cada evento (asientos libres y reservados, entradas
     vendidas, ingresados, pendientes de ingreso y recaudación) y, aparte,
     los contadores de cobros y ventas del nodo desde que arrancó:
     `{"tipo": "Analytics", "eventos": [{"evento_id": 1, "nombre": "Final", "asientos_totales": 200, "asientos_libres": 195, "asientos_reservados": 0, "entradas_vendidas": 5, "ingresados": 2, "pendientes_de_ingreso": 3, "recaudacion": 5000}], "compras": {"cobros_aprobados": 2, "cobros_rechazados": 0, "cobros_inciertos": 0, "ventas_confirmadas": 2, "entradas_vendidas": 5, "recaudacion": 5000}}`

---

## 4. Organización de Archivos: Cumpliendo "Un Tipo de Dato por Archivo"

El enunciado tiene una restricción de diseño muy particular que los ayudantes
revisan siempre:

> *"Cada tipo de dato implementado debe ser colocado en una unidad de
> compilación (archivo fuente) independiente."*

### ¿Qué significa esto en la práctica en Rust?

No podemos tener un archivo `protocolo.rs` con 5 `struct` y 3 `enum` adentro.
Cada `struct` o `enum` debe tener su propio archivo `.rs`:

```text
src/
├── lib.rs
├── dominio/
│   ├── mod.rs                 # Solo declara `pub mod ...;` y `pub use ...;`
│   ├── estado_asiento.rs      # Define únicamente `pub enum EstadoAsiento`
│   ├── asiento.rs             # Define únicamente `pub struct Asiento`
│   ├── estado_ticket.rs       # Define únicamente `pub enum EstadoTicket`
│   ├── ticket.rs              # Define únicamente `pub struct Ticket`
│   ├── evento.rs              # Define únicamente `pub struct Evento`
│   └── estadisticas_evento.rs # Define únicamente `pub struct Estadisticas`
├── protocolo/
│   ├── mod.rs
│   ├── pedido_cliente.rs      # Define únicamente `pub enum PedidoCliente`
│   ├── respuesta_servidor.rs  # Define únicamente `pub enum RespuestaServidor`
│   ├── pedido_pago.rs         # Define únicamente `pub struct PedidoPago`
│   ├── respuesta_pago.rs      # Define únicamente `pub struct RespuestaPago`
│   ├── estado_pago.rs         # Define únicamente `pub enum EstadoPago`
│   ├── pedido_mail.rs         # Define únicamente `pub struct PedidoMail`
│   └── mensaje_cluster.rs     # Define únicamente `pub enum MensajeCluster`
├── concurrencia/
│   ├── mod.rs
│   ├── thread_pool.rs         # Define únicamente `pub struct ThreadPool`
│   └── worker.rs              # Define únicamente `pub struct Worker`
└── bin/
    ├── nodo_backend.rs
    ├── mock_pagos.rs
    ├── mock_mail.rs
    ├── cliente_ventas.rs
    ├── cliente_molinete.rs
    ├── cliente_analytics.rs
    └── proceso_batch.rs
```

> [!IMPORTANT]
> Adoptar esta estructura de carpetas desde el Día 1 evita tener que
> refactorizar 3.000 líneas de código la noche anterior a la entrega.
