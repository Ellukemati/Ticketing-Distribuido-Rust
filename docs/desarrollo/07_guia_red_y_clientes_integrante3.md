# Guía de Red, Simulación y Benchmarks: Parte 3 (Integrante 3)

> [!NOTE]
> **Rol / Asignación:** Integrante 3  
> **Objetivo:** Implementar el servidor de red (`nodo_backend`), el generador
> de carga masiva (`cliente_ventas` y `cliente_molinete`), y ejecutar el
> **Benchmark de Infraestructura de I/O de Red (ThreadPool Bloqueante vs.
> Tokio Asíncrono)** para proyectar la concurrencia a nivel de sockets hacia el
> primer Check-in.

---

## 1. Contexto y Responsabilidad dentro del Equipo

El Integrante 3 es quien cierra el circuito operativo del sistema:

- **Integrante 1:** Provee el contrato de comunicación (gRPC / NDJSON), el
  trait `MotorReserva` y los mocks externos de pagos y mail.
- **Integrante 2:** Provee los motores de sincronización interna (`Mutex`,
  `MPSC`, `Actix`) y benchmarks de contención en memoria.
- **Integrante 3 (Vos):** Ensambla el servidor `nodo_backend` para exponer el
  `MotorReserva` a través de sockets TCP reales, implementa los clientes CLI
  de prueba y ejecuta el **Benchmark de Red** requerido por el enunciado:
  *"Utilizar programación asincrónica o hilos para atender sockets"*.

---

## 2. El Experimento de Red: ThreadPool Bloqueante vs. Async Tokio

El enunciado exige evaluar formalmente cómo atender múltiples clientes
simultáneos por socket.

### Alternativa A: Servidor Multihilo Bloqueante (`ThreadPool` con `std::net`)

- **Mecanismo:** Un hilo principal acepta conexiones (`TcpListener::accept`) y
  las encola en un pool fijo de workers preasignados (ej: 16 hilos del SO).
- **Limitación Teórica:** Si hay 5.000 clientes conectados manteniendo sockets
  abiertos (keep-alive o latencia de red), el pool se satura: los clientes
  adicionales quedan encolados esperando un worker libre.

### Alternativa B: Servidor Asíncrono No Bloqueante (`Tokio` Tasks)

- **Mecanismo:** `tokio::net::TcpListener` aceptando conexiones y despachando
  una tarea liviana (`tokio::spawn(async move { ... })`) por conexión.
- **Ventaja Teórica:** Cada tarea consume una fracción mínima de memoria
  (~kilobytes frente a los megabytes de stack del SO de un hilo nativo). Puede
  sostener 10.000 conexiones concurrentes con baja sobrecarga de CPU.

---

## 3. Entregables Concretos a Desarrollar

### A. Servidor Principal (`src/bin/nodo_backend.rs`)

Servidor que escucha conexiones de clientes y molinetes:

1. Lee parámetros desde `config.ini` o argumentos CLI (`--puerto 8080`). Atiende
   a los clientes con el servidor asíncrono sobre el runtime Tokio.
2. Recibe peticiones de red (`SugerirAsientos`, `ReservarAsientos`,
   `ValidarIngreso`).
3. Invoca los métodos correspondientes del `MotorReserva` que desarrolló el
   Integrante 2.
4. Devuelve la respuesta al cliente por el socket.

### B. Generador de Carga Masiva: Clientes de Venta (`src/bin/cliente_ventas.rs`)

Simulador de terminales y usuarios concurrentes:

1. Lanza $K$ tareas/hilos concurrentes intentando comprar entradas simultáneas.
2. Admite dos perfiles de carga configurables por CLI:
   - **Baja Contención:** Clientes repartidos comprando en 50 eventos
     diferentes.
   - **Alta Contención (Efecto Estadio Lleno):** Todos los clientes intentando
     reservar asientos contiguos en el mismo evento (ej: cancha chica de 100
     asientos con 500 compradores).
3. **Validación de Integridad:** Reporta compras exitosas y rechazos por
   agotado, verificando que la suma de ventas nunca supere la capacidad.

### C. Simulador de Molinetes en Vivo (`src/bin/cliente_molinete.rs`)

Simulador de acceso a estadios el día del partido:

1. Envía ráfagas continuas de validación de entradas por TCP.
2. Incluye intentos de fraude intencionales (re-enviar dos veces el mismo
   `ticket_id` desde dos terminales distintas simultáneas).
3. Verifica que el backend apruebe el primer ingreso y rechace el segundo en
   tiempo real.

---

## 4. Estructura de Archivos Asignada al Integrante 3

Respetando la regla de **1 struct o enum por archivo**:

```text
src/
├── bin/
│   ├── nodo_backend.rs         # Servidor principal ejecutable por CLI
│   ├── cliente_ventas.rs       # Generador de estrés de compras
│   └── cliente_molinete.rs     # Generador de validación de accesos
├── red/
│   ├── mod.rs
│   ├── servidor_tcp_async.rs   # struct ServidorTcpAsync (Tokio)
│   ├── puerto_clientes.rs      # struct PuertoClientes (abre/cierra según rol)
│   ├── sesion_cliente.rs       # struct SesionCliente (socket individual)
│   └── config_red.rs           # struct ConfigRed (puertos y buffers)
```

---

## 5. El Benchmark del Integrante 3 (A Mostrar en el Check-in)

El Integrante 3 ejecuta el runner de benchmark de red comparando los dos
modos de atención de sockets:

| Configuración | 100 Conexiones | 1.000 Conexiones | 5.000 Conexiones |
| :--- | :--- | :--- | :--- |
| **ThreadPool (16 Workers)** | Latencia baja | Cola saturada | Sube p99 |
| **Tokio Async (Tasks)** | Latencia baja | Estable | Fluido |

### Variables a medir con `/usr/bin/time -v`

- **Consumo de Memoria RAM (RSS)** frente a ráfagas de sockets.
- **Context Switches del Kernel** (`Voluntary` e `Involuntary`).
- **Throughput (req/seg)** atendidas en el servidor backend.

---

## 6. Demostración en Vivo para el Check-in (Flujo Interactivo y de Carga)

Para la reunión de evaluación con los ayudantes, el sistema puede demostrarse tanto mediante estrés masivo como mediante **interacción manual por terminal (Modo REPL)**.

### A. Consola Interactiva por Terminal (`cliente_interactivo` o comando CLI)

Permite ejecutar comandos interactivos por teclado para interactuar en tiempo real con el servidor a través de TCP con formato estético legible:

1. **Crear Nuevo Evento:**

   ```text
   > crear "River vs Boca - Final Libertadores" 10 20
   ┌──────────────────────────────────────────────────────────────┐
   │ EVENTO CREADO EXITOSAMENTE                                   │
   │ ID: 2 | Nombre: River vs Boca - Final Libertadores          │
   │ Dimensiones: 10 filas x 20 asientos (Capacidad: 200)         │
   └──────────────────────────────────────────────────────────────┘
   ```

2. **Pedir Sugerencia de Asientos Contiguos:**

   ```text
   > sugerir 2 4
   ┌──────────────────────────────────────────────────────────────┐
   │ SUGERENCIA DE ASIENTOS CONTIGUOS (Misma Fila)                │
   │ Evento: 2 | Solicitados: 4                                   │
   │ Asientos encontrados: [ Fila 1: #1, #2, #3, #4 ]             │
   └──────────────────────────────────────────────────────────────┘
   ```

3. **Comprar / Reservar Asientos:**

   ```text
   > comprar 2 42 1 2 3 4
   [1/3] Solicitando reserva temporal en servidor... [OK]
   [2/3] Procesando cobro con Mock de Pagos (TCP 9001)... [APROBADO - TX-42-9812]
   [3/3] Despachando ticket digital vía Mock de Mail (TCP 9002)... [ENVIADO]

   ┌──────────────────────────────────────────────────────────────┐
   │ COMPRA CONFIRMADA - TICKETS EMITIDOS                         │
   │ Transacción: TX-42-9812 | Cliente ID: 42                     │
   │ Tickets generados:                                           │
   │  • TK-EV2-AS1-42 (Fila 1, Butaca 1)                          │
   │  • TK-EV2-AS2-42 (Fila 1, Butaca 2)                          │
   │  • TK-EV2-AS3-42 (Fila 1, Butaca 3)                          │
   │  • TK-EV2-AS4-42 (Fila 1, Butaca 4)                          │
   └──────────────────────────────────────────────────────────────┘
   ```

4. **Validar Ingreso en Molinete:**

   ```text
   # Primer intento: Ingreso legítimo
   > validar 2 TK-EV2-AS1-42 1
   ┌──────────────────────────────────────────────────────────────┐
   │ MOLINETE #1: ACCESO PERMITIDO                                │
   │ Ticket: TK-EV2-AS1-42 | Estado: VÁLIDO                       │
   │ Mensaje: ¡Bienvenido al evento!                              │
   └──────────────────────────────────────────────────────────────┘

   # Segundo intento inmediato: Fraude por duplicación
   > validar 2 TK-EV2-AS1-42 2
   ┌──────────────────────────────────────────────────────────────┐
   │ MOLINETE #2: [ALERTA DE SEGURIDAD] ACCESO DENEGADO           │
   │ Ticket: TK-EV2-AS1-42 | Estado: FRAUDE DETECTADO             │
   │ Motivo: El ticket ya fue utilizado para ingresar previamente.│
   └──────────────────────────────────────────────────────────────┘
   ```

5. **Visualizar Mapa de Butacas del Estadio:**

   ```text
   > mapa 2
   Tribuna Principal (Fila 1 a 10):
   Fila 01: [X][X][X][X] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.]
   Fila 02:  [.] [.] [.] [.]  [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.] [.]
   ...
   Referencias: [.] Libre  |  [R] Reservado  |  [X] Ocupado/Ingresado
   ```

---

### B. Demostración de Estrés Concurrente en 3 Terminales

Para evaluar la estabilidad concurrente bajo carga extrema:

1. **Terminal 1 (Mocks):**

   ```bash
   cargo run --bin mock_pagos
   # En otra pestaña/proceso:
   cargo run --bin mock_mail
   ```

2. **Terminal 2 (Servidor):**

   ```bash
   cargo run --bin nodo_backend -- --puerto 8080
   ```

3. **Terminal 3 (Stress Masivo):**

   ```bash
   cargo run --bin cliente_ventas -- --clientes 200 --evento 1 --concurrente
   ```

4. **Resultado Visual a Mostrar:**
   - En Terminal 1 se ven los pagos aprobándose en milisegundos con logs en `logs/pagos_mes.jsonl`.
   - En Terminal 2 se ve el flujo concurrente procesándose sin contención destructiva ni deadlocks.
   - En Terminal 3 el cliente muestra el resumen consolidado:
     `"200 solicitudes simultáneas: 50 compras aprobadas, 150 rechazadas por capacidad. 0 SOBREVENTAS."`
