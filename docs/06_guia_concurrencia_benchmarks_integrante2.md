# Guía de Concurrencia y Benchmarking: Parte 2 (Integrante 2)

> [!NOTE]
> **Rol / Asignación:** Integrante 2  
> **Objetivo:** Implementar los 3 motores de concurrencia bajo el trait común
> `MotorReserva`, diseñar la partición de 1 hilo/actor por evento, y armar el
> generador de carga para la triple comparativa de métricas (100, 1.000 y
> 100.000 llamadas).

---

## 1. El Planteo Arquitectónico: 1 Thread / Actor por Evento

Para evitar contención artificial entre espectáculos no relacionados, el estado
se particiona por `EventoId`:

- Las operaciones sobre el **Evento A** jamás bloquean al **Evento B**.
- El punto de prueba de contención extrema es el **"Efecto Taylor Swift /
  Selección"**: miles de peticiones simultáneas sobre el **mismo** evento y los
  mismos asientos.

```text
                    [Handler gRPC / TCP]
                              │
               ┌──────────────┴──────────────┐
               ▼                             ▼
       [Evento 1 Worker]             [Evento 2 Worker]
      (Asientos 1..50.000)          (Asientos 1..50.000)
```

---

## 2. Los Tres Motores a Implementar

Cada motor debe cumplir con `impl MotorReserva for EngineX`.

### Motor A: Memoria Compartida (`MutexEngine`)

- **Estructura:** `Arc<RwLock<HashMap<EventoId, Mutex<EstadoEvento>>>>`.
- **Comportamiento:**
  - Lectura de cartelera y sugerencias usa el lock compartido.
  - La reserva adquiere el `Mutex` exclusivo del evento, valida contigüidad,
    cambia estados a `ReservadoTemporal` y **libera el lock de inmediato**.
- **Expectativa:** Rendimiento alto con baja contención, degradación de
  latencia p99 cuando miles de hilos compiten por el mismo evento debido a la
  contención del lock.

### Motor B: Canales y Paso de Mensajes (`MpscEngine`)

- **Estructura:** Cada evento tiene un bucle coordinador en una tarea asíncrona
  escuchando un canal `tokio::sync::mpsc::Receiver<MensajeEvento>`.
- **Mecanismo:** La petición envía un comando junto a un canal unidireccional
  de retorno (`tokio::sync::oneshot::Sender<Respuesta>`).
- **Expectativa:** Cero locks, eliminación de race conditions por construcción,
  orden FIFO predecible y contención mitigada a nivel cola de mensajes.

### Motor C: Actores con Actix (`ActixEngine`)

- **Estructura:** Cada evento es un `actix::Actor`.
- **Mecanismo:**
  - `SugerirAsientosMessage` y `ReservarAsientosMessage` son structs derivados
    con `actix::Message`.
  - El actor procesa en su buzón (`Handler<T>`) las mutaciones de asientos en
    nanosegundos.
  - Cuando el asiento queda temporalmente reservado, delega el pago disparando
    un mensaje asíncrono a un actor coordinador de pagos sin detener su buzón de
    reservas.
- **Expectativa:** Aislamiento total de estado, modelo idiomático en sistemas
  reactivos y sobrecarga mínima frente al canal nativo.

---

## 3. Plan de Pruebas de Carga y Métricas Formales

El runner de benchmarks debe someter a cada motor a tres niveles de escala:

| Carga | Tareas | Escenario 1: Normal | Escenario 2: Estrés |
| :--- | :--- | :--- | :--- |
| **Bajo** | $100$ | 50 eventos repartidos | Todos sobre Evento 1 |
| **Medio** | $1.000$ | 50 eventos repartidos | Todos sobre Evento 1 |
| **Alto** | $100.000$ | 50 eventos repartidos | Todos sobre Evento 1 |

### Métricas a capturar obligatoriamente

Para cada corrida de benchmark exportar los siguientes valores:

1. **Throughput:** Peticiones resueltas por segundo ($\text{ops/seg}$).
2. **Latencia:** Promedio, percentil 95 (p95) y percentil 99 (p99) en
   milisegundos.
3. **Uso de Recursos en Linux:**
   - Lanzar la ejecución con `/usr/bin/time -v target/release/...`
   - Extraer `Maximum resident set size` (pico de RAM en KB).
   - Extraer `% CPU` y `Voluntary / Involuntary context switches`.
4. **Verificación de Invariantes:** Asientos vendidos totales $\le$ capacidad
   del estadio; cero sobreventas registradas.

---

## 4. Estructura de Archivos Asignada al Integrante 2

Respetando la restricción de **1 tipo de dato por archivo**:

```text
src/concurrencia/
├── mod.rs
├── motor_reserva_mutex.rs      # impl MotorReserva con Mutex
├── motor_reserva_mpsc.rs       # impl MotorReserva con Canales Tokio
├── motor_reserva_actix.rs      # impl MotorReserva con Actores Actix
├── comando_evento.rs           # enum ComandoEvento para MPSC
├── actor_evento.rs             # struct ActorEvento para Actix
└── mensaje_reserva_actix.rs    # struct MensajeReservaActix
benches/
├── benchmark_motores.rs        # Runner de carga con tokio::task::JoinSet
└── metricas_resultado.rs       # struct MetricasResultado para reporte
```

---

## 5. Checklist de Salida para el Check-in

- [ ] Motor Mutex terminado y validado con tests unitarios concurrentes.
- [ ] Motor MPSC terminado con cola de mensajes y `oneshot`.
- [ ] Motor Actix operativo para al menos los flujos de `Sugerir` y `Reservar`.
- [ ] Tabla preliminar generada con los resultados de $100$ y $1.000$
  peticiones para proyectar el caso de $100.000$ en la presentación.
