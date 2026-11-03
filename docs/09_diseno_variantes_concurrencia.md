# Diseño de las variantes de concurrencia del motor de reservas

> [!NOTE]
> **Estado: decidido.** Las decisiones de la sección 8 están confirmadas por el integrante. Los resultados del benchmark irán en `docs/experimentos/` cuando existan. Lo que se dice sobre costo y rendimiento (sección 6) son **hipótesis**, no resultados.

## 1. Alcance

El dominio (`Evento`, reserva en dos fases, "Sugerir N") ya está resuelto y probado en un solo hilo. Falta decidir **cómo se comparte entre muchos hilos**. Para mantenerlo simple se implementan dos variantes detrás del trait `MotorReserva`, más una referencia, todo con la biblioteca estándar:

| Variante | Mecanismo | Se implementa con |
| :--- | :--- | :--- |
| `MotorMutex` | Un `Mutex` por evento | `std::sync::Mutex` |
| `MotorMpsc` | Un hilo dueño por evento que recibe mensajes | `std::thread` y `std::sync::mpsc` |
| Referencia | Un solo hilo, sin trait ni sincronización | `EstadoEvento` usado directamente |

## 2. Punto de partida

- **`Evento` no tiene locks.** Sus operaciones validan todo antes de modificar nada: el "todo o nada" sale de ese orden, no de un lock. El lock (o el hilo dueño) solo evita que dos operaciones se intercalen.
- **El trait usa `&self` y exige `Send + Sync`.** Quien lo implemente necesita mutabilidad interior segura (un `Mutex` o un canal).
- **El mock actual** (`MotorReservaMock`) usa dos `RwLock` globales. `reservar_asientos` bloquea el mapa entero, así que una reserva en un evento frena a todos los demás, y `confirmar_reserva` toma dos locks. Las variantes evitan ambos problemas.
- **Criterio de aceptación:** cada variante debe pasar los casos K1 a K7 de `tests/comun/`, que están validados contra un motor con defectos deliberados (`tests/roto/`).

## 3. Decisiones comunes

### 3.1 Un `EstadoEvento` por evento

Un solo tipo agrupa todo lo que pertenece a un evento:

```rust
struct EstadoEvento {
    evento: Evento,
    tickets: HashMap<String, Ticket>,
}
```

Sus métodos no tienen locks: `sugerir` recibe `&self` (solo lee) y `reservar`, `confirmar`, `liberar` y `validar_ingreso` reciben `&mut self`. Ambas variantes lo envuelven, así que **solo cambia la sincronización**: la comparación es justa y la emisión de tickets (`entry().or_insert()`, que evita rehabilitar un ticket usado al reconfirmar) se escribe una vez.

Los tickets viven acá porque `validar_ingreso` ya recibe el `evento_id`. Así no hay un lock global de tickets y ninguna operación necesita dos locks.

### 3.2 Catálogo inmutable y partición por evento

Los motores se construyen con todos sus eventos (`nuevo(eventos: Vec<Evento>)`). El mapa `evento_id -> sincronización del evento` no cambia después, por lo que se consulta **sin lock**. Un evento ausente devuelve `EventoInexistente`.

Las operaciones sobre eventos distintos no comparten ningún lock ni canal. El caso difícil es el contrario: miles de pedidos sobre el **mismo** evento y los mismos asientos (el "efecto Taylor Swift"). Ahí la partición no ayuda y se ve la diferencia real entre las variantes.

## 4. Variantes

### 4.1 `MotorMutex`

**Estructura:** `HashMap<u32, Mutex<EstadoEvento>>`. Cada operación busca el `Mutex` del evento, lo toma, ejecuta el método de `EstadoEvento` y lo suelta al salir del alcance (el guard se libera solo).

- **Qué se protege:** el `Evento` y sus tickets, con un único lock por evento.
- **Por qué no hay deadlock:** cada operación toma exactamente un lock y lo suelta antes de devolver. Nunca se pide un segundo con uno tomado, así que no hay "mantener y esperar" (una de las cuatro condiciones de Coffman) y no puede formarse una espera circular.
- **Equidad:** `std` no garantiza el orden de adquisición (no es FIFO). Con secciones críticas cortas se espera que la espera sea acotada, pero hay que medir el p99.
- **Si un hilo entra en pánico con el lock tomado:** el lock queda envenenado y las operaciones siguientes devuelven `ErrorReserva::LockEnvenenado` (ya existe).
- **Costo:** `sugerir` también toma el lock exclusivo. Con eventos grandes recorre todos los asientos con el lock tomado y retrasa a las reservas.

### 4.2 `MotorMpsc`

**Estructura:** un hilo por evento es el único dueño de su `EstadoEvento`. El motor guarda `HashMap<u32, Sender<ComandoEvento>>`. No hay locks sobre los datos.

**Flujo de una operación:**

1. El llamador crea un canal de respuesta (`std` no tiene `oneshot`, se usa un `mpsc::channel()` de un solo mensaje).
2. Envía al dueño un `ComandoEvento` con los parámetros y el `Sender` de la respuesta.
3. El dueño, en un bucle `recv()`, ejecuta el método de `EstadoEvento` y responde.
4. El llamador espera el resultado con `recv()`.

- **Qué se protege:** el `EstadoEvento` pertenece a un solo hilo, así que no hay datos compartidos. La exclusión mutua sale de que el dueño atiende un mensaje a la vez. Es la versión con `std` del modelo de actores de la materia.
- **Por qué no hay deadlock:** el dueño nunca espera a un llamador: solo responde por un canal cuyo envío no bloquea. Los llamadores esperan al dueño, pero el dueño no espera a nadie, así que no hay ciclo en el grafo de espera. Habría autodeadlock si el dueño se enviara mensajes a sí mismo y esperara la respuesta; `EstadoEvento` no conoce al motor, así que no puede pasar.
- **Equidad:** la cola es FIFO, por lo que no hay starvation por construcción dentro de un evento.
- **Si un hilo entra en pánico:** si cae el dueño, `send` y `recv` fallan. Se agrega `ErrorReserva::CanalCerrado`.
- **Cierre ordenado:** al destruir el motor hay que soltar primero todos los `Sender` (para que el `recv` del dueño termine) y después hacer `join` de los hilos. Con el orden inverso, `join` espera para siempre. Se implementa en un `Drop`.
- **Costo:** por operación se crea un canal, se envían dos mensajes y hay dos cambios de contexto. `sugerir` hace cola detrás de las reservas. Con `mpsc::channel()` sin límite, bajo sobrecarga la cola crece sin tope y consume memoria.

### 4.3 Referencia de un solo hilo

`EstadoEvento` usado directamente desde un solo hilo. No puede implementar `MotorReserva` porque el trait exige `&self` y `Sync`, y mutar con `&self` sin ningún lock no compila en Rust seguro (`RefCell` no es `Sync`). Sirve para dos cosas:

- **Oráculo de corrección:** un test diferencial aplica la misma secuencia pseudoaleatoria y determinista de operaciones a la referencia y a cada variante, en un solo hilo, y compara todas las respuestas. Si difieren, hay un bug en la variante.
- **Línea base del benchmark:** el costo de la lógica de negocio sin sincronización, que es el techo de rendimiento.

## 5. Comparación

| Aspecto | `MotorMutex` | `MotorMpsc` |
| :--- | :--- | :--- |
| Primitivas | `Mutex` | `thread`, `mpsc` |
| Locks por operación | 1 | 0 |
| Orden de atención | no garantizado | FIFO |
| Falla por pánico | lock envenenado | canal cerrado |
| Hilos extra | 0 | 1 por evento |
| Memoria extra | ninguna | cola de mensajes y canales |
| Deadlock | no (1 lock, sin anidar) | no (el dueño no espera) |
| Cierre | automático | `Drop` con `join` |

## 6. Hipótesis a contrastar con el benchmark

Son predicciones antes de medir. Si los resultados las contradicen, se documenta y se explica por qué.

1. **H1.** Con un evento caliente y secciones críticas cortas, `MotorMutex` rinde igual o mejor que `MotorMpsc`: los dos cambios de contexto por operación del canal cuestan más que esperar un lock.
2. **H2.** `MotorMpsc` tiene la mejor cola de latencia (p99) bajo contención extrema por su orden FIFO, aunque su mediana (p50) sea peor.
3. **H3.** `MotorMpsc` usa más memoria bajo sobrecarga por su cola sin límite; `MotorMutex` mantiene una memoria estable. El benchmark actual no la puede validar: la carga es de lazo cerrado (cada hilo espera su respuesta antes de pedir otra cosa), así que la cola nunca tiene más mensajes que hilos. La diferencia de memoria que se observe vendrá de los hilos dueños y de los canales, no de una cola que crece.
4. **H4.** Con muchos eventos repartidos, ambas escalan con la cantidad de núcleos; el mock actual no, por su lock global.

## 7. Alternativas descartadas o postergadas

- **`RwLock` por evento (postergada).** Solo ayudaría si `sugerir` fuera la operación dominante o muy lenta. Como `EstadoEvento::sugerir` recibe `&self`, agregarla después es sumar un archivo sin tocar el resto. Se evalúa si el benchmark muestra que `sugerir` es el cuello de botella.
- **Locks por fila o por rango de asientos.** Permitiría reservar en paralelo dentro de un evento (tomando los locks en orden creciente de fila para evitar el ciclo), pero el índice de pedidos es compartido y la complejidad sube mucho.
- **Concurrencia optimista con versiones.** Cada operación copia el estado, lo modifica y lo escribe si la versión no cambió. Es la mitad de lo que hace el motor roto `ActualizacionPerdida`, más el chequeo de versión. Con 64 hilos sobre los mismos asientos, 63 harían trabajo que se descarta, y copiar un evento grande es caro.
- **Atómicos por asiento.** La reserva de varios asientos con "todo o nada" exigiría un protocolo de reversión. No se vio en clase.
- **`tokio` y `actix`.** No se usan: `MotorMpsc` es la versión con `std` de la misma idea.

## 8. Decisiones tomadas

| # | Decisión | Resolución |
| :--- | :--- | :--- |
| D1 | Catálogo de eventos | Inmutable, se pasa a `nuevo(...)` |
| D2 | Dónde viven los tickets | Dentro de `EstadoEvento` |
| D3 | Cola de `MotorMpsc` | `mpsc::channel()` sin límite; se agrega `ErrorReserva::CanalCerrado` |
| D4 | Hilos dueños | Uno por evento |
| D5 | Variante optimista | No se implementa |
| D6 | Cantidad de variantes | Dos (`MotorMutex` y `MotorMpsc`) más la referencia. `RwLock` queda postergada |

## 9. Verificación y medición

**Corrección:** cada variante pasa K1 a K7 (un archivo de tests por variante que reutiliza `tests/comun/`) y el test diferencial contra la referencia, con una secuencia pseudoaleatoria y determinista (generador propio, sin crate `rand`).

**Rendimiento:** en modo `--release`, con la misma lógica de negocio en ambas, repitiendo cada corrida y reportando la mediana.

| Escenario | Descripción |
| :--- | :--- |
| E1: evento caliente | Todos los hilos sobre el mismo evento y los mismos asientos |
| E2: eventos repartidos | 50 eventos, cada hilo sobre uno distinto |

**Métricas:**

- Throughput (ops/s) y latencia promedio, p50, p95 y p99 con `RunnerBenchmark`.
- CPU, cambios de contexto y memoria pico de la ventana medida, leídos de `/proc` dentro del proceso (CPU por hilo con `schedstat`, sin contar al hilo que mide). `/usr/bin/time -v` mide el proceso completo, con la preparación y la verificación, y se guarda aparte como contraste. Cada combinación es un proceso por repetición, orquestado por `scripts/correr_benchmark_concurrencia.sh`.
- Complejidad del código: líneas por archivo, cantidad de primitivas de sincronización y de sitios con `lock()` o `send()`, y una valoración escrita de qué hay que razonar para convencerse de que es correcta.
- Invariantes al final de cada corrida: tickets entregados menores o iguales a la capacidad y ningún asiento en dos tickets.

**Por qué no se usa `RunnerBenchmark`:** su closure es `Fn() -> usize` sin estado por hilo ni identificador de pedido propio, no mide CPU ni memoria, y `ResultadoBenchmark` trunca las latencias a microsegundos enteros, que es más que lo que dura una llamada. El benchmark de concurrencia tiene su propio driver y calcula los percentiles en nanosegundos con las mismas constantes.

## 10. Archivos previstos

Un tipo de dato por archivo:

```text
src/concurrencia/
├── mod.rs
├── estado_evento.rs      # struct EstadoEvento
├── comando_evento.rs     # enum ComandoEvento (MotorMpsc)
├── motor_mutex.rs        # struct MotorMutex
└── motor_mpsc.rs         # struct MotorMpsc
tests/
├── test_concurrencia_mutex.rs
├── test_concurrencia_mpsc.rs
└── test_diferencial_variantes.rs
src/bin/
└── benchmark_concurrencia.rs
```
