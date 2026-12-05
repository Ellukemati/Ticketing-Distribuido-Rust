# Reporte del experimento de concurrencia: evolución de `MotorMutex` y `MotorMpsc` hacia `MotorDesacoplado`

Este reporte evalúa las estrategias de concurrencia en memoria para proteger el
estado de los eventos y fundamenta la decisión final de arquitectura del motor de
reservas. El diseño inicial de las variantes y las hipótesis previas están en
[`docs/diseno/05_diseno_variantes_concurrencia.md`](../../diseno/05_diseno_variantes_concurrencia.md).
Los datos crudos de esta carpeta respaldan tanto la evaluación inicial (`MotorMutex`
contra `MotorMpsc`) como la evolución posterior a la defensa (**`MotorDesacoplado`**
con molinetes *lock-free*).

## 1. Objetivo

El enunciado exige decidir los mecanismos de sincronización que mantienen la
consistencia del inventario mediante una evaluación formal con métricas (memoria,
CPU, latencia, throughput y complejidad del código). Tras la defensa oral, además,
se incorporó el requisito de **evitar un lock único por evento durante cualquier
operación** y presentar un modelo de concurrencia claro y sin ambigüedades para los
eventos.

## 2. Variantes comparadas

| Variante | Cómo protege el estado de cada evento | Rol en la arquitectura |
| :--- | :--- | :--- |
| `mutex` | Un único `Mutex<EstadoEvento>` por evento que serializa asientos, reservas, tickets y molinetes juntos. | Prototipo base evaluado originalmente. |
| `mpsc` | Un hilo dueño por evento con buzón acotado `sync_channel(4096)` y canal de respuesta por comando (versión con `std` del modelo de actores). | Prototipo comparado y descartado para el motor de eventos. |
| **`desacoplado`** | Separa dominios por evento: `Mutex<Evento>` acotado a asientos y `reservas_activas`, y [`RegistroTickets`](../../../src/concurrencia/registro_tickets.rs) **100 % *lock-free*** (arreglos atómicos por asiento) para `puede_ingresar` y `validar_ingreso`. | **Motor en producción** (combinado con `CacheAnalytics` en `SesionCliente`). |
| `referencia` | `EstadoEvento` sin sincronización desde un solo hilo. Es el piso de la lógica sobre `EstadoEvento`. Solo se mide con 1 hilo. | Línea base secuencial. |

### 2.1 Diseño *lock-free* de `RegistroTickets` en `MotorDesacoplado`

En `MotorMutex` y `MotorMpsc`, cada ticket se almacena en un `HashMap<String, Ticket>`
bajo el mismo lock o hilo dueño que protege la grilla de asientos: un aluvión de
molinetes bloqueaba las ventas y viceversa.

En `MotorDesacoplado`, como los asientos de un evento están numerados densamente de
`1` a $N$, `RegistroTickets` reemplaza ese `HashMap` por dos vectores de tamaño fijo
indexados por `asiento_id - 1` (**9 bytes por asiento**):

- `estados: Vec<AtomicU8>` con transiciones monotónicas: `NO_EMITIDO (0)` →
  `EMITIDO (1)` → `USADO (2)`.
- `duenos: Vec<AtomicU64>` con el `PedidoId` dueño del asiento.
- `ingresados: AtomicUsize` con la cantidad total de ingresos aceptados.

**Propiedades de memoria (*memory ordering*) y consistencia:**

1. **Publicación al confirmar (`emitir`):** solo habilita si el estado es
   `NO_EMITIDO` (evitando reactivar tickets ya usados ante replays); escribe
   `duenos[i].store(pedido, Relaxed)` y luego `estados[i].store(EMITIDO, Release)`
   antes de soltar `Mutex<Evento>`.
2. **Validación sin locks (`validar_ingreso`):** parsea el formato canónico
   `EV{ev}-S{asiento}-P{pedido}` en cero alocaciones (validando evento, rango
   `1..=N`, `PedidoId == 0` permitido y rechazando ceros a la izquierda, signos u
   overflow). Luego carga `estados[i].load(Acquire)`: si es `EMITIDO`, verifica
   `duenos[i].load(Relaxed) == pedido` (garantizado visible por la relación
   *Release–Acquire*) y ejecuta un único `compare_exchange(EMITIDO, USADO, AcqRel,
   Acquire)`. Exactamente un molinete gana entre N concurrentes y solo el ganador
   ejecuta `ingresados.fetch_add(1, Relaxed)`.
3. **Coherencia en fotos (`ingresados <= vendidos`):** `listar_eventos` lee
   `tickets.ingresados()` **antes** de tomar `Mutex<Evento>`. Como ambos contadores
   son monotónicos y ningún ticket se emite antes de marcar `Vendido`, un lector
   que entra al lock antes de una confirmación necesariamente observó `ingresados`
   antes de que ese ticket pudiera existir (`happens-before`).

## 3. Cómo se mide

### 3.1 La carga

Cada corrida lanza `HILOS` hilos de carga en lazo cerrado que repiten este ciclo:

1. Sugerir entre 1 y 4 asientos (lectura sobre `Evento`).
2. Reservar un bloque contiguo de 1 a 4 asientos al azar con un pedido único.
3. Si la reserva se aceptó, confirmarla (10 %) o liberarla (90 %).
4. Validar un ticket de la preventa elegido al azar (operación de molinete).

El 10 % / 90 % mantiene el evento en estado estacionario sin agotarse; **el
benchmark mide el motor directamente, sin red, pagos, mail ni WAL**. Se prueban
dos escenarios:

- **E1, evento caliente:** todos los hilos trabajan sobre un único evento.
- **E2, eventos repartidos:** la carga se reparte al azar entre 50 eventos.

La corrida completa combina 1, 4, 16 y 64 hilos con 100, 1.000 y 100.000 llamadas
y 5 repeticiones por combinación (**390 corridas**, cada una en un proceso
independiente). Al final de cada corrida se verifican todas las invariantes (cero
sobreventas, tickets coincidentes y cero dobles ingresos). Las 390 corridas
resultaron válidas.

### 3.2 Qué se mide y en qué unidades

La ventana medida abarca desde que todos los hilos están listos hasta que el último
termina (preparación y verificación quedan afuera):

| Métrica | Qué es | Unidad |
| :--- | :--- | :--- |
| Throughput | Llamadas al motor por segundo. Más alto es mejor. | ops/s |
| p50 / p99 | Latencia mediana y percentil 99 por llamada (medidas con `Instant`). | µs |
| CPU por llamada | Tiempo de CPU total en la ventana dividido las llamadas. Más bajo es mejor. | µs |
| Núcleos medios | CPU de la ventana dividida la duración. | CPUs |
| Ctx. voluntarios | Bloqueos voluntarios (lock o canal) por llamada. | cantidad / llamada |
| Ctx. involuntarios | Desalojos de CPU por el planificador del SO durante la ventana. | cantidad |
| Memoria pico | RSS máximo durante la ventana (leído de `/proc`, convertido a MiB). | MiB |

## 4. Entorno de medición

| | Corrida actual (con `MotorDesacoplado`) | Corrida inicial (`mutex` vs `mpsc`) |
| :--- | :--- | :--- |
| Fecha | 03/12/2026, 19:58 | 23/11/2026, 03:30 |
| Commit | `ac40eaa` | `4e9fa87` |
| Corridas | 390 (3 motores + referencia) | 270 (2 motores + referencia) |
| CPU | AMD Ryzen 5 5600: 6 núcleos físicos, 12 hilos | igual |
| Sistema | Ubuntu 24.04.5 LTS nativo, kernel Linux 7.0.0-43-generic | igual |
| Compilador | `rustc` 1.94.0, modo release | igual |
| Frecuencia de la CPU | gobernador `performance` | gobernador `performance` |
| Estado previo | apps pesadas cerradas | carga 0,20 |

Con 16 y 64 hilos hay más hilos ejecutables que los 12 hilos de hardware (6 núcleos
con SMT), lo que permite observar explícitamente el efecto de la sobresuscripción.

## 5. Resultados con 100.000 llamadas

Las corridas de 100 y 1.000 llamadas duran menos de 1 ms y tienen más ruido; las
conclusiones se apoyan en las de 100.000 llamadas. Cada celda es el promedio de 5
corridas (las medianas, mínimos, máximos y desviaciones completas están en
[`benchmark_concurrencia_20261203_195824_resumen.md`](benchmark_concurrencia_20261203_195824_resumen.md)).

### 5.1 Evento caliente (E1)

| Hilos | Variante | Throughput (ops/s) | p50 (µs) | p99 (µs) | CPU por llamada (µs) | Núcleos medios | Ctx. vol. por llamada | Ctx. invol. | Memoria pico (MiB) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | `referencia` | 5.129.273 | 0,100 | 0,82 | 0,19 | 1,00 | 0,000 | 2 | 11,7 |
| 1 | `mutex` | 5.056.001 | 0,110 | 0,80 | 0,20 | 1,00 | 0,000 | 1 | 11,8 |
| 1 | `mpsc` | 104.363 | 9,237 | 12,62 | 10,52 | 1,10 | 2,000 | 11 | 11,9 |
| 1 | **`desacoplado`** | **5.727.384** | 0,110 | **0,55** | **0,17** | 1,00 | 0,000 | 2 | **8,8** |
| 4 | `mutex` | 3.593.809 | 0,287 | 11,60 | 0,89 | 3,18 | 0,037 | 9 | 11,6 |
| 4 | `mpsc` | 486.516 | 7,119 | 15,35 | 6,50 | 3,15 | 1,057 | 12 | 12,2 |
| 4 | **`desacoplado`** | **5.481.383** | **0,240** | **8,00** | **0,66** | 3,62 | **0,018** | **4** | **8,8** |
| 16 | `mutex` | 2.172.869 | 1,958 | 54,34 | 4,27 | 9,27 | 0,311 | 2.717 | 11,8 |
| 16 | `mpsc` | 581.167 | 26,449 | 41,47 | 6,73 | 3,91 | 1,011 | 30 | 12,7 |
| 16 | **`desacoplado`** | **3.423.385** | **0,437** | 46,02 | **3,00** | 10,25 | **0,185** | **1.741** | **9,1** |
| 64 | `mutex` | 2.184.331 | 2,914 | 240,87 | 5,21 | 11,37 | 0,372 | 2.550 | 12,8 |
| 64 | `mpsc` | 578.659 | 107,822 | 134,59 | 6,78 | 3,92 | 1,016 | 26 | 14,3 |
| 64 | **`desacoplado`** | **3.426.010** | **0,439** | 220,04 | **3,43** | 11,71 | **0,211** | **1.446** | **10,0** |

### 5.2 Eventos repartidos (E2, 50 eventos)

| Hilos | Variante | Throughput (ops/s) | p50 (µs) | p99 (µs) | CPU por llamada (µs) | Núcleos medios | Ctx. vol. por llamada | Ctx. invol. | Memoria pico (MiB) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | `referencia` | 5.122.473 | 0,106 | 0,77 | 0,20 | 1,00 | 0,000 | 2 | 11,5 |
| 1 | `mutex` | 5.028.163 | 0,112 | 0,78 | 0,20 | 1,00 | 0,000 | 1 | 11,5 |
| 1 | `mpsc` | 93.059 | 10,307 | 14,34 | 10,97 | 1,02 | 2,000 | 33 | 24,8 |
| 1 | **`desacoplado`** | **5.495.290** | 0,114 | **0,53** | **0,18** | 1,00 | 0,000 | 2 | **8,5** |
| 4 | `mutex` | 13.172.336 | 0,142 | 1,02 | 0,26 | 3,37 | 0,001 | 5 | 11,7 |
| 4 | `mpsc` | 325.826 | 11,888 | 18,80 | 12,62 | 4,11 | 1,965 | 281 | 25,0 |
| 4 | **`desacoplado`** | **16.816.288** | **0,135** | **0,57** | **0,21** | 3,56 | **0,000** | **4** | **8,7** |
| 16 | `mutex` | 22.028.712 | 0,192 | 2,35 | 0,39 | 8,64 | 0,006 | 26 | 12,0 |
| 16 | `mpsc` | 624.864 | 22,792 | 63,00 | 15,92 | 9,95 | 1,762 | 27.193 | 25,8 |
| 16 | **`desacoplado`** | **27.463.745** | 0,196 | **1,05** | **0,30** | 8,28 | **0,001** | **8** | **8,9** |
| 64 | `mutex` | 22.735.218 | 0,200 | 3,75 | 0,43 | 9,84 | 0,009 | 67 | 12,9 |
| 64 | `mpsc` | 768.556 | 68,282 | 274,28 | 15,12 | 11,62 | 1,533 | 12.059 | 27,5 |
| 64 | **`desacoplado`** | **29.702.405** | **0,199** | **1,10** | **0,32** | 9,55 | **0,003** | **13** | **9,9** |

### 5.3 Lectura de los resultados

- **`MotorDesacoplado` mejora simultáneamente todas las métricas frente a
  `MotorMutex`:**
  - **En evento caliente (E1):** gana **+52,5 %** con 4 hilos (`5,48 M` vs
    `3,59 M`), **+57,5 %** con 16 hilos (`3,42 M` vs `2,17 M`) y **+56,8 %** con
    64 hilos (`3,43 M` vs `2,18 M`). La latencia mediana `p50` cae **4,5×** con
    16 hilos (`0,437 µs` vs `1,958 µs`) y **6,6×** con 64 hilos (`0,439 µs` vs
    `2,914 µs`), porque las validaciones en molinetes (25 % del ciclo) ya no hacen
    cola ni compiten por `Mutex<Evento>`.
  - **Menos bloqueos y menos CPU:** en E1, los cambios de contexto voluntarios por
    llamada caen entre **−41 % y −52 %**, los involuntarios entre **−36 % y
    −43 %**, y el costo de CPU por llamada baja entre **−25 % y −34 %**.
  - **En 50 eventos repartidos (E2):** escala hasta **29,7 M ops/s** con 64 hilos
    (+30,6 % sobre `mutex` y **38,6×** sobre `mpsc`), recortando el `p99` un
    **−71 %** (`1,10 µs` frente a `3,75 µs`).
  - **Menor consumo de memoria y más rápido que `referencia` en 1 hilo:**
    `desacoplado` consume entre **−22 % y −26 % menos RAM** que `mutex` (`8,5–10,0
    MiB` frente a `11,5–12,9 MiB`) e incluso supera a la referencia secuencial con
    1 hilo (`5,73 M` frente a `5,13 M`). Esto se debe a que `EstadoEvento` (usado
    por `referencia`, `mutex` y `mpsc`) guarda tickets en un `HashMap<String,
    Ticket>` con claves en heap y hashing en cada consulta, mientras que
    `RegistroTickets` usa arreglos contiguos de 9 bytes por asiento e indexación
    directa $O(1)$ sin alocaciones.
- **`MotorMpsc` mantiene el mismo patrón estructural:** paga un ida y vuelta por
  canal (`2,000` cambios de contexto voluntarios por llamada con 1 hilo, `~10,5 µs`
  de CPU por llamada) y en E2 su memoria pico sube a `24,8–27,5 MiB` por los 50
  canales acotados `sync_channel(4096)` (uno por hilo dueño). Su única ventaja
  puntual sigue siendo la cola `p99` bajo sobresuscripción extrema en un único
  evento (16 y 64 hilos en E1), a costa de ~6× menos throughput y un `p50` hasta
  **245× peor** que `desacoplado`.
- **Por qué `Mutex<Evento>` (y no `RwLock<Evento>`) para la grilla de asientos:**
  una vez desacoplados los molinetes (`RegistroTickets` *lock-free*) y las
  consultas de analytics (`CacheAnalytics`), sobre `Evento` solo quedan escrituras
  breves de nanosegundos (`reservar`, `confirmar`, `liberar`) y `sugerir_asientos`.
  En secciones críticas tan cortas, `Mutex` tiene menor overhead que `RwLock` y
  evita *writer starvation* bajo `pthread_rwlock` en Linux.

## 6. Contraste con las hipótesis iniciales

Las hipótesis originales se plantearon para `MotorMutex` vs `MotorMpsc`
([`docs/diseno/05_diseno_variantes_concurrencia.md`](../../diseno/05_diseno_variantes_concurrencia.md),
sección 6), y siguen plenamente vigentes tras incorporar `MotorDesacoplado`:

| Hipótesis | Resultado | Evidencia |
| :--- | :--- | :--- |
| **H1.** Con un evento caliente y secciones críticas cortas, memoria compartida rinde mejor que `MotorMpsc`. | Confirmada | En E1 con 64 hilos, `mutex` rinde 3,8× más que `mpsc` y `desacoplado` 5,9× más (con `p50` de `0,44 µs` vs `107,8 µs`). |
| **H2.** `MotorMpsc` tiene mejor cola `p99` bajo contención extrema, aunque su `p50` sea peor. | Confirmada solo con sobresuscripción en E1 | En E1 con 16 y 64 hilos `mpsc` mantiene menor `p99` (`41,5` y `134,6 µs`), pero a costa de ~6× menos throughput y `p50` de `26–108 µs`. En E2 pierde en todas las métricas. |
| **H3.** `MotorMpsc` usa más memoria por los buzones de los hilos dueños. | Confirmada en E2 con buzones acotados | En E2 (50 eventos) `mpsc` usa `24,8–27,5 MiB` frente a `8,5–9,9 MiB` de `desacoplado` (`~2,8×` más). |
| **H4.** Con muchos eventos repartidos, los motores escalan con los núcleos. | Confirmada | `desacoplado` escala de `5,50 M` (1 hilo) a `29,70 M` ops/s (64 hilos, 5,4× con 6 núcleos físicos / SMT). |

## 7. Complejidad del código

Líneas medidas sobre `src/concurrencia/` excluyendo comentarios y líneas en blanco
(las tres variantes comparten `dominio/evento.rs`; `mutex` y `mpsc` además
comparten `estado_evento.rs` con 84 líneas de código):

| | `MotorMutex` | `MotorMpsc` | `MotorDesacoplado` |
| :--- | :--- | :--- | :--- |
| Archivos propios | 1 (`motor_mutex.rs`) | 2 (`motor_mpsc.rs`, `comando_evento.rs`) | 2 (`motor_desacoplado.rs`, `registro_tickets.rs`) |
| Líneas de código | 96 (+84 compartidas) | 261 (220 + 41; +84 compartidas) | 276 (135 + 141) |
| Líneas totales (con docs) | 136 | 364 (292 + 72) | 399 (186 + 213) |
| Primitivas de sincronización | 1 `Mutex` por evento | 1 hilo + `sync_channel(4096)` + oneshot por llamada | 1 `Mutex<Evento>` para asientos + `AtomicU8`/`AtomicU64`/`AtomicUsize` *lock-free* para tickets |
| Cierre | automático | `Drop` con cierre ordenado y `join` | automático (cero hilos propios) |
| Por qué no hay deadlock | un solo lock, nunca anidado | el dueño nunca espera al llamador | a lo sumo un lock (`Mutex<Evento>`); los molinetes no toman ningún lock |

El código adicional de `MotorDesacoplado` frente a `MotorMutex` se concentra
íntegramente en `RegistroTickets` (141 líneas sin `unsafe`, validado por pruebas
unitarias, de estrés y diferenciales contra `MotorMutex` y `MotorMpsc`), sin
introducir hilos extra ni lógica de ciclo de vida.

## 8. Limitaciones y alcance frente al WAL

- **Mide el motor en memoria aislado:** no incluye TCP, NDJSON, cobros externos ni
  WAL. En una compra completa, el cobro externo (50–80 ms) y la escritura durable
  en disco dominan la latencia percibida por el cliente.
- **Interacción actual con `MotorConWal`:** `MotorDesacoplado` ya es el motor
  conectado en producción por `MotorRecuperado` y `nodo_backend`. Sin embargo, en
  el modo con persistencia, `MotorConWal` actualmente retiene un `Mutex` por evento
  mientras persiste en disco (`sync_data`) y replica por quórum TCP. Por ese motivo,
  en `nodo_backend` con WAL el desacoplamiento de molinetes recién se verá reflejado
  de punta a punta cuando la capa de persistencia (`src/persistencia/`, a cargo de
  otro integrante del grupo) libere ese lock durante el I/O de disco/red. En
  memoria (y en modo `--sin-wal`), `MotorDesacoplado` ya elimina por completo el
  acoplamiento entre molinetes y ventas.
- **Carga de lazo cerrado y mezcla fija (25 % molinetes):** en un escenario de
  apertura de puertas con mayor proporción de molinetes frente a compras, la
  ventaja relativa de `MotorDesacoplado` sobre `MotorMutex` es aún mayor.

## 9. Decisión final

El servidor utiliza **`MotorDesacoplado`** (con **`CacheAnalytics`** encima para
consultas de analytics y cartelera en `SesionCliente`):

- Supera a `MotorMutex` y `MotorMpsc` en throughput, latencia mediana, latencia p99
  en multi-evento, CPU por llamada, cambios de contexto y memoria pico.
- Resuelve el bloqueo mutuo entre molinetes y ventas en memoria sin `unsafe`, sin
  hilos adicionales y sin riesgo de deadlock.
- Mantiene claro el mapa de modelos de concurrencia del sistema:
  - **Eventos (asientos + molinetes + analytics):** `MotorDesacoplado` (`Mutex<Evento>`
    y `RegistroTickets` *lock-free*) + `CacheAnalytics` (foto compartida).
  - **Plano de control del cluster:** modelo de actores en `NodoControl`.
  - **Red de clientes:** Tokio `async` + `spawn_blocking` acotado con `Semaphore(1024)`.
  - **`MotorMutex` y `MotorMpsc`:** se conservan en el repositorio únicamente como
    variantes evaluadas de referencia y prueba diferencial.

## 10. Cómo reproducirlo

```bash
# Corrida completa (390 corridas, ~2 min); guarda el CSV y el resumen en esta carpeta.
./scripts/correr_benchmark_concurrencia.sh todo
```

Archivos de evidencia en esta carpeta:

- `benchmark_concurrencia_20261203_195824.csv` y su `_resumen.md`: corrida actual
  con `MotorMutex`, `MotorMpsc`, `MotorDesacoplado` y `referencia` (`ac40eaa`).
- `benchmark_concurrencia_20261123_033031.csv` y su `_resumen.md`: corrida
  original previa a las correcciones (`4e9fa87`).
- `benchmark_concurrencia_20261103_185734.csv` y su `_resumen.md`: primera corrida
  de verificación de reproducibilidad.
