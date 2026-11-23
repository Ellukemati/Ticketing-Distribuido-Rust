# Reporte del experimento de concurrencia: `MotorMutex` contra `MotorMpsc`

Este reporte evalúa dos formas de proteger el estado de un evento en el motor de
reservas y decide cuál usa el servidor. El diseño de las variantes y las
hipótesis previas están en
[`docs/diseno/05_diseno_variantes_concurrencia.md`](../../diseno/05_diseno_variantes_concurrencia.md).
Los datos crudos de esta carpeta son la evidencia de las ejecuciones.

## 1. Objetivo

El enunciado pide decidir los algoritmos que mantienen la consistencia del
inventario "con una evaluación formal con métricas": uso de memoria, uso de CPU,
tiempos de respuesta y complejidad del código. La pregunta concreta es qué
variante del motor conviene en el servidor cuando muchos hilos reservan, venden
y validan entradas a la vez, sin sobreventas.

## 2. Variantes comparadas

Las tres comparten la misma lógica de dominio (`EstadoEvento`), de modo que solo
cambia la sincronización.

| Variante | Cómo protege el estado |
| :--- | :--- |
| `mutex` | Un `Mutex` por evento. Cada operación toma ese único lock, ejecuta y lo suelta. |
| `mpsc` | Un hilo dueño por evento, que es el único que toca el estado. Los demás le mandan un comando por un canal `mpsc` y esperan la respuesta. |
| `referencia` | `EstadoEvento` sin ninguna sincronización, usado desde un solo hilo. Es el piso: lo más rápido que puede ir la lógica. Solo se mide con 1 hilo. |

## 3. Cómo se mide

### 3.1 La carga

Cada corrida lanza `HILOS` hilos de carga. Cada hilo representa a un cliente que
pide sin pausa, y repite este ciclo hasta completar su parte de las llamadas:

1. Sugerir entre 1 y 4 asientos (el resultado no se usa, solo se mide).
2. Reservar un bloque de entre 1 y 4 asientos al azar, con un pedido único.
3. Si la reserva se aceptó, confirmarla (10 %) o liberarla (90 %).
4. Validar un ticket de una preventa elegido al azar, como en un molinete.

La carga es de lazo cerrado: cada hilo espera la respuesta antes de pedir lo
siguiente. Las reservas que chocan con un asiento ocupado se rechazan y se
cuentan como conflictos; no confirman ni liberan nada.

El 10 % y el 90 % solo existen para que los eventos no se agoten. Si todas las
reservas se confirmaran, el evento se vendería por completo en pocas decenas de
compras y el resto de la corrida sería de errores `SinDisponibilidad`. No modelan
ninguna tasa real de pagos: **el benchmark habla directamente con el motor, sin
sesión, orquestador, API de pagos, mail ni WAL**. En las corridas de 100.000
llamadas el porcentaje realmente confirmado fue de entre 9,95 % y 10,03 %.

Se prueban dos escenarios:

- **E1, evento caliente:** todos los hilos trabajan sobre un único evento.
- **E2, eventos repartidos:** la carga se reparte al azar entre 50 eventos.

La corrida completa combina 1, 4, 16 y 64 hilos con 100, 1.000 y 100.000
llamadas, y repite cada combinación 5 veces: 270 corridas. Cada corrida se
ejecuta en un proceso aparte.

Al terminar cada corrida se verifica que ningún asiento se haya vendido dos
veces, que los tickets entregados coincidan con las confirmaciones exitosas y
que ningún ticket haya entrado dos veces. Si algo falla, la corrida termina con
error y el script se detiene. Las 270 corridas fueron válidas.

### 3.2 Qué se mide y en qué unidades

La ventana medida va desde que todos los hilos están listos hasta que el último
termina. La preparación y la verificación quedan afuera.

| Métrica | Qué es | Unidad |
| :--- | :--- | :--- |
| Throughput | Llamadas al motor por segundo: llamadas dividido la duración de la ventana. Más alto es mejor. | ops/s |
| p50 | Latencia mediana de una llamada: la mitad de las llamadas tardó menos. Es la llamada típica. | µs |
| p99 | El 99 % de las llamadas tardó eso o menos. Es la cola: lo que vive la llamada más desafortunada. | µs |
| CPU por llamada | Tiempo de CPU de todos los hilos en la ventana, dividido las llamadas. Más bajo es mejor. | µs |
| Núcleos medios | CPU de la ventana dividida la duración: cuántas CPUs lógicas estuvieron ocupadas en promedio. | CPUs |
| Cambios de contexto voluntarios | Veces que un hilo cedió la CPU porque se bloqueó (lock o canal). | cantidad |
| Cambios de contexto involuntarios | Veces que el sistema operativo le sacó la CPU a un hilo que quería correr. | cantidad |
| Memoria pico | Máximo de memoria residente del proceso durante la ventana, con los datos ya cargados. | MiB |

Cada latencia se mide una por una con `Instant`, y el p99 es el valor que ocupa
la posición `n × 0,99` de las latencias ordenadas. Un µs es una millonésima de
segundo (1 µs = 1.000 ns). La memoria se lee de `/proc` en KiB y se divide por
1.024, así que está en MiB (1 MiB = 1.048.576 bytes) aunque las tablas del
resumen automático digan "MB".

Esas tablas incluyen además la columna "Memoria proceso": el pico de todo el
proceso según `/usr/bin/time -v`, con la preparación y la verificación
posterior incluidas. Se guarda solo como contraste de la memoria pico de la
ventana. El CSV también conserva el p95 y el máximo de la latencia
(`lat_p95_ns` y `lat_max_ns`) y la CPU del proceso entero (`cpu_proceso_s`).

## 4. Entorno de medición

| | |
| :--- | :--- |
| Fecha y duración | 23/11/2026, 03:30, 83 s |
| Commit | `4e9fa87`, árbol sin cambios |
| CPU | AMD Ryzen 5 5600: 6 núcleos físicos y 12 hilos de hardware, 1 socket |
| Sistema | Ubuntu 24.04.5 LTS nativo (no WSL), kernel Linux 7.0.0-43-generic |
| Compilador | `rustc` 1.94.0, modo release |
| Frecuencia de la CPU | gobernador `performance` en los 12 CPUs |
| Estado previo | carga de 0,20; VS Code, Discord y dos procesos de Chrome inactivos |

Los 12 hilos de hardware son 6 núcleos con SMT, así que 12 CPUs lógicas no rinden
el doble que 6. Los 64 hilos de carga superan ampliamente ese número: con 16 y
con 64 hilos hay más hilos listos que CPUs. Eso es deliberado, porque permite ver
el comportamiento bajo sobresuscripción.

## 5. Resultados con 100.000 llamadas

Las corridas de 100 y 1.000 llamadas tienen una ventana de menos de un
milisegundo y son demasiado ruidosas para comparar: sirven solo para ver la
tendencia. Las conclusiones se apoyan en las de 100.000. Cada celda es el
promedio de 5 corridas. Conviene mirar la mediana junto con el promedio, porque
un valor atípico mueve el promedio pero no la mediana. Los datos completos
(media, mediana, mínimo, máximo y desviación) están en
[`benchmark_concurrencia_20261123_033031_resumen.md`](benchmark_concurrencia_20261123_033031_resumen.md).

### 5.1 Evento caliente (E1)

| Hilos | Variante | Throughput (ops/s) | p50 (µs) | p99 (µs) | CPU por llamada (µs) | Núcleos medios | Ctx. vol. por llamada | Ctx. invol. | Memoria pico (MiB) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | referencia | 4.748.089 | 0,112 | 0,81 | 0,21 | 0,99 | 0,000 | 2 | 12,7 |
| 1 | mutex | 4.648.764 | 0,120 | 0,82 | 0,21 | 1,00 | 0,000 | 2 | 12,6 |
| 1 | mpsc | 104.463 | 8,963 | 14,1 | 10,37 | 1,08 | 2,000 | 68 | 12,7 |
| 4 | mutex | 3.330.217 | 0,309 | 12,4 | 0,94 | 3,14 | 0,042 | 10 | 12,5 |
| 4 | mpsc | 406.215 | 9,576 | 18,8 | 7,33 | 2,96 | 1,123 | 23 | 12,9 |
| 16 | mutex | 2.222.243 | 1,621 | 58,0 | 3,99 | 8,87 | 0,283 | 2.643 | 12,8 |
| 16 | mpsc | 547.483 | 27,916 | 47,0 | 6,91 | 3,79 | 1,011 | 66 | 13,5 |
| 64 | mutex | 2.149.608 | 2,715 | 264,3 | 5,13 | 11,01 | 0,361 | 2.911 | 13,8 |
| 64 | mpsc | 535.993 | 114,272 | 180,8 | 7,10 | 3,81 | 1,017 | 105 | 15,3 |

### 5.2 Eventos repartidos (E2)

| Hilos | Variante | Throughput (ops/s) | p50 (µs) | p99 (µs) | CPU por llamada (µs) | Núcleos medios | Ctx. vol. por llamada | Ctx. invol. | Memoria pico (MiB) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | referencia | 4.487.480 | 0,120 | 0,85 | 0,22 | 1,00 | 0,000 | 2 | 13,2 |
| 1 | mutex | 4.433.536 | 0,121 | 0,83 | 0,22 | 0,99 | 0,000 | 7 | 13,2 |
| 1 | mpsc | 89.420 | 10,678 | 16,8 | 11,21 | 1,00 | 2,000 | 104 | 13,4 |
| 4 | mutex | 12.279.842 | 0,146 | 1,04 | 0,27 | 3,36 | 0,002 | 10 | 13,3 |
| 4 | mpsc | 313.587 | 12,111 | 21,3 | 12,92 | 4,05 | 1,966 | 460 | 13,9 |
| 16 | mutex | 19.627.955 | 0,202 | 4,16 | 0,43 | 8,44 | 0,007 | 35 | 13,7 |
| 16 | mpsc | 591.575 | 23,097 | 78,9 | 16,20 | 9,58 | 1,766 | 27.847 | 14,8 |
| 64 | mutex | 20.595.127 | 0,212 | 7,08 | 0,48 | 9,87 | 0,010 | 74 | 14,7 |
| 64 | mpsc | 724.273 | 69,496 | 312,7 | 15,14 | 10,97 | 1,541 | 12.694 | 16,7 |

### 5.3 Lectura de los resultados

- **Un lock sin competencia casi no cuesta.** Con 1 hilo, `mutex` rinde un 2,1 %
  (E1) y un 1,2 % (E2) menos que la referencia, y su p50 es prácticamente igual.
- **`mpsc` paga un viaje de ida y vuelta por llamada.** Con 1 hilo tiene 2,000
  cambios de contexto voluntarios por llamada: uno para esperar al dueño y otro
  para recibir la respuesta. Eso explica sus unos 10 µs de CPU por llamada, unas
  48 veces más que `mutex`, y su p50 de 9 a 11 µs frente a 0,12.
- **En E1 todo se serializa en un solo punto.** El throughput de `mutex` baja a
  medida que se suman hilos (4,65 M, 3,33 M, 2,22 M, 2,15 M) porque se disputan
  el mismo lock. El de `mpsc` se estanca en unas 540.000 ops/s con 16 y 64
  hilos: es lo que tarda el hilo dueño en atender un mensaje a la vez.
- **En E2 `mutex` escala con las CPUs y se detiene en el techo.** Pasa de 4,43 M
  con 1 hilo a 12,28 M con 4 (2,8 veces) y a 19,63 M con 16 (4,4 veces). De 16 a
  64 hilos sube solo un 5 %, porque ya no quedan CPUs. `mpsc` escala menos en
  términos absolutos (de 0,09 M a 0,72 M).
- **Los cambios de contexto involuntarios aparecen con la sobresuscripción.** Con
  `mutex` en E1 son 2.643 con 16 hilos y 2.911 con 64, frente a 10 con 4 hilos. En
  `mpsc` con E2 son 27.847 con 16 hilos: hay 50 hilos dueños (uno por evento) más
  los 16 de carga, es decir 66 hilos para 12 CPUs.
- **La memoria casi no distingue las variantes.** `mpsc` usa entre 0,1 y 2,0 MiB
  más que `mutex`, y la diferencia crece con la cantidad de hilos dueños.

## 6. Contraste con las hipótesis

Las hipótesis se escribieron antes de medir
([`docs/diseno/05_diseno_variantes_concurrencia.md`](../../diseno/05_diseno_variantes_concurrencia.md),
sección 6).

| Hipótesis | Resultado | Evidencia |
| :--- | :--- | :--- |
| **H1.** Con un evento caliente y secciones críticas cortas, `MotorMutex` rinde igual o mejor que `MotorMpsc`. | Confirmada | En E1 `mutex` rinde 44,5 veces más con 1 hilo, 8,2 con 4, 4,1 con 16 y 4,0 con 64. Su p50 es mejor en todos los casos. |
| **H2.** `MotorMpsc` tiene la mejor cola (p99) bajo contención extrema, aunque su p50 sea peor. | Confirmada, solo con sobresuscripción | En E1 con 16 hilos el p99 de `mpsc` es un 19 % menor (47,0 contra 58,0 µs) y con 64 hilos un 32 % menor (180,8 contra 264,3 µs). Con 1 y 4 hilos, y en todo E2, gana `mutex`. |
| **H3.** `MotorMpsc` usa más memoria bajo sobrecarga por su cola sin límite. | No validada | La carga es de lazo cerrado: la cola nunca supera la cantidad de hilos. Solo se observó que `mpsc` usa de 0,1 a 2,0 MiB más, atribuible a los hilos dueños y los canales, no a una cola que crece. |
| **H4.** Con muchos eventos repartidos, ambas escalan con los núcleos; el mock actual no. | Confirmada en lo medido | `mutex` llega a 4,6 veces el throughput de 1 hilo y se frena al agotar las CPUs, y `mpsc` a 8,1 veces. El mock con lock global no está en este benchmark, así que esa parte no se midió. |

H2 tiene un matiz: la ventaja de `mpsc` en la cola solo aparece con un único
evento disputado por más hilos que CPUs, y se paga con unas 4 veces menos
throughput y un p50 de 17 a 42 veces peor.

## 7. Complejidad del código

Líneas medidas sobre el código actual, sin comentarios ni líneas en blanco.
Ambas variantes comparten `estado_evento.rs` (69 líneas de código), donde está
toda la lógica de dominio una sola vez.

| | `MotorMutex` | `MotorMpsc` |
| :--- | :--- | :--- |
| Archivos propios | 1 (`motor_mutex.rs`) | 2 (`motor_mpsc.rs` y `comando_evento.rs`) |
| Líneas de código | 73 | 219 (187 y 32) |
| Líneas totales, con comentarios | 103 | 311 (254 y 57) |
| Estructuras de sincronización | un `Mutex` por evento | un hilo por evento, un `enum` de comandos y un canal de respuesta por llamada |
| Cierre | automático | `Drop` que suelta los emisores y espera con `join` (el orden importa) |
| Error propio | lock envenenado | `CanalCerrado` |
| Por qué no hay deadlock | un solo lock, nunca anidado | el dueño nunca espera a un llamador |

`MotorMpsc` necesita unas 3 veces más código y más conceptos que defender
(canales, ciclo de vida de los hilos, orden de cierre). No hace falta una métrica
más fina para ver la diferencia de esfuerzo.

## 8. Reproducibilidad

Una corrida anterior (3/11/2026, en la misma PC; el sistema operativo y el
gobernador de frecuencia no se registraron) dio resultados equivalentes: con
100.000 llamadas el throughput difirió como máximo un 6 % en las 18
combinaciones, y las proporciones entre variantes se mantuvieron (por ejemplo,
en E1 con 16 hilos `mutex` rindió 3,9 veces lo de `mpsc` y en la corrida de
hoy 4,1 veces). Los datos de ambas están en esta carpeta.

## 9. Limitaciones

- **Mide el motor aislado.** No incluye sockets, sesión, cobro, mail ni WAL. Un
  cobro tarda entre 30 y 50 ms en el mock, y una operación del motor, unos
  microsegundos. De punta a punta, la elección de la variante casi no cambia lo
  que percibe un cliente: el límite lo marca el pago.
- **Carga de lazo cerrado.** No se mide el comportamiento bajo sobrecarga real,
  con una cola que crece (H3).
- **Una sola máquina.** Los números absolutos dependen del hardware, y esta tiene
  SMT. Las conclusiones relativas (proporciones y forma de las curvas) son las
  que se sostienen.
- **Una sola mezcla de operaciones.** Los porcentajes de confirmación y de
  liberación son constantes del benchmark, no una medición del sistema real.
- **Ventanas cortas.** Con 100 y 1.000 llamadas el ruido domina.
- **Costo de medir.** Cronometrar cada llamada con `Instant` suma unas decenas de
  nanosegundos, iguales en todas las variantes. Pesa más en los valores de
  décimas de microsegundo de `mutex`.

## 10. Decisión

El servidor usa **`MotorMutex`**, que es lo que ya arma `nodo_backend`.

- Gana en throughput (de 4 a casi 50 veces según el caso), en latencia típica, en CPU
  por llamada (hasta 50 veces menos) y en simplicidad del código (3 veces menos).
- Pierde solo en la cola de latencia, y solo cuando un único evento es disputado
  por más hilos que CPUs. Esta decisión se tomó cuando el servidor tenía un modo con
  un pool de 16 workers, que acotaba esa disputa; hoy ese modo no existe y el
  servidor atiende cada petición en un hilo bloqueante de Tokio (hasta 512 por
  defecto), así que la disputa por un evento no tiene ese tope. Los cobros lentos
  siguen acotándola, porque la petición espera el cobro lejos del lock del motor.
- `MotorMpsc` se conserva en el repositorio como prototipo evaluado, la versión
  con `std` del modelo de actores.

La decisión vale para el motor aislado. Al integrar el WAL, el costo dominante
pasa a ser el disco: en este equipo un `append` con `sync_data` tarda unos
0,5 ms (medición puntual de 3.000 operaciones seguidas, fuera de este
benchmark), mucho más que cualquier operación del motor. Ese costo es común a
las dos variantes, así que la diferencia entre ellas deja de importar para el
rendimiento total. Lo único que podría volver a favorecer a `MotorMpsc` es
agrupar varias escrituras en un solo `sync_data`, algo que el hilo dueño
facilita y que hoy no está implementado.

## 11. Cómo reproducirlo

```bash
# Corrida completa (unos 80 s, 270 corridas); guarda el CSV y el resumen en esta carpeta.
./scripts/correr_benchmark_concurrencia.sh todo
```

Requiere Linux y `/usr/bin/time`. Para correr una sola combinación, la prueba
corta y los códigos de salida, ver la sección del benchmark de concurrencia del
[README](../../../README.md). Los datos de esta carpeta son:

- `benchmark_concurrencia_20261123_033031.csv` y su `_resumen.md`: corrida
  principal, con el entorno documentado arriba.
- `benchmark_concurrencia_20261103_185734.csv` y su `_resumen.md`: corrida
  anterior, usada solo como verificación de reproducibilidad.
