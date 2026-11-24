# Reporte del experimento de analytics: cuánto frenan las consultas a las ventas

Este reporte mide el costo de responder consultas de analytics sobre las ventas y
decide si hace falta algo más complejo que lo que hay. El experimento se corrió
**dos veces**: antes y después de que el motor dejara de recorrer todos los asientos
para contar. La primera corrida mostró una inanición casi total de `MotorMutex`; la
segunda muestra que desapareció. Los datos crudos y el resumen automático de cada
corrida están en esta carpeta.

## 1. Objetivo

Para responder una consulta de analytics (o la cartelera de eventos, que usa la misma
operación, `listar_eventos`), el motor toma el lock del evento y cuenta libres,
reservados y vendidos. La pregunta es si eso frena las ventas, y si por eso hacen
falta contadores incrementales o una foto cacheada del resumen. El diseño de las
alternativas está en la decisión 6 de
[`docs/diseno/01_arquitectura_y_decisiones_diseno.md`](../../diseno/01_arquitectura_y_decisiones_diseno.md).

Las dos corridas se distinguen por cómo cuenta `Evento::contar_por_estado`:

| | Antes (commit `83d2ac8`) | Después (commit `cf7b8fc`) |
| :--- | :--- | :--- |
| Costo de una consulta | recorre todos los asientos: $O(\text{asientos})$ | mantiene el contador `vendidos` y recorre los pedidos del evento, vigentes o ya vendidos: $O(\text{pedidos})$ |
| Datos | `datos_crudos_antes_optimizacion.csv` y `resumen_antes_optimizacion.md` | `datos_crudos.csv` y `resumen.md` |

El cambio de código llegó en el commit `c6fb9aa`, entre las dos corridas. Para
reproducir la corrida "antes" hay que compilar desde `83d2ac8`.

## 2. Cómo se midió

Es el mismo procedimiento en las dos corridas.

- **Carga:** 4 hilos vendedores y entre 0 y 8 lectores. Todos usan **el mismo
  evento**, que es el peor caso, porque compiten por el mismo lock.
  - **Cada vendedor** repite, sin pausa y esperando cada respuesta: elegir al azar una
    cantidad `k` de 1 a 4 asientos y un asiento inicial, reservar ese bloque contiguo
    con un pedido único y, si la reserva se aceptó, **liberarla de inmediato**. Si el
    bloque choca con otro vendedor, cuenta un conflicto y sigue. **Nunca confirma una
    venta** y no sugiere asientos ni valida tickets (a diferencia del experimento 02,
    que confirma el 10 % de las reservas). Por eso en el evento hay como máximo un
    pedido por vendedor (4 en total) y ninguna venta confirmada.
  - **Cada lector** llama a `listar_eventos`, y con pausa duerme entre consultas
    (`thread::sleep`).
- **Combinaciones:** `MotorMutex` y `MotorMpsc`, eventos de 200 y de 50.000
  asientos, y 5 niveles de lectores: 0, 1, 4 y 8 que consultan sin pausa, y 4 que
  consultan una vez por milisegundo (a ritmo fijo, unas 3.700 consultas por
  segundo en total).
- **Ventana:** 1 segundo por corrida, con calentamiento previo. Se hicieron 5
  repeticiones de cada combinación, intercaladas, para que una deriva del equipo
  no favorezca a ninguna: 100 corridas por experimento, todas válidas.
- **Validez:** al terminar, ningún asiento puede quedar retenido, y cada respuesta
  de cada lector tiene que sumar el total de asientos aunque haya ventas en curso.
- **Métricas:** ventas por segundo, latencia p99 de las ventas, consultas por
  segundo y su latencia, y núcleos medios (la CPU de todos los hilos dividida por la
  duración).

Mide el motor directamente: no incluye red ni JSON. Las tablas muestran la mediana
de las 5 repeticiones.

## 3. Entorno de medición

| | Antes | Después |
| :--- | :--- | :--- |
| Fecha | 23/11/2026 | 24/11/2026 |
| Commit | `83d2ac8` | `cf7b8fc` |
| CPU | AMD Ryzen 5 5600: 6 núcleos físicos y 12 hilos | igual |
| Sistema | Ubuntu 24.04.5 LTS nativo, kernel Linux 7.0.0-43-generic | igual |
| Compilador | `rustc` 1.94.0, modo release | igual |
| Frecuencia de la CPU | gobernador `performance` | gobernador `performance` |
| Estado previo | solo VS Code abierto; carga de 0,5 al empezar | solo VS Code abierto; carga de 0,33 al empezar |

Entre repeticiones de la misma combinación sin lectores, la desviación fue de entre
el 3 % y el 8 %, así que las diferencias menores a un 10 % se interpretan con
cuidado.

## 4. Resultados después de la optimización

### 4.1 Consultas a ritmo fijo: 4 lectores, una consulta por milisegundo cada uno

| Asientos | Variante | Ventas/s sin lectores | Ventas/s con lectores | Variación |
| :--- | :--- | :--- | :--- | :--- |
| 200 | mutex | 3.218.770 | 2.943.163 | −8,6 % |
| 200 | mpsc | 425.201 | 447.039 | +5,1 % |
| 50.000 | mutex | 3.288.610 | 2.962.202 | −9,9 % |
| 50.000 | mpsc | 447.820 | 435.923 | −2,7 % |

Las diferencias están en el orden del ruido entre repeticiones. En `MotorMutex` los
rangos de las 5 repeticiones con y sin lectores se solapan (por ejemplo, con 200
asientos: 2.936.246 a 3.340.041 sin lectores contra 2.720.321 a 3.274.568 con
lectores), así que a este ritmo no se distingue un efecto. Y no depende del tamaño
del evento.

### 4.2 Consultas sin pausa (el peor caso): ventas por segundo

Entre paréntesis, la variación contra la misma variante sin lectores.

| Asientos | Variante | 0 lectores | 1 lector | 4 lectores | 8 lectores |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 200 | mutex | 3.218.770 | 2.334.541 (−27 %) | 1.317.234 (−59 %) | 806.207 (−75 %) |
| 200 | mpsc | 425.201 | 436.006 (+3 %) | 288.068 (−32 %) | 188.410 (−56 %) |
| 50.000 | mutex | 3.288.610 | 2.369.958 (−28 %) | 1.274.286 (−61 %) | 834.272 (−75 %) |
| 50.000 | mpsc | 447.820 | 450.517 (+1 %) | 290.818 (−35 %) | 184.905 (−59 %) |

Con 50.000 asientos los resultados son prácticamente los de 200. El p99 de las
ventas de `MotorMutex` con 8 lectores es de unos 27 µs en los dos tamaños.

## 5. Comparación con la corrida anterior

Ventas por segundo con **50.000 asientos y lectores sin pausa**, que es donde estaba el
problema:

| Variante | Lectores | Antes | Después |
| :--- | :--- | :--- | :--- |
| mutex | 1 | 72 | 2.369.958 |
| mutex | 4 | 22 | 1.274.286 |
| mutex | 8 | 10 | 834.272 |
| mpsc | 1 | 103.194 | 450.517 |
| mpsc | 4 | 28.753 | 290.818 |
| mpsc | 8 | 14.078 | 184.905 |

Y a ritmo fijo (4 lectores, 1 consulta por milisegundo cada uno), con `MotorMutex` y
50.000 asientos: de −24,5 % a −9,9 % (dentro del ruido).

Lo que había antes, para el registro: una consulta con 50.000 asientos tardaba unos
26 a 31 µs con el lock tomado, y los lectores sin pausa lo ocupaban el 97 % al 99 %
del tiempo (37.546 consultas por segundo × 26,3 µs con un lector). Los vendedores
avanzaban a 10 o 72 operaciones por segundo, con un p99 de entre 0,8 y 1 segundo, y
la CPU media era de 1,2 núcleos contra 3,6 sin lectores porque pasaban casi todo el
tiempo dormidos.

## 6. Análisis

- **Una consulta ya no depende de la cantidad de asientos, sino de la de pedidos.**
  En `MotorMutex` tarda entre 0,3 y 0,9 µs (mediana) con 200 y con 50.000 asientos;
  antes tardaba unos 26 µs con 50.000. En este benchmark nunca se confirma una venta
  (cada vendedor reserva y libera), así que hay como máximo 4 pedidos en el evento
  y el recorrido es mínimo. Ese es el caso más favorable para la optimización. En `MotorMpsc` tarda de 9 a 21 µs en los dos tamaños, porque
  cada consulta es un mensaje que espera su turno en la cola del actor.
- **La inanición desapareció.** Con 8 lectores sin pausa, los vendedores de
  `MotorMutex` siguen vendiendo 834.272 operaciones por segundo (antes 10), con un
  p99 de 27 µs (antes 1 segundo) y 9,4 núcleos medios en uso (antes 1,2). El `Mutex`
  de la biblioteca estándar sigue sin ser equitativo: al soltarse no se lo entrega a
  quien espera. Lo que cambió es cuánto dura cada retención. Con una retención de
  menos de 1 µs los vendedores se cuelan antes de dormirse; con una de 26 µs no
  llegan. El ejemplo `cargo run --release --example equidad_mutex` reproduce los dos
  extremos con un `Mutex` y hilos de juguete. Esta explicación es consistente con los
  datos, pero no se la aisló con una medición propia, por ejemplo contando cuántas
  veces se duerme cada vendedor.
- **Sin pausa sigue habiendo una caída grande, pero es competencia por el lock.**
  `MotorMutex` pasa de 3,2 millones de ventas por segundo a 2,3 con un lector y a
  0,8 con ocho (−27 % a −75 %), aunque cada consulta dure menos de 1 µs y no
  cambie con el tamaño del evento. Es el costo de que 12 hilos pidan el mismo lock
  sin parar; no se desglosó cuánto corresponde a esperas y cuánto a que el lock
  cambie de núcleo en cada pedido.
- **`MotorMpsc` degrada de forma gradual y no mejora por el cambio de tamaño.** Atiende
  los mensajes en orden de llegada, así que las consultas hacen cola: con 8 lectores
  pierde entre un 56 % y un 59 %, igual con 200 que con 50.000 asientos. Su ventaja
  contra `MotorMutex` en el peor caso desapareció: `MotorMutex` vende más en todos los
  casos medidos, incluso con 8 lectores (834.272 contra 184.905 con 50.000
  asientos).
- **A ritmo fijo el efecto no se distingue del ruido.** Con 3.700 consultas por
  segundo de menos de 1 µs, los lectores ocupan el lock una fracción mínima del
  tiempo (del orden del 0,3 %). Las variaciones medidas, de −10 % a +5 %, están dentro
  del 3 % al 8 % de desvío entre repeticiones más el efecto de dormirse y despertarse.

## 7. Decisión

- **Para analytics se mantiene el motor tal como está:** contador de vendidos más
  recorrido de los pedidos del evento (para respetar los vencimientos, que dependen
  del instante de la consulta). La decisión anterior, "recorrer los asientos bajo el
  lock", queda reemplazada. Que no haga falta una foto cacheada del resumen está
  medido solo para eventos con pocos pedidos: ver las limitaciones.
- **El motor tiene mucho margen.** Aun en el peor caso medido (8 lectores sin pausa
  sobre el mismo evento), `MotorMutex` vende unas 800.000 operaciones por segundo. Una
  venta real escribe dos registros en el WAL, de unos 0,5 ms cada uno (ver el
  experimento 02), y el WAL de un evento se escribe de a un registro por vez: un
  evento queda en el orden de mil ventas por segundo, unas 800 veces menos de lo
  que aguanta el motor con lectores sin freno.
- **El riesgo que había identificado antes se cerró para eventos con pocos pedidos.**
  Un cliente que consultara sin pausa un evento grande dejaba casi sin ventas a
  `MotorMutex`. Con la consulta barata, ese caso cuesta una caída de ventas del motor,
  pero queda muy por encima de lo que el WAL permite. Falta medirlo con un evento que
  ya tenga muchas ventas confirmadas, donde la consulta recorre más pedidos.
- **Relación con el experimento 02:** `MotorMutex` sigue siendo la elección para
  ventas y molinetes, y la salvedad que había planteado este experimento (tolera mal
  consultas sin freno y `MotorMpsc` se comportaba mejor) ya no aplica.

## 8. Limitaciones

- Una sola máquina, y las dos corridas en días distintos con cargas previas de 0,5 y
  0,33.
- Se mide el motor directo, sin red ni JSON, y con todos los hilos sobre un único
  evento. Cuatro hilos venden siempre; con más vendedores los números cambiarían.
- El ritmo más bajo medido fue de unas 3.700 consultas por segundo. Lo que pasa a
  una consulta por segundo (lo que hace `cliente_analytics`) se deduce, no se midió.
- **Limitación principal: nunca se confirman ventas en el benchmark.** La consulta es
  $O(\text{pedidos})$, y el índice de pedidos de un evento conserva también los pedidos
  ya vendidos (`Evento::confirmar` no los quita; solo `liberar` lo hace) y las reservas
  vencidas hasta que alguien las libere. En las corridas hay como máximo 4 pedidos (uno
  por vendedor, que reserva y libera). En un evento real con muchas ventas el índice
  crece con ellas: con un pedido de un asiento por venta, un estadio lleno llega a
  tantos pedidos como asientos y la consulta vuelve a costar casi lo mismo que
  recorrerlos. No se midió ese caso, y es el que habría que medir antes de afirmar que
  la consulta es barata en cualquier momento del evento.
- Cada hilo guarda como máximo un millón de latencias, así que en las corridas con
  lectores sin pausa las latencias de las consultas corresponden a los primeros
  instantes de la ventana.

## 9. Cómo reproducirlo

```bash
cargo run --release --bin benchmark_analytics -- \
  --salida docs/experimentos/03_analytics/datos_crudos.csv \
  > docs/experimentos/03_analytics/resumen.md
```

Los archivos de esta carpeta son:

- `datos_crudos.csv` y `resumen.md`: la corrida **después** de la optimización, con
  una fila por corrida y las tablas completas (p50 y p99 de ventas y consultas, y
  núcleos medios).
- `datos_crudos_antes_optimizacion.csv` y `resumen_antes_optimizacion.md`: la corrida
  **antes**, hecha con el commit `83d2ac8`.
