# Reporte del experimento de analytics: cuánto frenan las consultas a las ventas

Este reporte mide el costo de responder consultas de analytics sobre las ventas y
decide si hace falta algo más complejo que recorrer los asientos. Los datos
crudos y el resumen automático de esta carpeta son la evidencia de las
ejecuciones.

## 1. Objetivo

Hoy, para responder una consulta de analytics (o la cartelera de eventos, que usa
la misma operación, `listar_eventos`), el motor recorre todos los asientos del
evento mientras tiene tomado el lock del evento. La pregunta es si eso frena las
ventas, y si por eso hacen falta contadores incrementales o una foto cacheada.
El diseño de las alternativas está en la decisión 6 de
[`docs/diseno/01_arquitectura_y_decisiones_diseno.md`](../../diseno/01_arquitectura_y_decisiones_diseno.md).

## 2. Cómo se midió

- **Carga:** 4 hilos reservan y liberan asientos sin parar, y entre 0 y 8 lectores
  llaman a `listar_eventos`. Todos usan **el mismo evento**, que es el peor caso,
  porque compiten por el mismo lock.
- **Combinaciones:** `MotorMutex` y `MotorMpsc`, eventos de 200 y de 50.000
  asientos, y 5 niveles de lectores: 0, 1, 4 y 8 que consultan sin pausa, y 4 que
  consultan una vez por milisegundo (a ritmo fijo, unas 3.700 consultas por
  segundo en total).
- **Ventana:** 1 segundo por corrida, con calentamiento previo. Se hicieron 5
  repeticiones de cada combinación, intercaladas, para que una deriva del equipo
  no favorezca a ninguna: 100 corridas, todas válidas.
- **Validez:** al terminar, ningún asiento puede quedar retenido, y cada respuesta
  de cada lector tiene que sumar el total de asientos aunque haya ventas en curso.
- **Métricas:** ventas por segundo, latencia p99 de las ventas, consultas por
  segundo y su latencia, y núcleos medios (la CPU de todos los hilos dividida por la
  duración). La memoria pico de la ventana quedó entre 29 y 112 MiB.

Mide el motor directamente: no incluye red ni JSON. Las tablas muestran la mediana
de las 5 repeticiones.

## 3. Entorno de medición

| | |
| :--- | :--- |
| Fecha | 23/11/2026, unos 2 minutos de corrida |
| Commit | `83d2ac8` |
| CPU | AMD Ryzen 5 5600: 6 núcleos físicos y 12 hilos de hardware |
| Sistema | Ubuntu 24.04.5 LTS nativo, kernel Linux 7.0.0-43-generic |
| Compilador | `rustc` 1.94.0, modo release |
| Frecuencia de la CPU | gobernador `performance` |
| Estado previo | solo VS Code abierto; carga de 0,5 al empezar |

La carga previa (0,5) fue algo mayor que la del experimento 02 (0,2). Entre
repeticiones de la misma combinación sin lectores, la desviación fue de entre el
3 % y el 8 %, así que las diferencias menores a un 10 % se interpretan con cuidado.
Una corrida anterior con `powersave` y aplicaciones abiertas, que no se conserva,
coincidió en los órdenes de magnitud pero no en los porcentajes chicos: ver la
sección 5.

## 4. Resultados

### 4.1 Consultas a ritmo fijo: 4 lectores, una consulta por milisegundo cada uno

| Asientos | Variante | Ventas/s sin lectores | Ventas/s con lectores | Variación |
| :--- | :--- | :--- | :--- | :--- |
| 200 | mutex | 3.297.118 | 3.224.332 | −2,2 % |
| 200 | mpsc | 483.389 | 489.578 | +1,3 % |
| 50.000 | mutex | 3.320.603 | 2.508.508 | −24,5 % |
| 50.000 | mpsc | 493.715 | 406.664 | −17,6 % |

Con 200 asientos no hay diferencia medible. Con 50.000, las ventas caen entre un
18 % y un 25 %. En `MotorMpsc` las 5 corridas con lectores quedaron por debajo de
las 5 sin lectores, así que la caída es real. En `MotorMutex` los rangos de las
repeticiones se solapan en parte: es una tendencia clara, pero menos firme.

### 4.2 Consultas sin pausa (el peor caso): ventas por segundo

Entre paréntesis, la variación contra la misma variante sin lectores.

| Asientos | Variante | 0 lectores | 1 lector | 4 lectores | 8 lectores |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 200 | mutex | 3.297.118 | 2.452.000 (−26 %) | 1.166.379 (−65 %) | 685.629 (−79 %) |
| 200 | mpsc | 483.389 | 471.640 (−2 %) | 292.659 (−39 %) | 188.649 (−61 %) |
| 50.000 | mutex | 3.320.603 | 72 (−100 %) | 22 (−100 %) | 10 (−100 %) |
| 50.000 | mpsc | 493.715 | 103.194 (−79 %) | 28.753 (−94 %) | 14.078 (−97 %) |

Con `MotorMutex` y 50.000 asientos, las ventas con lectores sin pausa cayeron de
millones por segundo a decenas, con un p99 de entre 0,8 y 1 segundo, que es casi
toda la ventana. Esas tres filas varían mucho entre repeticiones (de 8 a 646 ventas
por segundo): lo que se sostiene es el orden de magnitud, no el valor exacto.

## 5. Análisis

- **El costo de una consulta crece con el evento.** En `MotorMutex`, con 200
  asientos una consulta tarda entre 0,4 y 2,9 µs, y con 50.000 tarda unos 26 a
  31 µs. En `MotorMpsc` tarda más (de 8 a 21 µs con 200 asientos) porque cada
  consulta es un mensaje que espera su turno.
- **A ritmo fijo, el costo depende del tamaño del evento y de cuántas consultas
  llegan.** Con 3.700 consultas por segundo y 50.000 asientos, los lectores
  ocupan el lock cerca del 11 % del tiempo (3.700 × 29 µs). La caída observada, de
  18 % a 25 %, es mayor que ese 11 %, porque cada vendedor bloqueado paga además el
  costo de dormirse y despertarse. Con 200 asientos ese tiempo es despreciable.
- **Sin pausa, el efecto es grande aun en eventos chicos.** Con `MotorMutex` y 200
  asientos las ventas caen un 26 % con un lector y un 79 % con ocho, aunque cada
  consulta dure menos de 3 µs: el costo es la competencia por el lock, no el
  recorrido.
- **Con `MotorMutex` y 50.000 asientos aparece una inanición casi total.** Los
  lectores ocupan el lock entre el 97 % y el 99 % del tiempo (consultas por segundo
  por duración de cada una: 37.546 × 26,3 µs con un lector, y lo mismo con 4 y con
  8, porque el lock ya está saturado). Los vendedores no se detienen del todo, pero
  avanzan a 10 o 72 operaciones por segundo, y la CPU media es de 1,2 núcleos contra
  3,6 sin lectores porque pasan casi todo el tiempo dormidos. La causa es que el
  `Mutex` de la biblioteca estándar no es equitativo: al soltarse no se lo entrega a
  quien espera, y un lector que lo vuelve a pedir enseguida se lo queda antes de que
  el vendedor despierte. El ejemplo `cargo run --release --example equidad_mutex`
  reproduce el patrón con un `Mutex` y hilos de juguete: con un lector que retiene el
  lock 29 µs, cuatro vendedores entran de una a unas pocas decenas de veces por
  segundo (el valor cambia entre ejecuciones), contra cientos de miles si el lector
  lo retiene 0,15 µs.
- **`MotorMpsc` degrada de forma gradual.** Atiende los mensajes en orden de
  llegada, así que las consultas hacen cola en vez de adelantarse. Con 50.000
  asientos y 8 lectores sin pausa todavía vende 14.078 operaciones por segundo,
  contra 10 de `MotorMutex`. Aun así, con 200 asientos `MotorMutex` vende más que
  `MotorMpsc` en todos los casos, incluso con 8 lectores (685.629 contra 188.649).
- **Sobre la corrida anterior:** con `powersave` y aplicaciones abiertas, a ritmo
  fijo y 50.000 asientos había dado −5,7 % y −7,0 %. El ruido ocultaba un efecto
  que esta corrida, más estable, sí muestra.

## 6. Decisión

- **Para analytics se mantiene recorrer los asientos bajo el lock.** Una terminal
  de analytics consulta del orden de una vez por segundo (`cliente_analytics` lo
  hace así por defecto), unas 3.700 veces menos que el ritmo más bajo que se midió.
  Como el tiempo que se ocupa el lock crece con la cantidad de consultas, a ese
  ritmo es despreciable; es una extrapolación, no una medición. Los contadores
  exigirían además una estructura de vencimientos de reservas, bastante más
  código para una ganancia que no se ve.
- **Aun con la caída medida, el motor tiene margen.** Con 50.000 asientos y
  consultas a ritmo fijo, `MotorMutex` sigue vendiendo unos 2,5 millones de
  operaciones por segundo. Una venta real escribe dos registros en el WAL, de unos
  0,5 ms cada uno (ver el experimento 02), y el WAL de un evento se escribe de a un
  registro por vez: un evento queda en el orden de mil ventas por segundo, unas
  2.500 veces menos de lo que aguanta el motor. Una caída del 25 % del motor no
  limita las ventas.
- **El riesgo real es el tráfico sin freno, no el ritmo normal.** Un cliente que
  consulte sin pausa un evento grande deja casi sin ventas a `MotorMutex`, y la
  cartelera pública podría recibir mucho tráfico. Si eso pasa, la salida es una
  foto del resumen de cada evento que se refresca cada tanto, para que las
  consultas no tomen el lock del evento. No se implementó.
- **Relación con el experimento 02:** `MotorMutex` sigue siendo la elección para
  ventas y molinetes. Este experimento agrega una salvedad: tolera mal consultas
  sin freno sobre un evento grande, y `MotorMpsc` se comporta mejor en ese caso.

## 7. Limitaciones

- Una sola máquina, con una carga previa de 0,5.
- Se mide el motor directo, sin red ni JSON, y con todos los hilos sobre un único
  evento. Cuatro hilos venden siempre; con más vendedores los números cambiarían.
- El ritmo más bajo medido fue de unas 3.700 consultas por segundo. Lo que pasa a
  una consulta por segundo se deduce, no se midió.
- Cada hilo guarda como máximo un millón de latencias, así que en las corridas con
  lectores sin pausa las latencias de las consultas corresponden a los primeros
  instantes de la ventana.

## 8. Cómo reproducirlo

```bash
cargo run --release --bin benchmark_analytics -- \
  --salida docs/experimentos/03_analytics/datos_crudos.csv \
  > docs/experimentos/03_analytics/resumen.md
```

Los archivos de esta carpeta son `datos_crudos.csv`, con una fila por corrida, y
`resumen.md`, con las tablas completas, incluidos p50 y p99 de ventas y consultas
y los núcleos medios.
