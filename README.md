# TP Programación Concurrente - FIUBA (2026 2C)

Trabajo Práctico de la materia **Programación Concurrente (FIUBA)** desarrollado
por el equipo **BestEffort**.

El objetivo del proyecto es implementar un sistema distribuido y de alta
disponibilidad para la venta masiva de entradas deportivas y validación de
accesos en tiempo real mediante molinetes, priorizando la consistencia,
tolerancia a fallos y el correcto manejo de la concurrencia en **Rust**.

## Integrantes

| Alumno | Mail | Padrón |
| :--- | :--- | :--- |
| Matias Ezequiel Dundic | mdundic@fi.uba.ar | 110773 |
| [Nombre y Apellido] | [mail@fiuba.ar] | [000000] |
| [Nombre y Apellido] | [mail@fiuba.ar] | [000000] |

## Documentación

Toda la documentación inicial de diseño, guías para reuniones, especificación de componentes y bitácoras de IA se encuentra en la carpeta [`docs/`](docs/).

## Ejecución de Componentes y Pruebas

### 1. Benchmark Comparativo de Protocolos (NDJSON vs Protobuf)

```bash
cargo run --bin benchmark_protocolo
```

### 2. Mocks de Servicios Externos

```bash
# Terminal 1: Mock de Pagos (TCP 9001, idempotencia y log JSONL)
cargo run --bin mock_pagos

# Terminal 2: Mock de Mail (TCP 9002, log de despachos)
cargo run --bin mock_mail
```

### 3. Benchmark de Concurrencia (`MotorMutex` vs `MotorMpsc`)

Compara las dos variantes del motor de reservas contra una referencia de un solo hilo (el
diseño está en [`docs/diseno/05_diseno_variantes_concurrencia.md`](docs/diseno/05_diseno_variantes_concurrencia.md)).
Requiere Linux, `cargo` y `/usr/bin/time` (en Ubuntu: `sudo apt install time`). El script
compila en modo release, corre cada combinación en un proceso aparte y resume los resultados.

```bash
# Prueba corta (unos 12 s): sirve para ver que todo funciona. Guarda en target/, no en docs/.
./scripts/correr_benchmark_concurrencia.sh rapido

# Una sola combinación: VARIANTE ESCENARIO HILOS LLAMADAS (5 repeticiones).
./scripts/correr_benchmark_concurrencia.sh una mutex e1 16 100000

# Corrida completa (unos 80 s, 270 corridas): guarda el CSV y el resumen en
# docs/experimentos/02_concurrencia/, que son la evidencia de las ejecuciones.
./scripts/correr_benchmark_concurrencia.sh todo

# Volver a resumir un CSV que ya existe.
./scripts/correr_benchmark_concurrencia.sh resumir docs/experimentos/02_concurrencia/datos_crudos.csv
```

| Parámetro | Valores |
| :--- | :--- |
| `VARIANTE` | `mutex`, `mpsc` o `referencia` (esta última solo con 1 hilo) |
| `ESCENARIO` | `e1` (todos los hilos sobre un evento) o `e2` (carga repartida en 50 eventos) |
| `HILOS` | cantidad de hilos que hacen llamadas a la vez |
| `LLAMADAS` | llamadas al motor en total |

La corrida completa prueba 1, 4, 16 y 64 hilos con 100, 1.000 y 100.000 llamadas, y repite cada
combinación 5 veces. Se puede cambiar con variables de entorno, por ejemplo:

```bash
REPETICIONES=3 HILOS="4 16" LLAMADAS="1000000" ./scripts/correr_benchmark_concurrencia.sh todo
SALIDA=/tmp/bench ./scripts/correr_benchmark_concurrencia.sh rapido
```

Con 1.000.000 de llamadas `MotorMpsc` tarda unos 13 s por corrida, casi todo en la verificación
final, que no se mide.

**Qué hace una corrida.** Cada hilo repite un ciclo: sugerir, reservar asientos al azar,
confirmar (el 10 %) o liberar (el resto) y validar un ticket de una preventa. Como casi todo se
libera, los eventos no se agotan y la carga se mantiene estable. Al terminar se verifica que no
haya asientos vendidos dos veces, que los tickets entregados coincidan con las confirmaciones
exitosas y que ningún ticket entre dos veces. Si algo falla, la corrida termina con un código de
salida distinto de cero y el script se detiene.

| Código | Significado |
| :--- | :--- |
| 0 | Corrida válida |
| 2 | Argumentos inválidos |
| 3 | El motor falló al preparar la corrida |
| 4 | Se rompió una invariante de consistencia |
| 5 | Corrida inválida (por ejemplo, el evento se agotó) |

**Qué se mide.** Throughput y latencias (p50, p95, p99) por llamada, en nanosegundos. La CPU, los
cambios de contexto y la memoria pico corresponden solo a la ventana medida: se leen de `/proc`
dentro del proceso, para que la preparación y la verificación no los contaminen.
`/usr/bin/time -v` mide el proceso completo y se guarda aparte (`rss_proceso_kb`,
`cpu_proceso_s`) como contraste.

**Cómo leer el resultado.** El CSV tiene una fila por corrida. El resumen en Markdown agrupa por
escenario y cantidad de llamadas, y muestra para cada combinación el promedio, la mediana, el
mínimo, el máximo y la desviación estándar de las repeticiones. Conviene mirar la mediana junto
con el promedio: un valor atípico mueve el promedio pero no la mediana.

Algunas advertencias para interpretar los números:

- Con 100 y 1.000 llamadas la ventana dura menos de un milisegundo y los valores son muy
  ruidosos. Sirven para ver la tendencia, no para comparar.
- La carga es de lazo cerrado: cada hilo espera su respuesta antes de pedir otra cosa. Por eso
  la cola de `MotorMpsc` nunca crece más que la cantidad de hilos, y este benchmark no mide el
  comportamiento bajo sobrecarga.
- Medir cada llamada con `Instant` suma unas decenas de nanosegundos, iguales en todas las
  variantes.

Una corrida suelta, sin el script, se hace así (imprime una línea de CSV):

```bash
cargo run --release --bin benchmark_concurrencia -- \
  --variante mpsc --escenario e2 --hilos 16 --llamadas 100000 --semilla 1
```

### 4. Verificación de Calidad y Tests

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
cargo doc --no-deps
```
