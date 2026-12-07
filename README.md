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
| Oliverio Mourier | omourier@fi.uba.ar | 106758 |
| Gerónimo Fanti | gfanti@fi.uba.ar | 109712 |

## Documentación

- **Informe final consolidado:** [`docs/informe_final.md`](docs/informe_final.md)
- **Informe de correcciones post-defensa (reentrega):** [`docs/informe_correcciones.md`](docs/informe_correcciones.md)
- **Índice completo (diseño, experimentos y bitácoras de IA):** [`docs/`](docs/)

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

### 3. Benchmark de Concurrencia (`MotorMutex` vs `MotorMpsc` vs `MotorDesacoplado`)

Compara las tres variantes concurrentes del motor de reservas contra una referencia de un solo hilo. El
diseño está en [`docs/diseno/05_diseno_variantes_concurrencia.md`](docs/diseno/05_diseno_variantes_concurrencia.md),
y la metodología, los resultados y la decisión en
[`docs/experimentos/02_concurrencia/reporte.md`](docs/experimentos/02_concurrencia/reporte.md).
Esta sección explica cómo correrlo.

Requiere Linux, `cargo` y `/usr/bin/time` (en Ubuntu: `sudo apt install time`). El script
compila en modo release, corre cada combinación en un proceso aparte y resume los resultados.

```bash
# Prueba corta (unos 12 s): sirve para ver que todo funciona. Guarda en target/, no en docs/.
./scripts/correr_benchmark_concurrencia.sh rapido

# Una sola combinación: VARIANTE ESCENARIO HILOS LLAMADAS (5 repeticiones).
./scripts/correr_benchmark_concurrencia.sh una mutex e1 16 100000

# Corrida completa (390 corridas): guarda el CSV y el resumen en
# docs/experimentos/02_concurrencia/, que son la evidencia de las ejecuciones.
./scripts/correr_benchmark_concurrencia.sh todo

# Volver a resumir un CSV que ya existe.
./scripts/correr_benchmark_concurrencia.sh resumir docs/experimentos/02_concurrencia/ARCHIVO.csv
```

| Parámetro | Valores |
| :--- | :--- |
| `VARIANTE` | `desacoplado`, `mutex`, `mpsc` o `referencia` (esta última solo con 1 hilo) |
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

**Qué hace una corrida.** Cada hilo repite un ciclo: sugerir, reservar, confirmar o liberar, y
validar un ticket de una preventa. Al terminar se verifica que no haya asientos vendidos dos
veces y que ningún ticket entre dos veces. Si algo falla, la corrida termina con un código de
salida distinto de cero y el script se detiene.

| Código | Significado |
| :--- | :--- |
| 0 | Corrida válida |
| 2 | Argumentos inválidos |
| 3 | El motor falló al preparar la corrida |
| 4 | Se rompió una invariante de consistencia |
| 5 | Corrida inválida (por ejemplo, el evento se agotó) |

**Qué se mide y cómo leerlo.** Throughput, latencias (p50, p95, p99), CPU, cambios de contexto
y memoria de la ventana medida. El CSV tiene una fila por corrida, y el resumen en Markdown
agrupa por escenario y cantidad de llamadas. Qué significa cada columna y sus unidades, cómo
interpretarlas y las advertencias (ventanas cortas, carga de lazo cerrado, entorno de medición)
están en el [reporte](docs/experimentos/02_concurrencia/reporte.md).

Una corrida suelta, sin el script, se hace así (imprime una línea de CSV):

```bash
cargo run --release --bin benchmark_concurrencia -- \
  --variante mpsc --escenario e2 --hilos 16 --llamadas 100000 --semilla 1
```

### 4. Benchmark de analytics (cuánto frenan las consultas a las ventas)

Mide las ventas de un evento (reservar y liberar) mientras 0, 1, 4 u 8 hilos consultan su
cartelera, con eventos de 200 y de 50.000 asientos sobre `mutex`, `mpsc`, `desacoplado` y
`desacoplado+cache`. Es independiente del
benchmark de concurrencia: no cambia su CSV ni sus resultados. La corrida completa tarda unos
tres minutos; conviene hacerla con el equipo en reposo, como la del experimento de concurrencia.

```bash
# Corrida de prueba (unos 10 s): solo sirve para ver que anda, no son datos del experimento.
cargo run --release --bin benchmark_analytics -- --rapido

# Corrida completa: guarda cada corrida en un CSV y el resumen en Markdown.
mkdir -p docs/experimentos/03_analytics
cargo run --release --bin benchmark_analytics -- \
  --salida docs/experimentos/03_analytics/datos_crudos.csv \
  > docs/experimentos/03_analytics/resumen.md
```

Opciones: `--duracion-ms` (por defecto 1000), `--repeticiones` (5) y `--hilos` vendedores (4).

La carpeta guarda la evolución completa de corridas (antes de optimizar, baseline con 40.000 vendidas
y post-correcciones con `MotorDesacoplado` + `CacheAnalytics`). Para
ver por qué el baseline con `Mutex` caía ante lectores sin pausa (el `Mutex` de `std` no es equitativo
y la retención era larga), hay una demostración de un segundo por caso:

```bash
cargo run --release --example equidad_mutex
```

### 5. Nodo backend, cluster con sharding y analytics en vivo

Cada `nodo_backend` usa `MotorDesacoplado` + `CacheAnalytics` y persiste sus
operaciones mediante un actor escritor de WAL (`EscritorWal`) con *group commit*,
sin retener locks de evento durante I/O de disco ni de red. En modo cluster, el
anillo Chang-Roberts mantiene una vista dinámica `(ronda, vivos)` con quórum de
mayoría, los eventos se particionan de forma determinística en shards de tamaño
configurable (`factor_replicacion`, `3` por defecto, con
$R_{\text{efectivo}} = \min(R, N)$), la replicación por grupo se ordena por
turno con *batching* (`SyncWalLote`), `cliente_carga` cachea el líder por
`evento_id` siguiendo `NoSoyLider` automáticamente, y el listado de cartelera y
analytics combinan resultados locales y remotos vía *scatter-gather*
(`PedirResumen`).

```bash
# Un cluster de 3 nodos, uno por terminal (config.ini). La cartelera sale de [cartelera] / [evento_N]
# en el INI (con precio configurable por evento y WAL shardeado: data/nodo_N/wal_evento_{id}.jsonl).
# En clusters de 5+ nodos, [cluster] factor_replicacion (o --factor-replicacion R, default 3) define
# cuántas réplicas guarda cada evento. Opciones útiles: --sin-pagos, --sin-mail, --sin-wal,
# --sin-batch, --factor-replicacion R y --trazar / --trazar-todo.
cargo run --release --bin nodo_backend -- --id 1
cargo run --release --bin nodo_backend -- --id 2
cargo run --release --bin nodo_backend -- --id 3

# Terminal de analytics, en otra terminal: consulta cada segundo y muestra ventas e ingresos de
# cada evento. Con --config conoce todos los nodos del cluster, sigue redirecciones y con --limpiar
# refresca en modo tablero.
cargo run --release --bin cliente_analytics -- --config config.ini --limpiar
cargo run --release --bin cliente_analytics -- --config config.ini --intervalo-ms 500
cargo run --release --bin cliente_analytics -- --direccion 127.0.0.1:8084,127.0.0.1:8082 --una-vez
```

Puertos de clientes: 8080 (nodo 1), 8082 (nodo 2) y 8084 (nodo 3). Un nodo que no es líder
contesta `NoSoyLider` con la dirección del líder, o sin dirección si todavía no hay uno elegido.

La consulta es `{"tipo":"ConsultarAnalytics"}` por el mismo puerto de clientes (formato en
[`docs/diseno/02_especificacion_componentes_y_mocks.md`](docs/diseno/02_especificacion_componentes_y_mocks.md)).
Los reportes impositivos que salen de las compras se generan con `reporte_batch`.

### 6. Demo en vivo

`scripts/demo.sh` está pensado para dos terminales: en una corre el guion y en la otra, los
analytics en vivo (al preparar, imprime el comando exacto). Levanta los servicios simulados y un cluster de 3 nodos, y recorre las
situaciones relevantes con una verificación en cada una: el camino feliz, todos queriendo comprar
la misma entrada, una entrada usada varias veces, carga con 150 clientes simultáneos, fallas de
pagos y de mail, la caída del líder, la recuperación del nodo caído desde su WAL y los reportes
impositivos. Necesita `nc`, `bc` y `ss`, y libres los puertos del cluster y de los servicios.

La cantidad de nodos y sus puertos salen del archivo de configuración (`config.ini` por defecto):
la lista `nodos` de `[cluster]` y, por cada nodo, su sección `[nodo_N]` con `host`,
`puerto_clientes` y `puerto_cluster`. Los eventos de la cartelera salen de `[cartelera]`
(`eventos = 1, 2, …`) y de cada `[evento_N]` (`nombre`, `filas`, `asientos_por_fila`). No
cambiés las dimensiones de un id que ya tenga WAL, ni saques un id del catálogo si querés
seguir recuperándolo. Para otra topología o cartelera alcanza con otro archivo; hay ejemplos
de 2 y de 5 nodos en [`configs/`](configs/). El script solo levanta nodos en esta máquina.

```bash
./scripts/demo.sh                 # espera ENTER entre pasos, para comentar en vivo
./scripts/demo.sh --auto          # sin pausas, para ensayar (unos 40 s)
./scripts/demo.sh --sin-compilar  # reutiliza target/release
./scripts/demo.sh --analytics-en-linea  # sin segunda terminal: muestra los analytics dentro del guion
./scripts/demo.sh --config configs/cluster_5_nodos.ini   # otra topología
./scripts/demo.sh --config configs/cluster_5_nodos.ini --topologia   # solo muestra el cluster
```

Mientras corre, cada petición que atiende cualquier nodo aparece en la consola, en gris y con el
prefijo `▸`: qué se pidió, qué se respondió y cuánto tardó. Cuando llegan muchas juntas, como en
una ráfaga de 100 clientes, se resumen: sale la primera de cada tipo de resultado y cuántas más
hubo. Con `--peticiones-todas` se muestra una línea por petición y con `--sin-peticiones` se
apaga. Las
consultas de monitoreo (estado del nodo y analytics) no se muestran, para que la terminal de
analytics, que consulta cada segundo, no tape las operaciones de los clientes.

Los escenarios de muchos clientes simultáneos los dispara `cliente_carga`, que también se usa solo:

```bash
cargo run --release --bin cliente_carga -- --escenario misma-entrada --clientes 100 --direccion 127.0.0.1:8084
cargo run --release --bin cliente_carga -- --escenario ticket-repetido --clientes 100 --ticket EV1-S1-P1 --direccion 127.0.0.1:8084
cargo run --release --bin cliente_carga -- --escenario compras-distintas --clientes 150 --asiento-inicial 30 --direccion 127.0.0.1:8084
```

Termina con código 0 si el resultado es consistente (a lo sumo un cliente logra lo que no se puede
repetir, y ninguno queda sin respuesta) y 1 si no.

### 7. Verificación de Calidad y Tests

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
cargo doc --no-deps
```
