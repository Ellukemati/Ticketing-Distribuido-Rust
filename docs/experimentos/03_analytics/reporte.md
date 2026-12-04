# Reporte del experimento de analytics: cuánto frenan las consultas a las ventas

Este reporte evalúa el impacto de responder consultas de analytics y cartelera
(`listar_eventos`) sobre las ventas de un mismo evento, y documenta la evolución
empírica en **tres etapas**:

1. **Etapa 1 (original, commit `83d2ac8`):** `Evento::contar_por_estado` recorría
   todos los asientos bajo el lock ($O(\text{asientos})$). En eventos grandes
   aparecía inanición casi total de `MotorMutex`.
2. **Etapa 2 (optimización parcial `cf7b8fc` + medición realista con 40.000 ventas
   previas, commit `2b3f525`):** se incorporó un contador `vendidos`, pero
   `Evento.pedidos` seguía conservando **todos los pedidos históricos confirmados**.
   Al precargar 40.000 ventas confirmadas en un evento de 50.000 asientos, la
   consulta volvió a ser más lenta que recorrer los asientos (`~188 µs`) y la
   inanición regresó: `MotorMutex` cayó de **3,47 M a 76 ventas/s (−100,0 %)** con
   un solo lector, y perdió **−62,8 %** incluso a ritmo fijo (4 lectores a 1/ms).
3. **Etapa 3 (post-correcciones, commit `ac40eaa`):** se eliminó el historial de
   pedidos confirmados en `Evento` (`reservas_activas`, $O(\text{reservas activas})$),
   se incorporó `MotorDesacoplado` y se desacoplaron las lecturas de analytics con
   `CacheAnalytics` (foto compartida con TTL de 250 ms y refresco *single-flight*
   sin hilos extra). Con 50.000 asientos y 40.000 ventas previas,
   `desacoplado+cache(250ms)` sostiene **3,46 M ventas/s (−1,2 %)** con 1 lector
   sin pausa (un factor de **45.578×** frente al baseline) y **2,75 M ventas/s
   (p99 = 12,6 µs)** incluso con 8 lectores sin pausa.

Todos los datos crudos y resúmenes automáticos de cada etapa se conservan en esta
carpeta.

## 1. Objetivo

Para responder `ConsultarAnalytics` o `ListarEventos`, el servidor necesita el
resumen por evento (asientos libres, reservados, vendidos e ingresados). La
corrección de la cátedra señaló dos problemas acoplados:

1. Las consultas de lectura de analytics bloqueaban operaciones sobre el evento.
2. Guardar todos los pedidos históricos confirmados en `Evento` para idempotencia
   hacía crecer la estructura indefinidamente y encarecía cada consulta.

Este experimento mide por separado el efecto de:

- **Limpiar `Evento.reservas_activas` (Commit 1):** remover los pedidos cerrados al
  confirmar, bajando `contar_por_estado` de $O(\text{pedidos históricos})$ a
  $O(\text{reservas activas})$.
- **Desacoplar lecturas con `CacheAnalytics` (Commit 2):** servir `listar_eventos`
  desde una foto inmutable `Arc<Vec<ResumenEvento>>` con vigencia configurable
  (250 ms por omisión) y refresco *single-flight* mediante `AtomicBool`, evitando
  que los lectores disputen el `Mutex<Evento>` de las ventas.

| Etapa | Commit | Cómo responde `listar_eventos` | Archivos de datos |
| :--- | :--- | :--- | :--- |
| 1. Original | `83d2ac8` | Recorre todos los asientos: $O(\text{asientos})$ | `datos_crudos_antes_optimizacion.csv`, `resumen_antes_optimizacion.md` |
| 2a. Sin ventas previas | `cf7b8fc` | Contador `vendidos` + recorre `pedidos` (vacío en el benchmark) | `datos_crudos.csv`, `resumen.md` |
| 2b. Baseline con 40.000 vendidas | `2b3f525` | Contador `vendidos` + recorre 40.000 `pedidos` históricos: $O(\text{histórico})$ | `datos_crudos_baseline_con_vendidas.csv`, `resumen_baseline_con_vendidas.md` |
| 3. Post-correcciones | `ac40eaa` | `reservas_activas` ($O(\text{activas})$) + `MotorDesacoplado` + `CacheAnalytics` (250 ms) | `datos_crudos_post_correcciones.csv`, `resumen_post_correcciones.md` |

## 2. Cómo se midió

Se mantuvo el mismo diseño experimental en todas las etapas, incorporando desde la
etapa 2b el escenario realista de estadio avanzado:

- **Carga:** 4 hilos vendedores y entre 0 y 8 lectores compitiendo sobre **un único
  evento** (peor caso).
  - **Cada vendedor** repite sin pausa: elegir al azar un bloque contiguo de 1 a 4
    asientos libres (por encima de las ventas precargadas), reservarlo con un
    pedido único y liberarlo de inmediato si la reserva se aceptó.
  - **Cada lector** invoca `listar_eventos` en bucle, verificando en cada respuesta
    la invariante `libres + reservados + vendidos == total`.
- **Escenarios:**
  - `200` asientos (0 vendidas previas).
  - `50.000` asientos (0 vendidas previas).
  - `50.000` asientos con **`40.000` ventas confirmadas precargadas** (un asiento
    por pedido, caso representativo de un estadio vendido al 80 %).
- **Niveles de lectores:** 0, 1, 4 y 8 sin pausa (`pausa = 0 µs`, peor caso
  extremo), más 4 lectores a ritmo fijo con `pausa = 1.000 µs` (~3.780 consultas/s
  totales).
- **Variantes medidas en etapa 3:** `mutex`, `mpsc`, `desacoplado` (todos directos
  al motor, sin caché) y `desacoplado+cache(250ms)` (configuración de producción).
- **Ventana y repeticiones:** 1 segundo por corrida con calentamiento previo, 5
  repeticiones intercaladas por combinación (300 corridas en etapa 3; 150 en etapa
  2b), todas válidas. Al finalizar cada corrida se verifica contra el **motor
  subyacente** que ningún asiento quedó retenido.

Mide el motor en memoria directamente (sin TCP ni serialización JSON). Todas las
tablas reportan la **mediana** de las 5 repeticiones.

## 3. Entorno de medición

| | Etapa 2b (baseline 40k vendidas) | Etapa 3 (post-correcciones) |
| :--- | :--- | :--- |
| Fecha | 03/12/2026 | 03/12/2026 |
| Commit | `1fb20a5` / `2b3f525` | `ac40eaa` |
| CPU | AMD Ryzen 5 5600: 6 núcleos físicos y 12 hilos | igual |
| Sistema | Ubuntu 24.04.5 LTS nativo, kernel Linux 7.0.0-43-generic | igual |
| Compilador | `rustc` 1.94.0, modo release | igual |
| Frecuencia de la CPU | gobernador `performance` | gobernador `performance` |
| Estado previo | apps pesadas cerradas | apps pesadas cerradas |

Entre repeticiones sin lectores el ruido habitual es de ~3 % a 8 %, por lo que
variaciones pequeñas en ese rango se consideran equivalentes.

## 4. Resultados en el escenario crítico: 50.000 asientos y 40.000 vendidas previas

### 4.1 Antes vs. después (comparación directa)

Mediana de **ventas por segundo** y latencia de consulta/venta en el estadio al
80 % de ocupación:

| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `mutex` (**baseline**) | 0 | 0 | 3.468.471 | base | 9,70 | 0 | 0,00 | 0,00 | 3,6 |
| `mutex` (**baseline**) | 1 | 0 | **76** | **−100,0 %** | **976.666,96** | 5.278 | **188,01** | 204,18 | 1,0 |
| `mutex` (**baseline**) | 4 | 0 | **16** | **−100,0 %** | **1.000.618,41** | 5.280 | **187,59** | 200,07 | 1,0 |
| `mutex` (**baseline**) | 4 | 1.000 | 1.288.820 | **−62,8 %** | 15,73 | 3.193 | **192,55** | 238,71 | 2,0 |
| `mutex` (**baseline**) | 8 | 0 | **28** | **−100,0 %** | **1.001.343,91** | 5.250 | **187,78** | 206,64 | 1,0 |
| `desacoplado` (solo Commit 1) | 0 | 0 | 3.365.595 | base | 9,74 | 0 | 0,00 | 0,00 | 3,6 |
| `desacoplado` (solo Commit 1) | 1 | 0 | 2.593.725 | −22,9 % | 10,91 | 676.882 | 0,32 | 11,12 | 4,3 |
| `desacoplado` (solo Commit 1) | 4 | 0 | 1.352.131 | −59,8 % | 18,43 | 1.672.049 | 0,33 | 17,89 | 6,6 |
| `desacoplado` (solo Commit 1) | 4 | 1.000 | 3.479.240 | +3,4 % | 9,69 | 3.778 | 0,70 | 14,30 | 3,6 |
| `desacoplado` (solo Commit 1) | 8 | 0 | 912.592 | −72,9 % | 24,16 | 2.257.646 | 0,50 | 23,44 | 9,6 |
| **`desacoplado+cache(250ms)`** | 0 | 0 | **3.504.399** | base | 9,72 | 0 | 0,00 | 0,00 | 3,6 |
| **`desacoplado+cache(250ms)`** | 1 | 0 | **3.463.916** | **−1,2 %** | **9,74** | **5.330.880** | **0,13** | **0,21** | 4,6 |
| **`desacoplado+cache(250ms)`** | 4 | 0 | **3.029.898** | **−13,5 %** | **11,08** | **8.392.302** | **0,36** | **0,85** | 7,6 |
| **`desacoplado+cache(250ms)`** | 4 | 1.000 | **3.421.890** | **−2,4 %** | **9,75** | 3.786 | **0,26** | **0,69** | 3,6 |
| **`desacoplado+cache(250ms)`** | 8 | 0 | **2.754.874** | **−21,4 %** | **12,60** | **7.857.780** | **0,86** | **2,13** | 11,6 |

En `mpsc` con 40.000 vendidas el baseline caía de `502.049` a `20.478` (−95,9 % con
1 lector), `170.819` (−66,0 % a ritmo fijo) y `2.620` (−99,5 % con 8 lectores);
tras Commit 1 volvió a comportarse igual que sin vendidas previas (`465.989` con 1
lector, `484.792` a ritmo fijo, `197.188` con 8 lectores).

### 4.2 Resumen en eventos de 200 y 50.000 asientos (0 vendidas previas)

Con 200 y 50.000 asientos sin ventas previas, `desacoplado+cache(250ms)` muestra
exactamente el mismo patrón independiente del tamaño del evento (ver tablas
completas en [`resumen_post_correcciones.md`](resumen_post_correcciones.md)):

| Asientos | Variante | 0 lectores | 1 lector (pausa 0) | 4 lectores (1/ms) | 4 lectores (pausa 0) | 8 lectores (pausa 0) |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 200 | `desacoplado` | 3.503.058 | 2.636.040 (−24,8 %) | 3.362.946 (−4,0 %) | 1.431.729 (−59,1 %) | 887.151 (−74,7 %) |
| 200 | `desacoplado+cache(250ms)` | 3.520.762 | 3.315.314 (−5,8 %) | 3.574.678 (+1,5 %) | 2.871.111 (−18,5 %) | 2.606.437 (−26,0 %) |
| 50.000 | `desacoplado` | 3.534.973 | 2.602.479 (−26,4 %) | 3.152.294 (−10,8 %) | 1.340.507 (−62,1 %) | 916.816 (−74,1 %) |
| 50.000 | `desacoplado+cache(250ms)` | 3.460.723 | 3.443.341 (−0,5 %) | 3.543.837 (+2,4 %) | 2.984.807 (−13,8 %) | 2.741.486 (−20,8 %) |

## 5. Análisis de resultados

1. **La hipótesis sobre los pedidos históricos se confirmó con creces:** en el
   baseline con 40.000 ventas confirmadas, recorrer el `HashMap` de pedidos bajo el
   lock tardaba **`188 µs`** (más de **7×** lo que tardaba recorrer el `Vec` de
   50.000 asientos en la etapa 1, debido a la peor localidad de caché del
   `HashMap`). Eso provocaba inanición absoluta de los vendedores (`76` a `16`
   ventas/s, p99 de `1 s`) e incluso una caída de **−62,8 %** con consultas a ritmo
   fijo.
2. **Commit 1 (`reservas_activas`) atacó la causa de fondo del costo por consulta:**
   al eliminar los pedidos confirmados de `Evento`, el recorrido vuelve a depender
   únicamente de las reservas temporales en vuelo. La latencia mediana de
   `listar_eventos` directo al motor cayó de **`188,0 µs` a `0,32 µs`** (~588× más
   rápido), la inanición desapareció por completo y a ritmo fijo (4 lectores ×
   1/ms) la variación pasó de **−62,8 %** a estar dentro del ruido (`+3,4 %`).
3. **Commit 1 solo no alcanza frente a lectores intensivos sin pausa:** incluso con
   una consulta de `0,32 µs`, si 4 u 8 lectores consultan sin pausa directo sobre
   el motor (`mutex` o `desacoplado` sin caché), compiten continuamente por el
   `Mutex<Evento>` y tumban las ventas entre **−59 % y −75 %**.
4. **Commit 2 (`CacheAnalytics`) desacopla los lectores del lock del evento:**
   - Con 1 lector sin pausa, el throughput de ventas pasa de `2,59 M` (−22,9 %) a
     **`3,46 M` (−1,2 %)**, y el lector responde **`5,33 M` consultas/s** con p50
     de `0,13 µs` y p99 de `0,21 µs` (4 refrescos al motor en 1 segundo).
   - Con 4 y 8 lectores sin pausa, las ventas se mantienen en **`3,03 M`** y
     **`2,75 M`** ops/s (3× más que sin caché) con p99 de `11–12,6 µs`, mientras
     los lectores despachan **`7,9–8,4 M` consultas/s** con p99 de `0,85–2,13 µs`.
   - La caída residual de −13,5 % (4 lectores) y −21,4 % (8 lectores) con `pausa = 0`
     no proviene de contención por `Mutex<Evento>`, sino de **competición de CPU en
     SMT**: el procesador tiene 6 núcleos físicos (12 hilos de hardware) y la corrida
     mantiene 8 y 12 hilos girando al 100 % de CPU (consumiendo **7,6** y **11,6
     núcleos medios**, casi el techo físico del procesador). En el caso realista de
     4 lectores a 1/ms, la variación es de −2,4 % (indistinguible del ruido) con
     **3,6 núcleos medios** idénticos a la base sin lectores.

## 6. Decisión y compromiso asumido

Se adopta en producción la combinación de:

1. **`Evento.reservas_activas`:** solo mantiene reservas temporales vigentes (sin
   acumular historial de ventas confirmadas).
2. **`CacheAnalytics` en `SesionCliente`:** caché perezosa *single-flight* sin
   hilos extra, con TTL por omisión de **`250 ms`** (`cache_analytics_ms`
   configurable por INI y `--cache-analytics-ms` por CLI; con `0` se desactiva).

**Compromiso explícito:** los clientes de `ConsultarAnalytics` y `ListarEventos`
reciben una foto consistente (`libres + reservados + vendidos == total` e
`ingresados <= vendidos`) con un desfasaje acotado por `cache_analytics_ms`
(hasta 250 ms). Para hacerlo transparente al operador, `AnalyticsResponseJson` y
`cliente_analytics` informan el campo `edad_ms` indicando cuántos milisegundos
atrás se tomó la foto del inventario.

## 7. Limitaciones

- Una sola máquina (AMD Ryzen 5 5600 con SMT); los valores absolutos dependen del
  hardware, aunque las proporciones entre etapas y variantes son estructurales.
- Mide el motor y la caché en memoria, sin red TCP ni serialización JSON. En
  `nodo_backend` en producción, `SesionCliente` además lee `FotoEventos` mediante
  `Arc<Vec<ResumenEvento>>` sin clonar el vector de resúmenes, reduciendo aún más
  el costo de lectura respecto a la interfaz genérica `MotorReserva::listar_eventos`
  ejercitada en este benchmark.
- Cada hilo guarda como máximo 1.000.000 de muestras de latencia (`p50`/`p99` con
  lectores sin pausa reflejan la primera fracción de la ventana).

## 8. Cómo reproducirlo

```bash
cargo run --release --bin benchmark_analytics -- \
  --salida docs/experimentos/03_analytics/datos_crudos_post_correcciones.csv \
  > docs/experimentos/03_analytics/resumen_post_correcciones.md
```

Archivos de evidencia en esta carpeta:

- `datos_crudos_antes_optimizacion.csv` y `resumen_antes_optimizacion.md`: etapa 1
  (`83d2ac8`, $O(\text{asientos})$).
- `datos_crudos.csv` y `resumen.md`: etapa 2a (`cf7b8fc`, sin ventas previas).
- `datos_crudos_baseline_con_vendidas.csv` y `resumen_baseline_con_vendidas.md`:
  etapa 2b (`2b3f525`, baseline antes de las correcciones con 40.000 vendidas
  previas).
- `datos_crudos_post_correcciones.csv` y `resumen_post_correcciones.md`: etapa 3
  (`ac40eaa`, post-correcciones con `reservas_activas`, `MotorDesacoplado` y
  `CacheAnalytics`).
