# Registro de Interacción con IA #04 - Variantes de Concurrencia (MotorMutex y MotorMpsc) y Benchmark

- **Fecha**: 2026-11-03
- **Integrante(s)**: Geronimo Fanti (Integrante 2)
- **Componente / Decisión**: Versión concurrente del motor de reservas (`Mutex` por evento y hilo dueño con `mpsc`), casos de concurrencia compartidos, test diferencial contra una referencia de un solo hilo, y benchmark comparativo con verificación de consistencia.
- **Modelo / Herramienta utilizada**: Claude Code (Claude Sonnet 5.5)

---

## 1. Contexto y Objetivo de la Consulta

Con el dominio ya resuelto en un solo hilo (registro #03: `Evento`, reserva en dos fases, "Sugerir N" y el trait `MotorReserva`), el objetivo de la sesión fue el segundo y el tercer paso del plan del Integrante 2:

1. Hacer el motor seguro para muchos hilos, de varias formas distintas, detrás del mismo trait.
2. Compararlas con un benchmark formal (rendimiento, CPU, memoria y complejidad) y dejar las ejecuciones como evidencia.

El problema de concurrencia central es que miles de pedidos compiten por los mismos asientos del mismo evento: no puede haber un asiento vendido dos veces, ni tickets que no correspondan a una confirmación, ni un ticket que entre dos veces en el molinete. El enunciado pide decidir con prototipos y métricas, no por intuición.

Se trabajó en pasos chicos, con un commit por cada cambio significativo y sin crates externos (solo `std`). Dos veces el integrante autorizó a avanzar sin esperar su OK para varios pasos seguidos, a cambio de una lista final de qué cubría y qué no cada test.

---

## 2. Prompts Utilizados

Se transcriben los prompts del integrante tal como se escribieron. Cuando se pegó contenido largo, se resume entre corchetes.

### Prompt 1: Verificación de contexto

```text
Tienes el contexto del enunciado y mi contexto como integrante 2?
```

### Prompt 2: Pedido del paso 2 y lectura del repo

```text
Bueno de estos 3 pasos, ya hice el primero. Quiero que ahora me ayudes con el segundo, para eso tendrias que scanear el repo para tener el contexto de como fui haciendo las cosas

[se pegaron los tres pasos de contexto-local/temporal.md: 1. lógica de reserva en un solo hilo; 2. hacerla segura para muchos hilos con Mutex, hilo dueño con mpsc, RwLock y una versión de un solo hilo como referencia; 3. compararlas con un benchmark y escribir conclusiones]
```

### Prompt 3: Decisiones del test compartido

```text
Podrias explicarme como es eso de que el trait exige Send + Sync.
1. Los casos del test compartido me parecen correctos
2. Vamos con la opcion A.
3. Si pone el test compartido en tests/comun/mod.rs
4. Ok
```

### Prompt 4: Motor roto para probar los tests

```text
Pero entonces no se estan usando locks en los tests?.
Que tal si antes de seguir agregamos un motor roto para los tests?
Los casos de k6 que mencionas son las unicas combinaciones validas, esta bien
```

### Prompt 5: Posible cuelgue

```text
Veo que te colgaste, creo que con lo del test que detecta motor roto, probablemente ocurrio un deadlock
```

### Prompt 6: El documento de experimentos debe tener resultados

```text
Una consulta, en el archivo de experimentos que creaste, la idea no seria que sea algo mas cortito que contenga los resultados del experimento? eso por lo que veo todavia no esta. Sobre las decisiones, estan bien, es como yo lo habia pensado. Por ahora intentemos mantener las cosas simples, yo habia pensado hacer MotorMutex y MotorMpsc
```

### Prompt 7: Autorización para avanzar sin esperar

```text
Los casos E1-E6 están bien. No esperes mi OK: escribí los tests y EstadoEvento de una
vez, y al final listame qué cubren y qué no. Después seguí con MotorMutex y su
ejecución contra tests/comun, y proponeme el commit de cada paso.
```

### Prompt 8: Alcance de los tests de MotorMpsc

```text
Podrias primero darme un recordatorio de que es 'K', 'c' y 'p' en los tests. Por que no alcanza solo con K1 a K7 para probar el motor mpsc?
```

### Prompt 9: Qué es la referencia

```text
que seria la 'referencia' EstadoEvento?, pero me parece bien
```

### Prompt 10: Problema de agotamiento de eventos en el benchmark

```text
Continuemos. Con respecto al proximo commit del benchmark te marco algunas cosas. El problema principal que veo es que los eventos se agotan, creo que con el flujo "sugerir, reservar, confirmar" repetido, en poco tiempo se vende todo y el resto de la corrida son errores SinDisponibilidad.
No quiero que hagamos una sola corrida por combinacion, hagamos por lo menos 3 para reportar el promedio (ademas podriamos tomar otros datos como la mediana)
```

### Prompt 11: Decisiones del benchmark e invariantes

```text
Ciclo estacionario: sí, mejor que eventos enormes.
5 corridas: sí. Son baratas, ya que todo corre en menos de 10 minutos.
Un proceso por corrida con script de bash y CSV: sí, y el CSV queda como evidencia de las ejecuciones.

Antes menciono un ajuste, recuerda que no tiene que haber asientos vendidos dos veces y que la cantidad de tickets coincida con las confirmaciones exitossas
```

### Prompt 12: Script, resumidor y README

```text
dale arma el script correspondiente con el resumidor. Y explica como se debe probar en el readme. Podria servir un comando para correr todo y otro para correr una combinacion o algo para tener una opcion corta
```

### Prompt 13: Cómo probar y commitear

```text
Escucha, veo que generaste muchos archivos. No importa si hay algun error, lo veo mas adeltante. Dime como probarlo y lo de add y commit
```

### Prompt 14: Lectura de resultados

```text
Revisa el resumen del benchmark, cual tuvo mejor rendimiento?
```

### Prompt 15: Repregunta sobre el throughput

```text
el throughput media parece menor en mpsc, por que dices que motor mutex fue mejor?
```

---

## 3. Resumen de la Respuesta / Propuesta de la IA

1. **Lectura del repo y diagnóstico:** la IA relevó el dominio, el mock y el framework de benchmark. Señaló que `docs/06` estaba desactualizado (pedía `tokio`, `actix` y la firma vieja del trait) y que la "versión de un solo hilo" no puede implementar el trait, porque `&self` y `Sync` obligan a tener algún lock.
2. **Casos de concurrencia compartidos (K1 a K7):** siete casos escritos contra el trait (no contra el mock) con `thread::scope` y `Barrier`: un solo ganador entre 64 hilos, conjuntos solapados sin colgarse, venta hasta agotar sin sobreventa, idempotencia en paralelo, ticket que entra una sola vez, `confirmar` contra `liberar` en carrera y eventos independientes. Un `con_limite` convierte un deadlock en un fallo con mensaje.
3. **Motor roto:** `MotorReservaRoto`, con tres defectos clásicos (actualización perdida, validación no atómica y orden de locks invertido) y un control sin defecto, para comprobar que K1 a K7 detectan fallas reales.
4. **Documento de diseño** (`docs/09`): alternativas con análisis de deadlock (condiciones de Coffman), equidad y fallas, hipótesis a contrastar y alternativas descartadas.
5. **`EstadoEvento`:** el evento junto con sus tickets, sin locks (`sugerir` con `&self`, el resto con `&mut self`). Es lo que envuelven las variantes, así solo cambia la sincronización.
6. **`MotorMutex`:** un `Mutex` por evento y catálogo inmutable, un solo lock por operación.
7. **`MotorMpsc`:** un hilo dueño por evento, `ComandoEvento` con su canal de respuesta, `Drop` que suelta los emisores antes de esperar a los hilos, y `ErrorReserva::CanalCerrado`.
8. **Test diferencial:** una secuencia pseudoaleatoria determinista (generador propio) aplicada a la referencia y a cada motor en un solo hilo, comparando todas las respuestas.
9. **Benchmark:** driver propio con carga estacionaria, verificación de invariantes al final, una corrida por proceso con salida CSV, script de bash (`todo`, `rapido`, `una`, `resumir`), resumidor en Rust con promedio, mediana, mínimo, máximo y desviación estándar, y sección en el README.
10. **Lectura de resultados:** `MotorMutex` rindió más en throughput, latencia mediana y CPU por llamada en todos los escenarios. La excepción es la latencia de cola (p99) en el evento caliente con 16 y 64 hilos, donde `MotorMpsc` fue mejor.

---

## 4. Análisis Crítico, Errores y Correcciones de los Alumnos

> [!IMPORTANT]
> En esta sección se documenta la supervisión activa del equipo sobre la IA.

- **¿Qué problemas o limitaciones tenía la propuesta inicial de la IA?**
  - **Documento de experimentos equivocado.** La IA volcó el análisis de alternativas de diseño en `docs/experimentos/`, que es el lugar de los resultados medidos. Era largo, no tenía ningún dato y cubría cuatro variantes.
  - **Flujo de carga del benchmark que agotaba los eventos.** La propuesta era repetir `sugerir`, `reservar` y `confirmar`. Con 64 hilos y un evento de 200 asientos, se vende todo en unas 100 compras y más del 99 % de una corrida de 100.000 llamadas serían `SinDisponibilidad`, un camino de error que además recorre el evento entero dos veces. Un segundo efecto, que la IA detectó al replantear: `sugerir` busca siempre desde el primer asiento, así que los vendidos forman un prefijo que crece y cada llamada cuesta más a medida que avanza la corrida.
  - **Tests que nunca habían fallado.** K1 a K7 pasaron contra el mock a la primera. Con un `RwLock` global que serializa todo, eso no prueba que detecten fallas.
  - **Motor roto con detección intermitente.** La primera versión abría la ventana de la carrera con `yield_now`. Midiendo, K5 no detectaba el defecto en 18 de 60 corridas y K1 en 1 de 60.
  - **`con_limite` no cubría el `Drop`.** El motor se soltaba después del aviso de fin, así que un `Drop` colgado de `MotorMpsc` congelaba el test sin mensaje.
  - **Medición de recursos contaminada.** Con `/usr/bin/time -v` el proceso entero incluye la preparación y la verificación, que son secuenciales: con `mpsc` y 100.000 llamadas la ventana medida duraba 0,26 s y el proceso 1,27 s. La memoria pico también incluía el crecimiento del motor durante el sondeo final.
  - **La primera versión de esa medición se medía a sí misma.** El hilo que leía `/proc` entraba en la muestra: una sola hebra de la referencia figuraba con 2,54 núcleos en la ventana corta.
  - **`ResultadoBenchmark` trunca a microsegundos enteros,** y estas llamadas duran menos que eso.
  - **Afirmaciones erróneas de la IA, corregidas durante la sesión:** dijo que el hook de pre-commit fallaría con un commit que no compila (prueba el árbol de trabajo, no el staging); dejó dos bloques `> [!...]` adyacentes en `docs/06` (regla MD028 de `markdownlint`); y un test suyo (`s9`) suponía un orden de filas que el resumidor no usa.
- **¿Qué modificaciones o mejoras aplicó el grupo?**
  - **Decisiones propias del integrante:**
    - Pidió el motor roto antes de seguir programando variantes (Prompt 4).
    - Corrigió el lugar de los resultados: el documento de diseño pasó a `docs/09` y `docs/experimentos/` queda para datos medidos (Prompt 6).
    - Simplificó el alcance a dos variantes, `MotorMutex` y `MotorMpsc`; `RwLock` quedó postergada (Prompt 6).
    - Aceptó el catálogo inmutable y los tickets dentro del estado del evento, y descartó la variante optimista.
    - Señaló que los eventos se agotaban y exigió un ciclo estacionario en lugar de eventos enormes (Prompts 10 y 11).
    - Exigió al menos 3 corridas por combinación con promedio y mediana, y aceptó 5 con un proceso por corrida y el CSV como evidencia.
    - Exigió que se verifique que no haya asientos vendidos dos veces y que los tickets coincidan con las confirmaciones exitosas (Prompt 11).
    - Pidió renombrar los casos de `MotorMutex` y `MotorMpsc` (`cat`, `cierre`, `canal`) para no confundirlos con los del dominio.
    - Pidió una opción corta y una opción de una sola combinación en el script, además de la corrida completa (Prompt 12).
  - **Mejoras que surgieron al verificar con mediciones y se aplicaron:**
    - La ventana de la carrera pasó de `yield_now` a una pausa real y configurable; con eso la detección dio 0 fallos en 100 corridas, en debug y en release.
    - `con_limite` suelta el motor antes de avisar. Se comprobó con una mutación (`Drop` con el orden invertido): con el cambio falla con "posible deadlock"; sin el cambio el test se congela sin mensaje.
    - El test diferencial se validó rompiendo tres veces el envoltorio en una copia aislada (TTL a la mitad, error en `validar_ingreso` de evento inexistente, `ahora` ignorado); en los tres casos falla con la semilla y el número de operación.
    - La CPU, los cambios de contexto y la memoria pico se leen de `/proc` dentro del proceso y solo durante la ventana (`schedstat` por hilo, barreras para mantener vivos a los hilos hasta tomar la muestra final, `clear_refs` para reiniciar el pico). `/usr/bin/time -v` quedó como contraste. Se excluyó al hilo que mide: la referencia pasó de 2,54 a 0,97 núcleos en la ventana corta.
    - El benchmark calcula los percentiles en nanosegundos con las mismas constantes y no usa `RunnerBenchmark`.
    - El test que comprueba que un hilo ocupa un núcleo falló con 7,1 núcleos porque `cargo test` corre los tests de un archivo en paralelo y la muestra mide todo el proceso; se movió a un archivo con un único test.
    - La verificación del benchmark se probó contra el motor roto (actualización perdida y validación no atómica) y contra datos manipulados a mano (asiento vendido dos veces, confirmación que no entrega lo reservado, pedido confirmado dos veces, ingreso doble, ticket fuera de la preventa y estado del motor que no coincide con los tickets).
- **Validaciones del integrante:**
  - Revisó el diseño y aprobó cada decisión antes de implementarla (casos K, `EstadoEvento`, variantes, matriz del benchmark).
  - Ejecutó la corrida completa del benchmark en su máquina (270 corridas) y commiteó el CSV y el resumen como evidencia.
  - Leyó el resumen y repreguntó para confirmar cómo interpretar el throughput (Prompt 15).
  - Resolvió el orden de los commits tras un `git commit` hecho sin `git add` (se rehizo con `git reset HEAD~1` y se recomitó en orden).
  - *Completar por el integrante con su propio criterio: qué partes del código revisó con más atención, qué probó por su cuenta y qué cambió respecto de lo generado.*

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada:** el estado de cada evento (`EstadoEvento`) no tiene locks y lo envuelven dos variantes con un catálogo inmutable: `MotorMutex` (un `Mutex` por evento, un solo lock por operación) y `MotorMpsc` (un hilo dueño por evento con canales `mpsc`). Una referencia de un solo hilo sirve de oráculo y de línea base. Cada variante se acepta si pasa K1 a K7, el test diferencial y las invariantes del benchmark.
- **Resultado del experimento** (datos en `docs/experimentos/datos/`): con 100.000 llamadas, `MotorMutex` tuvo entre 3,8 y 45 veces más throughput que `MotorMpsc`, menor latencia mediana y mucho menos CPU por llamada. `MotorMpsc` solo ganó en latencia de cola (p99) con 16 y 64 hilos sobre un único evento. En un evento caliente, más hilos empeoran a `MotorMutex`. La memoria casi no distingue a las variantes.
- **Limitaciones registradas:** la carga es de lazo cerrado, así que la cola de `MotorMpsc` nunca crece y la hipótesis de memoria bajo sobrecarga no se puede validar; los niveles de 100 y 1.000 llamadas son muy ruidosos; se midió en una sola máquina de 12 núcleos.
- **Pendiente:** el informe corto con resultados en `docs/experimentos/` y la decisión final de cuál variante usar en el servidor.
- **Archivos creados/modificados**:
  - `src/concurrencia/estado_evento.rs`, `motor_mutex.rs`, `comando_evento.rs`, `motor_mpsc.rs`, `mod.rs`
  - `src/dominio/error_reserva.rs` (variante `CanalCerrado`)
  - `src/benchmark/concurrencia/` (configuración, plan de carga, ejecución, barreras, muestreo de recursos, verificación, informe y tipos auxiliares)
  - `src/benchmark/resumen/` (estadísticas, lectura del CSV y armado del resumen)
  - `src/bin/benchmark_concurrencia.rs`, `src/bin/resumir_benchmark.rs`, `src/constantes.rs`, `src/benchmark/mod.rs`, `Cargo.toml`
  - `scripts/correr_benchmark_concurrencia.sh`
  - `tests/comun/mod.rs`, `tests/roto/`, `tests/diferencial/`
  - `tests/test_concurrencia_mock.rs`, `test_concurrencia_mutex.rs`, `test_concurrencia_mpsc.rs`, `test_detecta_motor_roto.rs`, `test_estado_evento.rs`, `test_diferencial_variantes.rs`
  - `tests/test_benchmark_concurrencia.rs`, `test_recursos_benchmark.rs`, `test_nucleos_referencia.rs`, `test_resumen_benchmark.rs`
  - `docs/09_diseno_variantes_concurrencia.md`, `docs/06_guia_concurrencia_benchmarks_integrante2.md` (nota de guía reemplazada), `README.md`
  - `docs/experimentos/datos/benchmark_concurrencia_20261103_185734.csv` y su `_resumen.md`
