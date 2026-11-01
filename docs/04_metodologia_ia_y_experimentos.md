# Metodología de Trabajo con IA, Registro de Prompts y Experimentos

Este documento explica cómo cumplir con uno de los requisitos más importantes de
evaluación de este cuatrimestre: **el uso inteligente, crítico y documentado de
la IA generativa y la toma de decisiones basada en métricas**.

---

## 1. Qué busca la Cátedra respecto a la IA (y qué castiga)

Del enunciado oficial:

> *"Durante las semanas de cursada se tendrán encuentros de avance... donde cada
> grupo hará una pequeña presentación del progreso de su proyecto, las
> decisiones tomadas, los resultados obtenidos, **los prompts utilizados y las
> correcciones que tuvieron que hacer sobre los mismos para llegar a los
> resultados esperados**."*
>
> *"Toda fuente, archivo, ejecución y prompt utilizado para el desarrollo de la
> solución y las presentaciones deberá ser incluido en el repositorio, **dando
> nota explícita de las modificaciones y mejoras aportadas por los alumnos
> respecto de las bases. El uso de fuentes, incluyendo IA generativa sin
> supervisión por los alumnos implica la desaprobación automática.**"*

### La diferencia entre Desaprobar y Sacarse un Destacado

- **Mal uso (Desaprobación)**: Pedirle a la IA *"haceme el servidor del TP"*,
  commitear el código sin mirarlo y no saber explicar por qué se usó un `Mutex`
  en vez de un `RwLock` o no notar que la IA dejó un `MutexGuard` vivo durante
  una llamada por socket.
- **Buen uso (Lo que vamos a hacer)**:
  1. Usar la IA como *sparring* de diseño para explorar pros y contras de
     distintas herramientas de concurrencia.
  2. Pedirle que genere dos prototipos pequeños (ej. Prototipo con `RwLock` vs
     Prototipo con `mpsc`).
  3. **Auditar y corregir lo que genera la IA** (por ejemplo: *"La IA
     inicialmente mantenía el lock del evento durante la llamada al socket de
     pagos; nosotros detectamos este cuello de botella y lo refactorizamos a una
     reserva en dos fases"*).
  4. Medir ambos prototipos bajo carga y elegir con datos en la mano.

---

## 2. Cómo Guardar y Archivar Prompts sin Volverse Locos

Para que los 3 integrantes del grupo trabajen ordenados y no pierdan ningún
prompt ni discusión importante, implementamos el siguiente flujo en el repo:

### Regla del Equipo: La carpeta `docs/prompts/`

Cada vez que uno de los tres tenga una sesión de trabajo relevante con la IA
(para diseñar un módulo, armar un prototipo, resolver un bug de concurrencia o
armar un test de stress), al terminar la sesión crea un archivo Markdown en
`docs/prompts/NN_nombre_descriptivo.md`.

Además, ya creamos una **Skill Agéntica** en este proyecto
([`.agents/skills/tp-concurrentes-assistant/SKILL.md`][skill]). Cuando estén
trabajando acá en Antigravity, simplemente le pueden decir al final del chat:

> *"Documentá esta sesión en `docs/prompts/` usando la skill del TP."*

Y el agente va a generar automáticamente la bitácora con:

1. **Fecha e Integrante(s)**.
2. **Objetivo de la consulta**.
3. **Prompts enviados** (textuales).
4. **Respuesta / Código base propuesto por la IA**.
5. **Análisis crítico, errores detectados en la IA y correcciones de los
   alumnos** *(esta es la sección que van a mostrar en los Check-ins)*.
6. **Resultado final y archivos del repo involucrados**.

---

## 3. Cómo Hacer las Pruebas de Carga y Tomar Métricas Formales

El enunciado pide:

> *"Para la decisión sobre las mismas, se deberán implementar prototipos de las
> diferentes opciones para cada una y realizar una evaluación formal con
> métricas que ayuden a determinar cuál será la utilizada en la versión final.
> Las métricas deberán incluir **uso de memoria, uso de CPU, tiempos de
> respuesta y análisis comparativos de la complejidad del código**."*

### ¿Cómo medimos cada una de las 4 métricas de forma simple y reproducible?

#### 1. Tiempos de Respuesta (Latencia Promedio, p95, p99 y Throughput)

En nuestro binario `cliente_ventas` (en modo benchmark) o en un binario
`benchmark_runner`:

- Lanzamos $C$ hilos clientes concurrentes (ej. $C \in \{10, 100, 500, 1000\}$)
  que envían $N$ peticiones cada uno.
- Cada hilo mide con `std::time::Instant::now()` cuánto tarda desde que envía el
  pedido por el socket hasta que recibe la respuesta (`elapsed().as_micros()`).
- Al finalizar la corrida, el programa ordena el vector de latencias e imprime:
  - **Throughput**: Total de operaciones por segundo ($\text{ops/seg}$).
  - **Latencia Media**: Promedio en $\text{ms}$.
  - **Latencia p95 y p99**: El tiempo por debajo del cual se respondió al 95% y
    99% de los usuarios.

#### 2. Uso de CPU y Uso de Memoria (RAM) en Linux

Cuando corramos cada prototipo del servidor en Linux, en lugar de lanzarlo solo
con `cargo run --release --bin nodo_backend`, lo lanzamos envuelto con
`/usr/bin/time -v`:

```bash
/usr/bin/time -v ./target/release/nodo_backend --prototipo rwlock
```

Cuando termina la prueba de stress, `/usr/bin/time -v` nos imprime gratis las
métricas exactas del kernel de Linux:

- `Percent of CPU this job got`: **Uso de CPU (%)**.
- `Maximum resident set size (kbytes)`: **Pico de uso de Memoria RAM física
  (RSS en KB/MB)**.
- `Voluntary context switches` / `Involuntary context switches`: **Cambios de
  contexto de hilos** (ideal para explicar en el check-in la diferencia entre
  usar 1.000 hilos vs un ThreadPool acotado o Async).

#### 3. Complejidad del Código

Para cada prototipo comparamos en una tabla:

- Cantidad de líneas de código (LOC).
- Cantidad de primitivas de sincronización expuestas (`Mutex`, `RwLock`,
  `Condvar`, `mpsc::channel`).
- Esfuerzo cognitivo para garantizar ausencia de *deadlocks*.

### Tabla Modelo para Presentar en los Check-ins

En `docs/experimentos/` guardaremos tablas como esta para cada decisión:

| Prototipo | Media (ms) | p99 (ms) | Req/s | RAM | CPU | Switches |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Mutex** | 14.2 | 48.5 | 1850 | 42MB | 185% | 94.2k |
| **RwLock** | **3.1** | **9.4** | **7400** | **12MB** | **310%** | **18.1k** |
| **Actor** | 4.0 | 11.2 | 6100 | 11MB | 195% | 15.3k |

- **Opción A (Hilo por cliente + `Mutex<Estadio>`)**: Descartado por alta
  contención en lecturas.
- **Opción B (ThreadPool + `RwLock<Evento>` en 2 fases)**: **Elegido**;
  aprovecha paralelismo en consultas y sugerencias.
- **Opción C (Actor por Evento con `mpsc`)**: Muy limpio, pero encola lecturas
  detrás de reservas.

[skill]: ../.agents/skills/tp-concurrentes-assistant/SKILL.md
