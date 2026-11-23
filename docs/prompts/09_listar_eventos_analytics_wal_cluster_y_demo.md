# Registro de Interacción con IA #09 - Listar eventos, analytics, WAL en el nodo, integración con la elección de líder y demo en vivo

- **Fecha**: 2026-11-23
- **Integrante(s)**: Geronimo Fanti (Integrante 2 / C)
- **Componente / Decisión**: Listar eventos y disponibilidad, API y terminal de analytics con su experimento, WAL conectado al nodo (recuperación, cliente y monto, reportes batch), integración con la elección de líder de mi compañero, cliente de carga, traza de peticiones y script de la demo.
- **Modelo / Herramienta utilizada**: Claude Code (Claude Sonnet 5.5)

---

## 1. Contexto y Objetivo de la Consulta

Quedaban dos cosas de mi parte que la división de trabajo no explicaba bien (listar eventos y la API de analytics) y, además, mi compañero había terminado el WAL y otro había hecho la elección de líder. La sesión fue larga y siguió este orden:

1. **Listar eventos y analytics.** Se agregó `listar_eventos` al trait del motor, un contador de ingresos por evento, contadores atómicos de cobros y ventas, la consulta `ConsultarAnalytics` y la terminal `cliente_analytics`.
2. **WAL.** Se trajo lo de mi compañero (`main`), se conectó al nodo (recuperación al arrancar), y se hizo que la compra alimente los reportes batch y que el WAL guarde el cliente y el monto.
3. **Experimento de analytics.** Un benchmark aparte y su reporte, que terminó mostrando un problema de equidad del `Mutex`.
4. **Elección de líder.** Merge de la rama de mi otro compañero y verificación con un cluster real. Ahí apareció que el failover pierde las ventas, porque el WAL todavía no se replica.
5. **Demo en vivo.** El profesor pidió mostrar el camino feliz, la caída del líder, la compra de la misma entrada y el reuso de una entrada. Se hizo un cliente de carga, un script con la topología leída de la configuración, una traza en vivo de las peticiones y una segunda terminal de analytics.

---

## 2. Prompts Utilizados

Se transcriben los que definen decisiones, con `[...]` donde se recortó. El resto se resume al final.

### Prompt 1: Qué falta de mi parte

```text
Tienes la consigna y el contexto? quiero que analices el repo para entender como estoy trabajando. Faltan dos cosas que no se si estan bien explicadas en las division de trabajo pero como corresponder a mi parte las voy a hacer. Una es Listar eventos y disponibilidad (tendria que agregar ahi esas funciones al trait entiendo yo), y la otra es hacer lo de la  api de analytics [...] Entiendo que eso choca directamente con lo que yo hice (todo el flujo de la reserva, con orquestar compra, y todo eso)
```

### Prompt 2: Traer el WAL de mi compañero

```text
Espera antes de seguir. Mi compañero ya implemento todo lo de la WAL y yo ya acepte sus cambios para que esten en main. Quiero traer esos cambios y ya ver como lo adapto a mi parte. [...] yo para agilizar las cosas habia tocado algo de lo del mock de mail, si hay conflictos con eso preferiria que se quede la version de él y ver si tengo que adaptar algo. Tambien no me queda claro si resolvio todo lo que faltaba de WAL o si yo ahora tengo que usar en el proceso de la compra la WAL
```

### Prompt 3: Qué es el experimento de analytics

```text
Entonces lo de la WAL ya estaria todo? que paso con lo de cliente_id? Como seria lo del experimento de analytics? la consigna del trabajo dice "El sistema deberá proveer una API de analytics con información en tiempo real de las ventas, así como del estado de ingreso para los eventos en vivo." Eso no seria simplemente una terminal que tire datos mientras se ejecuta? El benchmark que me propones seria distinto al que ya tengo, o seria actualizar ese? Repiteme que seria lo de agregar contadores
```

Y después de que la IA propuso extender el benchmark existente: *"No termino de entender el problema, cual seria la decision que tengo que respladar?"* Eso llevó a replantear el experimento como un binario aparte, con la pregunta "¿contestar analytics frena las ventas?".

### Prompt 4: Repetir la corrida con el equipo en reposo

```text
Volvemos a correr el experimento pero ahora con performance y sin apps abiertas, solo vscode?, si hacemos eso para no hacer tanto ruido yo borraria la pasada anterior. O crees que los resultados serian muy similar?
```

### Prompt 5: Por qué el Mutex no es equitativo

```text
Eso de que mutex no es equitativo, se vio mas afectado por esto de analytics? por que pasa eso?
```

### Prompt 6: Integrar la elección de líder y cómo se usa el sistema

```text
Para lo de replicacion o eleccion de lider entre nodos. Ya esta el pull request de mi compañero que lo hizo. Podriamos ahora unir todo, y corregir los conflictos. Con respecto a como se usa el programa, vos ahi pones echo '{"tipo":"ListarEventos"}' | nc -q1 127.0.0.1 8084 esa seria siempre la forma de dar las acciones de los clientes? yo me imaginaba mas como que una terminal se conecta al servidor y ahi empieza a dar los comandos, o seria lo mismo?
```

### Prompt 7: Qué queda antes del pull request

```text
Bueno ya estaria. lo del El problema: el failover pierde las ventas lo van a modificar mis compañeros. Que cosas quedarian antes de hacer el pull request para que sigan?
```

### Prompt 8: El script de la demo

```text
Prepara el script para la demo, el profesor nos dijo: [...] También van a tener que mostrar cómo su sistema funciona correctamente en las situaciones más relevantes (camino feliz, se cae el líder, todos quieren comprar la misma entrada, una misma entrada se intenta usar varias veces, etc.) en vivo
```

Después, tres ajustes míos que cambiaron el diseño:

```text
Tengo una duda, se puede cambiar la topologia, por si nos lo piden, entiendo que acá por default se levanta con 3 nodos. No seria interesante un archivo para configurar esto?
```

```text
La demo sirve pero no es como yo la pensaba. No seria interesante que este la opcion de ver por consola todas las peticiones al servidor? o crees que es inviable porque son muchas en poco tiempo?
```

```text
si, prefiero dos terminales, una con analytics, asi es como lo habia pensado
```

### Prompt 9: Lo que vi al probar la demo a mano

```text
La terminal una se queda asi, y no parece terminar. Esto paso practicamente al comienzo de la ejecucion, cuando abri la segunda terminal [...] Y en la terminal de analytics parece que siempre consulta al mismo evento tambien
```

```text
Ahora mejor, pero los mensajes de error en algunos pasos tapan toda la consola 1. Creo que falta ocultar eso, no? Por ejemplo en un momento determinado se muestra mucho
```

### Otras consultas (resumidas)

- Que me proponga, a medida que avanzamos, el `git add` con los archivos y el `git commit` con el mensaje en una sola línea.
- Para qué era el `Send + Sync` en el trait del registro de compras.
- Si se podía revertir el commit del reporte o convenía hacer otro con el arreglo (hice otro).
- En qué carpeta estaban `ReplicadorWal` y `MotorConWal::con_replicador`, y si el documento `10_diseno_plano_control_cluster.md` venía de la rama de mi compañero (sí, y lo moví a `docs/diseno/`).
- Si el sistema maneja un solo evento y si está pensado para más.
- Si la demo ya usaba el programa de analytics o era aparte.

---

## 3. Resumen de la Respuesta / Propuesta de la IA

- **Listar eventos.** Método nuevo en el trait, con un `ResumenEvento` por evento ordenado por id. Cada motor toma un solo lock por vez, así que no hay espera circular. Se agregó el mensaje `ListarEventos`.
- **Merge con el WAL.** Los conflictos eran solo de documentos. Se respetó la carpeta `02_concurrencia` mía y la versión de mi compañero del mock de mail (quedó idéntica a `main`).
- **WAL en el nodo.** `MotorRecuperado` reconstruye el estado de cada evento al arrancar y envuelve el motor en `MotorConWal`. Las reservas en vuelo no se resuelven contra pagos al arrancar, porque `ResolutorHuerfanas` **cobra** si el mock nunca vio la transacción.
- **Reportes batch.** Un trait `RegistroCompras` que el orquestador invoca en cada cobro y en cada venta, con un registro que escribe los logs de ventas y pagos y un ayudante propio de fechas UTC.
- **Cliente y monto en el WAL.** Un método del trait con implementación por defecto, `reservar_asientos_de_cliente`, que solo `MotorConWal` sobreescribe. Así no cambian los otros cinco motores ni los tests.
- **Analytics.** Contador `ingresados` bajo el mismo lock que valida el ticket, contadores atómicos de compras, consulta `ConsultarAnalytics` y terminal `cliente_analytics`.
- **Experimento de analytics.** Un benchmark aparte (`benchmark_analytics`) con vendedores y lectores sobre el mismo evento, y su reporte. Terminó mostrando inanición casi total con `MotorMutex` y 50.000 asientos si los lectores consultan sin pausa.
- **Elección de líder.** Merge de `feature/eleccion-de-lider`: se respetó que eliminara el servidor con pool y se adaptó `nodo_backend` y mis tests. Con 3 nodos reales: líder nuevo en 3 a 7 s, pero el nuevo líder no tiene las ventas del anterior.
- **Demo.** `cliente_carga` (todos los clientes a la vez con una barrera y veredicto), `scripts/demo.sh` con la topología leída de `config.ini`, `ConsultarEstado`, traza en vivo de peticiones con cola acotada y plegado de ráfagas.
- **Verificación.** Antes de cada commit: formato, `clippy`, `cargo doc`, auditoría de reglas y toda la suite. Al final, 480 tests en 66 suites. Se usaron mutaciones para comprobar que los tests nuevos detectan lo que dicen detectar.

---

## 4. Análisis Crítico, Errores y Correcciones de los Alumnos

> [!IMPORTANT]
> En esta sección se documenta la supervisión activa del equipo sobre la IA.

<!-- Propuesta: lo de abajo sale de lo que pasó en la sesión. Revisar y reemplazar con palabras propias. -->

- **¿Qué problemas o limitaciones tenía la propuesta inicial de la IA?**
  - **Afirmó algo sin probarlo.** Dijo que la terminal de analytics "sigue sola al nuevo líder". Lo que había probado era seguir una redirección, no sobrevivir a la caída del líder que ya tenía memorizado: con nodos reales la terminal insistía con el líder muerto para siempre. Se arregló recién cuando hablamos de usar dos terminales en la demo.
  - **El primer resultado del experimento de analytics era engañoso.** La corrida con `powersave` y aplicaciones abiertas daba un costo de entre 6 % y 7 % a ritmo fijo con 50.000 asientos, y la corrida con `performance` dio entre 18 % y 25 %. El reporte y la decisión tuvieron que reescribirse.
  - **Su cuenta previa no anticipó la inanición.** Había estimado el costo como "% de tiempo con el lock tomado". El `Mutex` no equitativo dejó a los vendedores casi sin ventas, algo que apareció recién al medir.
  - **Propuso extender el benchmark existente.** Al leer el código se vio que obligaba a tocar unos 12 archivos ya validados y a mezclar corridas en el resumen, y se pasó a un binario aparte.
  - **La traza mostraba una línea por petición.** Con ráfagas de 100 a 150 clientes inundaba la consola, y el polling de la terminal de analytics tapaba el aviso de ENTER. Lo detecté yo probando a mano.
  - **Errores de medición y de tests propios de la IA.** Un `grep` mal armado dio "1 ms" para 3000 clientes, un test esperaba al menos 3 líneas con el hilo escritor y tenía una carrera, otro esperaba un texto que no existía, y el script ocultaba las respuestas con un `>/dev/null` de más.
  - **Commits intermedios que no compilan.** `src/red/mod.rs` acumuló declaraciones de varias funcionalidades y entró entero en el primer commit, que declara módulos que llegan en commits posteriores. El estado final sí es correcto.
- **¿Qué modificaciones o mejoras aplicó el grupo?**

<!-- Propuesta: escrita en primera persona a partir de lo que pediste y decidiste. Ajustar. -->

  - Pedí mantener el analytics lo más simple posible y dejar las decisiones de WAL para cuando el WAL estuviera funcionando, y después retomamos `cliente_id` y el monto.
  - Pedí que, en el merge, el mock de mail quedara con la versión de mi compañero, y respeté la decisión de eliminar el servidor con pool en la rama de la elección de líder.
  - Cuestioné si hacía falta un benchmark nuevo y qué decisión había que respaldar, y eso llevó a replantear el experimento.
  - Propuse repetir el experimento con `performance` y sin aplicaciones abiertas, y decidí borrar la corrida anterior. El reporte final lo documenta con el entorno real.
  - Pregunté por qué el `Mutex` no es equitativo, y eso dejó respaldado en el reporte con datos medidos y un ejemplo que se puede correr (`examples/equidad_mutex.rs`).
  - Decidí dejar el failover y la replicación del WAL a mis compañeros, y pedí la lista de lo que quedaba antes del pull request.
  - Pedí que la topología sea configurable, que se puedan ver las peticiones por consola y que los analytics vivan en una segunda terminal.
  - Probé la demo a mano y detecté que la consola 1 parecía colgada y que las ráfagas de errores la tapaban, lo que llevó a no trazar las consultas de monitoreo y a plegar las ráfagas.
  - Hice los commits de a uno, con mensajes de una línea, y pedí que antes de cada uno se corrieran el formato, `clippy`, la documentación, la auditoría de reglas y toda la suite.

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada**: Recorrer los asientos bajo el lock para responder analytics, porque a ritmo de monitor el costo es despreciable. Con consultas sin freno sobre un evento grande `MotorMutex` casi deja de vender; la salida, si hiciera falta, es una foto cacheada del resumen (no se implementó). La traza de peticiones nunca frena a quien atiende: encola en una cola acotada y descarta si no da abasto.
- **Resultados que conviene recordar**:
  - Experimento de analytics, 50.000 asientos y 4 lectores a una consulta por milisegundo: las ventas caen 24,5 % con `MotorMutex` y 17,6 % con `MotorMpsc`. Con lectores sin pausa, `MotorMutex` queda en 10 a 72 ventas por segundo porque los lectores ocupan el lock entre el 97 % y el 99 % del tiempo.
  - Traza: la demo pasó de 706 a 28 líneas. Con 2000 clientes simultáneos la ráfaga tarda lo mismo con y sin traza (141, 143 y 140 ms), aunque el p99 de un cliente sube de 4 ms a 19 ms con la traza a un archivo.
  - Demo: 14 verificaciones correctas, 0 fallidas y 1 limitación conocida, en unos 41 s. Funciona con 1, 2, 3 y 5 nodos.
- **Queda pendiente**:
  - **Replicación del WAL** entre nodos y que el nuevo líder tenga el estado del anterior (hoy el nuevo líder ve 0 de 158 ventas). Es de mis compañeros A y B.
  - Resolver las reservas huérfanas sin cobrar de más (falta una consulta de pago que no cobre en `mock_pagos`).
  - Catálogo de eventos configurable (hoy hay un solo evento fijo) y que el arranque falle si el WAL tiene eventos fuera del catálogo.
  - Un cliente de ventas interactivo (comandos tipo `comprar 1 2 3`) en lugar de armar el JSON a mano.
  - Reconstruir desde el WAL los contadores de compras de analytics y el log batch tras una caída.
  - El disco llegó al 100 % por los 12 GB de `target/debug`: conviene limpiar antes de presentar y bajar la información de depuración de los tests.
- **Archivos creados/modificados**:
  - `src/dominio/`, `src/concurrencia/`: `resumen_evento.rs` y `listar_eventos` en los motores, contador de ingresados, método con cliente y monto en el trait.
  - `src/compra/`: `registro_compras.rs`, `registro_compras_multiple.rs`, `registro_compras_sin_registro.rs`, `estadisticas_compras.rs`, `resumen_compras.rs` y los cambios del orquestador.
  - `src/persistencia/`: `registro_compras_batch.rs`, `fecha_utc.rs` y la reserva del WAL con cliente y monto.
  - `src/protocolo/`: mensajes de cartelera, analytics y estado del nodo.
  - `src/red/`: `motor_recuperado.rs`, `pedido_al_lider.rs`, `cliente_analytics.rs`, `cliente_carga.rs` con su escenario y resultado, `traza_peticiones.rs`, `linea_traza.rs`, `resumen_peticion.rs` y los cambios de la sesión y la configuración.
  - `src/bin/`: `nodo_backend.rs`, `cliente_analytics.rs`, `cliente_carga.rs`, `benchmark_analytics.rs`.
  - `src/benchmark/analytics/` y `docs/experimentos/03_analytics/` (datos, resumen y reporte).
  - `scripts/demo.sh`, `configs/` y `examples/equidad_mutex.rs`.
  - Tests nuevos: `test_listar_eventos`, `test_analytics`, `test_estadisticas_compras`, `test_registro_compras*`, `test_red_motor_recuperado`, `test_wal_cliente_monto`, `test_benchmark_analytics`, `test_cliente_analytics`, `test_cliente_carga`, `test_traza_peticiones`, `test_demo_script` y los dobles de `tests/falsos/`.
  - Documentación: `docs/diseno/` (reglas del dominio, especificación de mensajes, decisión de analytics), `README.md` y este registro.
