# Registro de Interacción con IA #06 - Orquestador de compra y gestor de pagos

- **Fecha**: 2026-11-17 al 2026-11-21 (sesión larga, repartida en varios días)
- **Integrante(s)**: Geronimo Fanti (Integrante 2)
- **Componente / Decisión**: Repaso del núcleo de concurrencia y construcción del orquestador de compra (reserva → cobro → confirmación o liberación), el gestor de pagos TCP y su conexión con `SesionCliente`.
- **Modelo / Herramienta utilizada**: Claude Code (Claude Sonnet 5.5)

---

## 1. Contexto y Objetivo de la Consulta

Tras el merge con `main` (registro #05), la compra seguía sin cobro: `SesionCliente` reservaba y confirmaba en el acto. El plan de trabajo del equipo (`docs/08_plan_trabajo_distribuido_en_pasos.md`) asigna al rol C el orquestador de compra: reservar, cobrar en el mock de pagos y confirmar o liberar.

La sesión tuvo dos partes:

1. **Repaso y comprensión.** Se pidió resumir lo que hay en el repositorio, qué es el cluster, cómo se relaciona el motor con el nodo líder y qué falta del rol. Fue una serie de preguntas de aclaración (cluster, pool bloqueante contra Tokio, WAL, actores, idempotencia, `dyn`, `oneshot`, la carpeta `bin`).
2. **Construcción.** Se diseñó y construyó, en pasos chicos y con tests, la capa de orquestación entre `SesionCliente` y el motor, sin modificar el motor.

---

## 2. Prompts Utilizados

Se transcriben textualmente los que definen alcance o decisiones. El resto se resume al final de la sección.

### Prompt 1: Revisar si hace falta un merge

```text
Quiero que revises el repositorio. Creo que en main hay un commit con un documento que aca no esta, revisa si se necesita merge y si se puede hacer sin problema
```

```text
no se puede hacer un merge mas simple, es solo por algo de documentacion, creo q ni le pondria nombre al merge
```

### Prompt 2: Resumen general antes de repasar

```text
Bueno quiero ahora que revises el historial de commits o lo que seas y veas lo que yo hice, quiero repasar todo eso para entender bien, y hacer cambios si es necesario. Pero primero quiero que me hagas un resumen general de que estamos haciendo y como, es decir que tenemos y sin entrar en mucho detalle que hicieron mis compañeros
```

### Prompt 3: Validar la idea general

```text
- que es el "cluster"?
- cual es la diferencia entre las dos formas de la conexion de red (lo de pool de hilos bloqueante y Tokio async)

Antes de revisar con atencion lo mio quiero saber si tengo la idea general de forma correcta. Lo que yo hice del motor de concurrencia, struct Evento, y toda esa logica de reserva seria lo que pasaria dentro del nodo lider? yo del nodo lider y del algoritmo de eleccion que implementemos me deberia abstraer. Quien llama a mi funcion? y a cual funcion llamarian para empezar la venta para un cliente? El tema del molinete no recuerdo haber hecho nada, pero es algo que se pide, eso que seria, donde entraria?
```

### Prompt 4: Qué falta del rol según el plan

```text
A mi ahora me habian dicho que tenia que seguir con la parte de implementacion de concurrencia (asientos - transacciones). Eso esta un poco explicado en el documento 08_plan_trabajo_distribuido_en_pasos.md. Yo ahora me voy a ponerlo a leer, pero para que me anticipes, esto seria lo que ya hice? o es mas?
```

### Prompt 5: Frenar el plan hasta entender el flujo

```text
espera. no digas ningun plan todavia. Entonces a mi me llega de parte del servidor (que por cierto cual seria el archivo que hace esto, el de sesion_cliente.rs?) de hacer la reserva de un asiento, entonces tiene que entrar mi motor de reserva que ese luego llama a mi struct evento. Ahi hay varios pasos, la idea seria que entre la reserva y la confirmacion haga la operacion de pago, esto es correcto? al servidor le debe llegar o debo recibir del servidor algun dato que no este ahora?
```

### Prompt 6: Aclaraciones que corrigieron explicaciones de la IA

```text
Ok, pero quien le dice como tiene que responder el mock de pagos? no se estaria simulando que el cliente "pague" entonces?
```

```text
pero entiendo que motor no conozca mi codigo nuevo, pero cuando dices que mi codigo nuevo si conocera motor, estas diciendo que dentro del pago voy a tener que llamar a metodos del motor de reserva?
```

```text
a ok ok, entonces vos me estas proponiendo poner algo entre sesion_cliente y el motor de reserva. La idea es que sesion_cliente llame a orquestador de compra, y este se encargue tanto de la reserva como del pago y de los errores. Este orquestador llamara a un metodo de gestionar pago, este seria el que vos llamaste cliente de pagos?
```

### Prompt 7: Empezar a construir y renombrar

```text
Bueno, empecemos con la construccion. La idea es que lo hagamos basandonos en lo que discutimos. Por cierto el nombre cliente de pagos no me gusta, me gusta mas que sea algo como gestor de pagos
```

### Prompt 8: Cuestionar los nombres propuestos

```text
Para que necesitamos prost? A que te refieres con ResultadoCompra, no sera ResultadoCobro. Similar con OrquestadorCompra, no seria GestorPagos? todavia no hice el commit
```

### Prompt 9: Aprobar el diseño del orquestador

```text
1. Me parece bien SolicitudCompra, queda mas ordenado de esa forma
2. con respecto a ConfirmacionFallida entiendo que si se puede dar ese caso, entonces esta bien que exista, pero mi pregunta es, por que se podria llegar a ese caso? no seria un error de diseño? en una app real imagino que seria problematico que se cobre pero que no se confirme [...]
3. Si, eso luego

Ademas ya cree el archivo del orquestador de la compra con el struct casi vacio
```

### Prompt 10: Decisiones sobre monto, archivos ajenos y timeout

```text
Sobre las decisiones:
- monto: creo que en este tp el foco no esta puesto en complicarse con el monto, por ahora que quede lo mas facil, podria ser una constante, luego lo hablo con el equipo [...]
- Dirección del mock y timeouts: Si son cambios chiquitos no pasa nada por modificar archivos que no son mios, para agilizar los cambiaria y luego les aviso para ver que opinan. [...]
- El timeout estoy de acuerdo que sea menor (el TTL era el tiempo de la transaccion de reserva entera), creo que podria ser por ejemplo 25 segundos, que opinas?
```

### Prompt 11: Alcance del cableado de la sesión

```text
me parece bien. Procede con eso
```

(Se refiere a que `SesionCliente::nuevo(motor)` conserve su firma usando un gestor "sin cobro", y a que `reservar()` pase por el orquestador.)

### Prompt 12: Recortar el cambio en archivos del Integrante 3

```text
Los tests nuevos de test_red_configuracion estoy pensando en sacarlos. De ultima en un futuro se podrian volver a agregar, pero no me convence, tal vez los quiere hacer el compañero que se encarga de la red. Lo de ConfigRed.ttl_reserva_segundos representa algun problema ahora para lo mio? porque probablemente sea algo que mi compañero resolvera en estos dias
```

### Otras consultas (resumidas)

- Qué es WAL en este contexto y qué sería un WAL particionado por evento.
- Qué es el contrato de interfaz compartida del plan y cómo afecta al motor.
- Si el motor con `mpsc` es un actor, y qué punta del canal es cada hilo en `MotorMpsc` y `MotorMutex`.
- Quién creó la carpeta `mocks`, qué es un mock y si `motor_reserva_mock.rs` se queda en la versión final.
- Dudas de Rust sobre el código propio: `impl Into<String>`, `ttl_ms`, el `liberar_pedido` inicial de `reservar` y el bucle `desalojados`.
- Qué es la idempotencia y por qué el id de pedido se reinicia en cada nodo.
- Qué es `oneshot`, qué es el `Sender` dentro de `ComandoEvento` y por qué se usa `dyn`.
- Por qué se usa un gestor de pagos falso en los tests y qué es el "efecto" del falso.
- Qué es `src/bin/` y qué correría a la vez en la versión final.
- Si el tiempo del cluster afecta al TTL.
- Qué falta de su parte según la división original.
- Revisión de qué commits estaban hechos y cuáles faltaban.

---

## 3. Resumen de la Respuesta / Propuesta de la IA

### 3.1 Repaso

- **Merge con `main`.** `main` solo traía dos documentos nuevos. El merge no tenía conflictos y se resolvió con `git merge --no-edit main`. Se desaconsejó `rebase` porque reescribiría commits ya publicados.
- **Mapa del sistema.** Cluster de procesos `nodo_backend` iguales, donde el rol (líder o réplica) es un dato y no código distinto. `SesionCliente` es quien llama al motor mediante `Arc<dyn MotorReserva>`, y los molinetes ya estaban cubiertos por `validar_ingreso`.
- **Rol C del plan.** Los entregables C1 (actor por evento) y C2 (sugerir N y TTL) estaban hechos. Faltaban C3 (orquestador de compra) y la parte de C4 que conecta el cobro.

### 3.2 Diseño del orquestador

Se propuso una capa nueva entre la sesión y el motor, sin tocar el motor:

```text
SesionCliente → OrquestadorCompra → motor (reservar, confirmar, liberar)
                       └─────────→ GestorPagos → mock de pagos
```

- **`GestorPagos`** (trait): "sabe cobrar". Todo fallo (timeout, conexión caída, respuesta ilegible) se informa como `Incierto`.
- **`ResultadoCobro`**: `Aprobado`, `Rechazado` o `Incierto`. El tercer caso existe porque liberar los asientos de un pago que sí se cobró dejaría un cobro sin entrada.
- **`SolicitudCompra`** y **`ResultadoCompra`** (`Confirmada`, `Rechazada`, `PagoIncierto`, `ConfirmacionFallida`).
- **`OrquestadorCompra::comprar`**: reserva, y si falla no cobra; cobra sin ningún lock tomado; según el resultado confirma, libera o deja la reserva retenida.
- **`GestorPagosTcp`**: cliente TCP del mock de pagos, con timeout en cada paso y una conexión por cobro.
- **`GestorPagosSinCobro`**: aprueba siempre. Lo usa `SesionCliente::nuevo(motor)` para no romper los tests del Integrante 3.
- **Configuración**: dirección del mock en `[servidor_pagos]` de `config.ini`, `timeout_cobro_ms`, y las opciones `--pagos`, `--timeout-cobro-ms` y `--sin-pagos`.

### 3.3 Código y verificación

- 20 tests nuevos: 9 del orquestador, 8 del gestor TCP y 3 de la sesión con cobro.
- Los tests de concurrencia del orquestador (8 compradores por los mismos asientos, con `MotorMutex` y con `MotorMpsc`) se corrieron 100 veces seguidas sin fallas.
- `cargo fmt`, `clippy -D warnings`, `cargo doc`, la auditoría de reglas y la suite completa pasan.
- Prueba manual con procesos reales (`mock_pagos` y `nodo_backend`) en cuatro casos: aprobado, `--forzar-rechazo`, `--forzar-error` y sin mock.

### 3.4 Hallazgos fuera del alcance

- El mock de pagos guarda en su caché también los `ErrorServicio`, así que reintentar con la misma transacción devuelve ese error para siempre. Tampoco tiene reembolso, y sus flags (`--forzar-rechazo`, `--forzar-error`) valen para todos los pagos.
- `PedidoId` lo genera un contador local por sesión: no protege contra reintentos del cliente (cada solicitud recibe un id nuevo) y podría repetirse entre nodos tras un failover.
- `ahora` se mide desde el arranque de cada proceso, así que no es comparable entre nodos.
- `ConfigRed.ttl_reserva_segundos` se lee pero los motores usan siempre la constante de 120 s.
- Con el pool bloqueante, un cobro colgado ocupa un worker durante todo el timeout.
- La API de analytics que pide el enunciado no figura en el plan de nadie.

---

## 4. Análisis Crítico, Errores y Correcciones de los Alumnos

- **¿Qué problemas o limitaciones tenía la propuesta inicial de la IA?**
  - **Mail previsto sin tener el dato.** La IA había dicho que el mail entraba como gancho en el primer paso. Al armar la firma notó que no hay de dónde sacar el `email_destino` (la solicitud del cliente no lo trae) y lo corrigió: el mail quedó fuera del primer paso.
  - **Explicación que mezclaba dos piezas.** Hablaba de "tu código nuevo" sin distinguir el gestor de pagos (que no conoce el motor) del orquestador (que sí lo llama). Las repreguntas del Prompt 6 mostraron la confusión y se aclaró con una tabla de responsabilidades.
  - **Riesgo subestimado en la idempotencia.** Al responder por qué el id de pedido se reiniciaría en cada nodo, la IA encontró que `nuevo_pedido()` se llama en cada solicitud: la idempotencia protege los reintentos internos pero no los del cliente. Derivó en proponer que el cliente mande su propio id.
  - **Dato incorrecto sobre las dependencias.** Dijo que había que confirmar `serde` con los profesores, pero `AGENTS.md` ya lo da por confirmado. Se corrigió en el archivo de decisiones.
  - **Errores en el código generado.** El primer test de configuración falló porque el INI de prueba no tenía la sección `[nodo_backend]` (error del test, no del código). Los dobles de prueba compartidos dieron `unused_imports` bajo `clippy -D warnings`.
  - **Decisiones tomadas sin consultar y marcadas para revisión.** Reutilizar `SolicitudPagoJson` (del protocolo) como entrada del gestor, que deja un nombre con `Json` dentro de la capa de compra; el `let _ = ...` en `liberar`, que descarta un error a propósito; y la opción `--sin-pagos`, que nadie pidió.
  - **Inconsistencia con el plan que no se resolvió.** El plan asume el actor con `mpsc` y menciona `oneshot`, pero `std` no tiene `oneshot` y el benchmark favoreció a `Mutex`. La IA lo señaló; la decisión del motor queda para el equipo.
- **¿Qué modificaciones o mejoras aplicó el grupo?**
  - **Decisiones propias del integrante:**
    - Frenó la planificación para entender primero el flujo servidor, sesión, motor y evento (Prompt 5).
    - Descartó el nombre "cliente de pagos" y eligió "gestor de pagos" (Prompt 7).
    - Cuestionó `ResultadoCompra` y `OrquestadorCompra` por parecerle duplicados de `ResultadoCobro` y `GestorPagos`. Eso obligó a explicar que son niveles distintos, y se mantuvieron (Prompt 8).
    - Aprobó `SolicitudCompra` como tipo propio y conservó `ConfirmacionFallida` tras preguntar si era un error de diseño. La respuesta (reservar antes de cobrar, timeout menor que el TTL, reembolso como compensación) quedó documentada (Prompt 9).
    - Dejó el mail para después y creó él mismo el archivo `orquestador_compra.rs` con el struct, sobre el que se escribió la lógica (Prompt 9).
    - Fijó el monto como constante provisoria, porque la consigna no habla de precios (Prompt 10).
    - Eligió 25 segundos para el timeout del cobro, aclarando que el TTL cubre la reserva entera y no solo el cobro (Prompt 10).
    - Autorizó cambios chicos en archivos del Integrante 3, con aviso posterior, y pidió que el archivo de decisiones no incluyera nada sobre las bibliotecas de sus compañeros (Prompt 10).
    - Recortó el alcance: pidió sacar los tests de configuración que había agregado la IA, para que los decida el compañero de red (Prompt 12).
    - Trabajó en commits chicos, uno por paso: contrato, solicitud y resultado, orquestador, gestor TCP y cableado de la sesión.
  - **Mejoras que surgieron al verificar y se aplicaron:**
    - El gestor TCP se contrastó contra el mock de pagos real, levantado en cuatro puertos con flags distintos (aprobado, repetido, rechazo, error, lento). Los resultados coincidieron con los de los tests contra el servidor falso.
    - Los dos tests de concurrencia del orquestador (8 compradores por los mismos asientos, con `MotorMutex` y con `MotorMpsc`) se corrieron 100 veces seguidas sin fallas.
    - Se verificó que el primer commit del gestor TCP compila por separado, en una copia aislada del repositorio, antes de proponer la división de commits.
    - Se corrigieron el INI de prueba y los imports sin usar de los dobles de prueba.
- **Validaciones del integrante**:
  - Valide que no haya deadlocks en el orquestador, esto no fue problema ya que por como se diseño la solucion los locks estan en el motor de reserva. En el orquestador se protege que los asientos sigan siendo de un pedido por el estado Reservado.
  - Decidi que el cobro esta por fuera del motor de reservas, ya que esta es una operacion lenta y estaria tomando locks por mucho tiempo.
  - Algunas cosas relacionadas a la WAL se dejaron sin tocarse hasta que esta se implemente
  - Se acordo con el equipo como trabajar con archivos que compartian dominio que excedia al mio
  - Ejecute cargo fmt, clippy y la suite completa localmente.

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada**: el cobro se orquesta en una capa nueva (`OrquestadorCompra`) entre la sesión y el motor, sin modificar el motor. El pago incierto retiene la reserva en lugar de liberarla, y el cobro sin confirmar se informa como un resultado propio. El monto es una constante provisoria y el timeout del cobro es de 25 s.
- **Queda pendiente** (se retoma en otra sesión):
  - gestor de mail y su llamada después de confirmar (falta decidir de dónde sale el correo),
  - análisis escrito del benchmark de `Mutex` y `Mpsc`, con la valoración de complejidad del código,
  - preparar el motor para el WAL (emitir un registro por cada cambio de estado y poder reconstruirse),
  - parametrizar el TTL de los motores (hoy es una constante), coordinando con el Integrante 3,
  - avisar al equipo de los cambios en `sesion_cliente.rs`, `config_red.rs` y `nodo_backend.rs`, y de los puntos del archivo de decisiones.
- **Commits de la sesión**: `180e674`, `f1b8eb4`, `ef11fc6`, `dd483c0` y `263c019`, más el merge con `main`.
- **Archivos creados/modificados**:
  - `src/compra/` (`mod.rs`, `gestor_pagos.rs`, `resultado_cobro.rs`, `solicitud_compra.rs`, `resultado_compra.rs`, `orquestador_compra.rs`, `gestor_pagos_tcp.rs`, `gestor_pagos_sin_cobro.rs`)
  - `src/lib.rs` y `src/constantes.rs` (constantes del timeout del cobro y del precio provisorio)
  - `src/red/sesion_cliente.rs`, `src/red/config_red.rs` y `src/bin/nodo_backend.rs` (archivos del Integrante 3, con cambios chicos)
  - `tests/test_compra_orquestador.rs`, `tests/test_gestor_pagos_tcp.rs`, `tests/test_sesion_compra.rs` y `tests/falsos/` (`mod.rs`, `gestor_pagos_falso.rs`, `procesador_falso.rs`)
  - `docs/prompts/06_orquestador_compra_y_gestor_pagos.md`
