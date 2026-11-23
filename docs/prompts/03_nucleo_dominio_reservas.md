# Registro de Interacción con IA #03 - Núcleo de Dominio: Reserva en 2 Fases y Sugerir N

- **Fecha**: 2026-11-03
- **Integrante(s)**: Geronimo Fanti (Integrante 2)
- **Componente / Decisión**: Modelo de `Evento` / `Asiento` / `EstadoAsiento`, reserva en 2 fases con vencimiento, "Sugerir N" asientos contiguos y trait `MotorReserva` con errores propios.
- **Modelo / Herramienta utilizada**: Claude Code (Claude Sonnet 5.5)

> [!NOTE]
> prompts son los enviados, y las correcciones listadas son las que el
> las tiene que escribir el integrante con su propio criterio.

---

## 1. Contexto y Objetivo de la Consulta

El Integrante 2 es responsable del núcleo de concurrencia: la lógica de
`Evento` y `Asiento` con reserva en 2 fases y la búsqueda de asientos
contiguos para "Sugerir N". El repo ya traía un modelo preliminar en
`src/dominio/` con estados `ReservadoTemporal`, errores como `String` y campos
públicos. El objetivo de la sesión fue reemplazarlo por el modelo definido en
`CONTEXTO_INTEGRANTE_2.md` (estados `Libre`, `Reservado { pedido, vence }` y
`Vendido { pedido }`), con el tiempo como parámetro, errores propios y sin
`unwrap`, trabajando en pasos chicos con un commit por cada cambio
significativo.

Todavía no se programaron las variantes de concurrencia (`Mutex`, hilo dueño
con `mpsc`, `RwLock`) ni el benchmark. Esta sesión deja listo el dominio y el
contrato que esas variantes van a implementar.

---

## 2. Prompts Utilizados

### Prompt 1: Verificación de contexto

```text
Tienes el enunciado y el contexto de la parte que me toca a mi?
```

### Prompt 2: Lectura del código existente

```text
Bueno ademas de AGENTS.md quiero que leas
Para contigüidad y reserva: src/dominio/ (evento.rs, asiento.rs, estado_asiento.rs, motor_reserva.rs) y tests/test_dominio_reserva.rs.
Para las variantes de concurrencia: lo anterior más src/concurrencia/mod.rs.
Para el benchmark: src/benchmark/ y src/constantes.rs.
```

### Prompt 3: Pedido de plan (sin código)

```text
Quiero usar mi modelo de dominio (CONTEXTO_INTEGRANTE_2.md, "Decisiones de diseño")
en vez del de src/dominio/. Podés cambiar Evento, Asiento, EstadoAsiento y
ResultadoReserva. El trait MotorReserva cambialo lo mínimo (reserva en 2 fases,
`ahora`, errores propios), manteniendo nombres, y en un commit aparte; actualizá
MotorReservaMock para que compile.

Restricciones: solo std, sin unsafe ni unwrap, un tipo por archivo, documentado.
No toques protocolo, sockets ni red. Ignorá docs/06 (pide tokio y actix).
No programes aún las variantes de concurrencia ni el benchmark.

Por ahora entregá SOLO un plan, sin código: archivos a cambiar, casos de prueba
con resultado esperado, cambios en la firma del trait, y decisiones abiertas
(ej. fallback de "Sugerir N") con alternativas. Esperá mi OK.
```

### Prompt 4: Decisiones abiertas y arranque del commit 1

```text
D1: B. D2: perezoso (acepto si el asiento sigue a nombre del pedido). D3: opción 1.
D4: 120000 ms (coincide con config.ini). D5-D11: de acuerdo.
Antes del commit 1, explicame cómo se genera el ticket_id y dónde se guarda.
Dejá fuera lo que no necesiten los tests. Empezá por el commit 1.
```

### Prompt 5: Revisión del "todo o nada" en `reservar`

```text
Antes del commit 1.
En Evento::reservar, no se puede dar el caso de que se viole el principio de "todo o nada"?. Tal vez se podria validar todo primero y liberar despues. Si se hace esto entiendo que habria que agregar un test.

Por otro lado quiero propagar errores con el operador '?'. Saca la validacion de reservar a una funcion que devuelve Result, y en confirmar/liberar_pedido/transicionar no ignores en silencio un indice inconsistente.

Me parece bien la idea de partir el commit en 2, uno para src y otro para los tests
```

### Prompt 6: Commit 2, "Sugerir N"

```text
Bueno continuemos. Del plan original nos quedamos por el commit 2 ("Sugerir N" con tipo de resultado, opción B: si no hay N contiguos devuelve los primeros N libres etiquetados como no contiguos)
```

### Prompt 7: Eliminar el tope inventado

```text
Sacá el tope MAX_ASIENTOS_POR_PEDIDO: es un dato que inventaste, podrias usar Vec::with_capacity(n.min(total de asientos))
para evitar el panic. Si quedan CantidadInvalida solo para n == 0, ajustá S9 y la
documentación.
```

### Prompt 8: Commit 3 y ajuste

```text
bueno. Pasemos al commit 3
```

```text
Bien, cerremos el commit 3 con un ajuste: reemplazá los map_err repetidos por un
impl<T> From<PoisonError<T>> for ErrorReserva y usá `?`. Documentá en docs/08 que
`ahora` lo provee el servidor y puede llegar desordenado entre hilos. Partí el commit
en dos: código + docs, y tests aparte.

Antes de las variantes, proponeme UN test de concurrencia con thread::scope escrito
contra el trait (no contra el mock), así lo reuso en cada variante. Casos: muchos
hilos pidiendo los mismos asientos, cero asientos asignados dos veces, vendidos <=
capacidad, y confirmar repetido sin reingreso. Listá los casos y esperá mi OK.
Después, las alternativas de diseño de las variantes.
```

---

## 3. Resumen de la Respuesta / Propuesta de la IA

1. **Lectura del código existente**: la IA señaló, antes de tocar nada, que el
   modelo preliminar no coincidía con las decisiones del integrante (estados,
   errores `String`, campos públicos, fallback sin etiquetar, recorrido
   O(filas × total) en la búsqueda) y que el benchmark no medía CPU ni memoria.
2. **Plan**: propuso archivos a cambiar, casos de prueba con resultado esperado,
   firma del trait y once decisiones abiertas con alternativas. Las que
   bloqueaban el arranque (fallback de "Sugerir N", vencimiento al confirmar,
   qué pasa con `cliente_id` y `Ticket`, valor del TTL) las dejó para que las
   decida el integrante.
3. **Commit 1, modelo y reserva en 2 fases**: `EstadoAsiento` con tres estados,
   `Evento` con `reservar`, `confirmar`, `liberar` y `liberar_vencidos`, índice
   interno pedido → asientos, vencimiento perezoso y `ErrorReserva`.
4. **Commit 2, "Sugerir N"**: `Sugerencia` con `TipoSugerencia`
   (`Contigua` o `NoContigua`) y búsqueda de rachas en un solo recorrido.
5. **Commit 3, contrato**: trait `MotorReserva` con `ahora`, `pedido`,
   `confirmar_reserva` y `liberar_reserva`, `ResultadoReserva` reducido a una
   reserva aceptada, `Ticket` con `pedido_id` e id determinista
   `EV{evento}-S{asiento}-P{pedido}`, y `MotorReservaMock` adaptado.
6. **Documentación**: `docs/08_reglas_dominio.md` con las reglas de estados,
   contigüidad, interfaz del trait y orden del `ahora`.

---

## 4. Análisis Crítico, Errores Detectados y Correcciones del Equipo

- **¿Qué problemas o limitaciones tenía la propuesta inicial de la IA?**
  - `Evento::reservar` rompía el "todo o nada": cuando el pedido tenía una
    reserva propia vencida, la liberaba antes de validar la disponibilidad. Si
    la validación fallaba después, el evento ya había cambiado y el pedido
    perdía una reserva que todavía podía confirmar.
  - Las funciones internas ignoraban en silencio un índice inconsistente (un
    pedido que apuntaba a un asiento inexistente o `Libre`) y devolvían
    resultados que parecían normales.
  - La IA introdujo `MAX_ASIENTOS_POR_PEDIDO = 10`, un dato de negocio sin
    ninguna fuente que lo respaldara, para evitar un pánico en
    `Vec::with_capacity(n)`. Lo había marcado como provisorio, pero igual era
    un dato inventado.
  - El `map_err(|_| ErrorReserva::LockEnvenenado)` se repetía siete veces en el
    mock.
- **¿Qué modificaciones o mejoras aplicó el grupo?**
  - Se separó la validación de la aplicación: `validar_reserva` recibe `&self`
    y no puede mutar, y recién después se libera, se desaloja y se transiciona.
    Se agregaron los tests R11 y R12 para el caso y para el desalojo de otros
    pedidos.
  - Los errores se propagan con `?`. Un índice roto es un error propio
    (`AsientoInconsistente` o `PedidoInconsistente`) y no un rechazo de
    negocio. `liberar_pedido` quita el pedido del índice recién cuando liberó
    todos sus asientos.
  - Se eliminó el tope y se evita el pánico con `n.min(total de asientos)`.
    `CantidadInvalida` quedó solo para `n == 0`, y un `n` mayor que los libres
    termina en `SinDisponibilidad`.
  - Se reemplazaron los `map_err` por un `impl<T> From<PoisonError<T>> for
    ErrorReserva` y se usa `?`.
  - Decisiones propias del integrante: fallback de "Sugerir N" como los
    primeros N libres etiquetados (D1=B), vencimiento perezoso al confirmar
    (D2), `Ticket` con `pedido_id` (D3), TTL de 120 000 ms (D4), ignorar
    `docs/06` por pedir `tokio` y `actix`, dejar fuera lo que no necesiten los
    tests, y partir los commits en código, tests y documentación.
- **Validaciones del integrante**:
  - Se reviso con bastante atencion la estructura del struct Evento
  - Corri cargo test a medida que se iban implementando nuevos tests
  - Se evaluaron decisiones de concurrencia, como que Evento no tenga locks, ya que esa exclusion mutua la aporta quien utilice este Evento
  - Tambien verifique el codigo generado con clippy y fmt

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada**: núcleo de dominio sin locks (`Evento` con `&mut self`),
  que la sincronización aporta quien lo envuelva. Reserva en 2 fases con
  vencimiento perezoso, errores propios y un contrato `MotorReserva` común
  para las variantes. Quedan pendientes: el test de concurrencia reutilizable,
  las variantes de sincronización y el benchmark.
- **Archivos creados/modificados**:
  - `src/dominio/estado_asiento.rs`, `asiento.rs`, `evento.rs`
  - `src/dominio/error_reserva.rs`, `sugerencia.rs`, `tipo_sugerencia.rs`
  - `src/dominio/resultado_reserva.rs`, `ticket.rs`
  - `src/dominio/motor_reserva.rs`, `motor_reserva_mock.rs`, `mod.rs`
  - `src/constantes.rs`
  - `tests/test_dominio_evento_reserva.rs`, `test_dominio_sugerir.rs`,
    `test_motor_reserva_mock.rs`
  - `tests/test_dominio_reserva.rs`, `test_mocks_y_configuraciones.rs`
    (adaptados a la API nueva)
  - `docs/08_reglas_dominio.md`
