# Reglas del dominio: reservas y "Sugerir N"

Reglas implementadas en `src/dominio/` (Integrante 2). Sirven de especificación
para los tests y para acordar la interfaz con el resto del equipo.

## Estados de un asiento

| Estado | Significado |
| :--- | :--- |
| `Libre` | Disponible para sugerir o reservar. |
| `Reservado { pedido, vence }` | Retenido a nombre de un pedido hasta el instante `vence` (ms). |
| `Vendido { pedido }` | Comprado. Es un estado terminal. |

Transiciones válidas: `Libre` → `Reservado` → `Vendido`, y `Reservado` → `Libre`
(liberación o vencimiento).

El tiempo entra siempre como parámetro (`ahora`, en milisegundos). Una reserva
está vencida si `vence <= ahora`, y un asiento con reserva vencida cuenta como
libre.

## Reserva en dos fases

- `reservar` valida todo antes de modificar nada: o se reservan todos los
  asientos pedidos o no se cambia ninguno.
- Mientras la reserva del `pedido` está vigente, repetir la misma solicitud
  devuelve el mismo vencimiento, sin extenderlo.
- `confirmar` pasa los asientos del pedido a `Vendido` y **elimina el pedido del
  índice de reservas activas** (no se guarda el historial de pedidos vendidos).
  El vencimiento es perezoso: se acepta aunque `vence` haya pasado, mientras los
  asientos sigan a nombre del pedido. Intentar confirmar de nuevo un pedido ya
  cerrado falla con `ReservaNoVigente`.
- `liberar` devuelve a `Libre` los asientos de una reserva activa y la quita del
  índice. Si el pedido no tiene una reserva activa (nunca existió, ya se liberó
  o ya se confirmó), devuelve `Ok(())` sin efecto y **nunca modifica asientos
  vendidos**.
- Una reserva vencida se desaloja cuando otro pedido toma alguno de sus asientos
  (se libera el pedido completo) o al invocar `liberar_vencidos`. Después de
  eso el pedido original ya no puede confirmar.
- **No se barren reservas vencidas en segundo plano** para acotar memoria:
  conservarlas hasta un desalojo preserva la tolerancia del vencimiento perezoso
  al confirmar (margen de `120 s` de TTL frente a `25 s` de timeout de cobro).
  Solo permanecen sin cerrar los pagos inciertos o las caídas, de modo que el
  índice `reservas_activas` queda acotado a las operaciones en vuelo.

## "Sugerir N" asientos

La sugerencia no reserva nada. Entre sugerir y reservar otro pedido puede
quedarse con alguno de los asientos, y en ese caso `reservar` falla y el
cliente vuelve a pedir una sugerencia.

Reglas, en orden:

1. **Cantidad válida:** `N` debe ser al menos 1. Si es 0, el error es
   `CantidadInvalida`. No hay un tope por pedido: un `N` mayor que los asientos
   libres termina en `SinDisponibilidad`.
2. **Contiguos:** `N` asientos libres en columnas consecutivas de la misma fila.
   Si hay varias opciones se elige la de menor fila y, dentro de ella, la de
   menor columna. El último asiento de una fila y el primero de la siguiente no
   son contiguos. El resultado se etiqueta `Contigua`.
3. **Fallback:** si no hay una racha de `N`, se devuelven los primeros `N`
   asientos libres del recinto en orden de id, etiquetados `NoContigua`. Pueden
   estar separados o en filas distintas.
4. **Sin disponibilidad:** si hay menos de `N` asientos libres en total, el
   error es `SinDisponibilidad`.

### Ejemplo

En una grilla de 2 filas por 4 columnas (ids 1 a 4 en la fila 1 y 5 a 8 en la
fila 2) con los asientos 1, 2, 3, 6, 7 y 8 ocupados, quedan libres el 4 y el 5.
Pedir 2 asientos devuelve `[4, 5]` como `NoContigua`, porque están en filas
distintas.

## Interfaz `MotorReserva`

Contrato que comparten todas las variantes de sincronización. Todos los
métodos reciben `&self` y devuelven `Result<_, ErrorReserva>`.

| Método | Qué hace |
| :--- | :--- |
| `listar_eventos(ahora)` | Lista los eventos del catálogo con su disponibilidad. Devuelve un `ResumenEvento` por evento, ordenados por id. |
| `sugerir_asientos(evento, cantidad, ahora)` | Propone asientos sin reservar. Devuelve `Sugerencia`. |
| `reservar_asientos(evento, asientos, pedido, ahora)` | Reserva todo o nada. Repetir con la reserva vigente devuelve el mismo vencimiento. |
| `reservar_asientos_de_cliente(evento, asientos, pedido, cliente, monto, ahora)` | Igual que `reservar_asientos`, e informa quién compra y cuánto paga. Los motores sin WAL lo ignoran (método con implementación por defecto); el motor con WAL lo escribe en la reserva. |
| `confirmar_reserva(evento, pedido)` | Vende los asientos, emite un ticket por asiento y cierra la reserva activa. Falla con `ReservaNoVigente` si ya se cerró o no existe. |
| `liberar_reserva(evento, pedido)` | Devuelve a `Libre` los asientos de una reserva activa. Si el pedido no está activo (incluso si ya se confirmó), devuelve `Ok(())` sin alterar asientos vendidos. |
| `validar_ingreso(evento, ticket, molinete)` | Consume el ticket. Devuelve `false` si no existe, es de otro evento o ya se usó. |

- **Cliente y monto en el WAL:** la reserva temporal del WAL lleva `cliente_id` y `monto`;
  la venta se correlaciona con ella por `transaccion_id`. Tras una caída, las reservas en
  vuelo conservan a quién y cuánto cobrar, y el resolutor de huérfanas cobra ese monto
  (los registros anteriores a este campo lo traen en cero y se cobran por precio por asiento).
- **Ingresos:** el `ResumenEvento` incluye `ingresados`, las entradas ya usadas en un
  molinete. Es un contador dentro del estado del evento, así que sube en la misma
  operación que marca el ticket como usado y nunca se desajusta de los tickets.
- **Cartelera:** `listar_eventos` resume cada evento por separado (libres,
  reservados y vendidos suman el total) pero no es una foto simultánea de todo
  el catálogo. Los motores recorren los eventos de a uno, sin tomar nunca dos
  locks a la vez, así que listar no agrega ninguna espera circular. Una reserva
  vencida cuenta como libre, igual que al sugerir. El costo de contar reservas
  vigentes es proporcional únicamente a las reservas activas
  ($O(|\text{reservas\_activas}|)$), independiente de la cantidad de asientos y
  del historial de ventas confirmadas.
- **Pedido:** `PedidoId` es un `u64` que asigna quien invoca al motor (el
  servidor) de forma monotónica creciente. Identifica a la reserva mientras está
  en vuelo; una vez confirmada o liberada se elimina de `reservas_activas`.
- **Tiempo:** `ahora` es un instante en milisegundos que provee el servidor; el
  motor nunca lee el reloj. El TTL de las reservas es `TTL_RESERVA_MS_DEFAULT`
  (120 000 ms). El servidor lo mide en milisegundos desde la época Unix, un
  origen común a todos los nodos que sigue valiendo tras un reinicio: el WAL
  guarda `vence` con ese origen, y un reloj relativo al arranque haría que las
  reservas recuperadas parecieran vigentes de más. Es el reloj de pared, así que
  puede saltar si el sistema ajusta la hora.
- **Confirmar no recibe `ahora`:** el vencimiento es perezoso, así que alcanza
  con que los asientos sigan a nombre del pedido.

### Orden del `ahora`

El servidor toma `ahora` antes de invocar al motor y lo hace desde varios hilos,
así que dos llamadas pueden llegar al motor con `ahora` desordenado: el hilo A
mide `t1`, el hilo B mide `t2 > t1`, pero B toma primero el lock del evento. El
motor no exige que `ahora` sea creciente ni lo corrige.

- **Qué se mantiene:** nunca se asigna un asiento a dos pedidos ni se vende más
  de la capacidad. Esas garantías salen del estado de los asientos (`Vendido`
  es terminal y un asiento ocupado se rechaza), no del reloj.
- **Qué depende de `ahora`:** solo si una reserva se considera vencida
  (`vence <= ahora`). Con un `ahora` atrasado una reserva puede verse vigente un
  poco más de lo debido, y con uno adelantado puede desalojarse un poco antes.
  El error está acotado por la demora entre que el servidor mide el tiempo y
  que el motor toma el lock.
- **Reserva más corta que el TTL:** como `vence` se calcula con el `ahora` de
  quien reserva, la reserva dura realmente el TTL menos esa demora.
- **Qué no se garantiza:** que dos llamadas concurrentes se ordenen por `ahora`.
  Si hiciera falta, una opción es que el evento recuerde el mayor `ahora` visto
  y use ese valor como piso; hoy no está implementado.

### Tickets

El `ticket_id` se deriva de `(evento, asiento, pedido)` con el formato
`EV{evento}-S{asiento}-P{pedido}`. Al cerrarse la reserva con `confirmar`, se
emite exactamente un ticket por asiento vendido y cada ticket solo puede usarse
una vez en los molinetes.

## Decisiones abiertas

- **Fallback:** hoy es la opción B (primeros `N` libres). La alternativa es
  partir `N` en la menor cantidad de grupos contiguos.
- **Quién barre las reservas vencidas:** hoy ocurre de forma perezosa al
  reservar. Queda documentado que un barrido periódico en segundo plano
  anularía la tolerancia del vencimiento perezoso al confirmar.
