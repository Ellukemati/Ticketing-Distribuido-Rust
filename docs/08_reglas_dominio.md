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
- Es idempotente por pedido: repetir la misma solicitud mientras la reserva está
  vigente devuelve el mismo vencimiento, sin extenderlo.
- `confirmar` pasa los asientos del pedido a `Vendido`. El vencimiento es
  perezoso: se acepta aunque `vence` haya pasado, mientras los asientos sigan a
  nombre del pedido. Es idempotente.
- `liberar` devuelve los asientos a `Libre`. Es idempotente, pero no se puede
  liberar un pedido ya confirmado.
- Una reserva vencida se desaloja cuando otro pedido toma alguno de sus asientos
  (se libera el pedido completo) o al invocar `liberar_vencidos`. Después de
  eso el pedido original ya no puede confirmar.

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

## Decisiones abiertas

- **Fallback:** hoy es la opción B (primeros `N` libres). La alternativa es
  partir `N` en la menor cantidad de grupos contiguos.
- **Quién barre las reservas vencidas:** hoy ocurre al reservar. Queda por
  definir si además corre un barrido periódico, que anula la tolerancia del
  vencimiento perezoso al confirmar.
