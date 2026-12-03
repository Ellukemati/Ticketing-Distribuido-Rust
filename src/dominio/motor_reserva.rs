//! Contrato y abstracción agnóstica para los motores de concurrencia de reservas.

use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;

/// Interfaz común que desacopla la sincronización interna del transporte de red y de los clientes.
///
/// Permite intercambiar libremente las implementaciones subyacentes
/// (`Mutex`, `RwLock` o un hilo dueño del estado con canales `mpsc`) sin alterar
/// la capa de sockets ni los protocolos.
///
/// La compra es en dos fases: [`reservar_asientos`](MotorReserva::reservar_asientos)
/// retiene los asientos a nombre de un pedido hasta que vence el TTL, y
/// [`confirmar_reserva`](MotorReserva::confirmar_reserva) los vende una vez cobrado el pago
/// (o [`liberar_reserva`](MotorReserva::liberar_reserva) los devuelve si el pago falla).
/// El tiempo (`ahora`, en milisegundos) lo pasa quien invoca, de modo que los
/// vencimientos pueden probarse sin esperar.
pub trait MotorReserva: Send + Sync {
    /// Lista los eventos del catálogo con su disponibilidad en el instante `ahora`.
    ///
    /// Devuelve un [`ResumenEvento`] por evento, ordenados por id. Cada resumen es una foto
    /// consistente de su evento, pero no hay simultaneidad entre eventos distintos: los
    /// motores lo resuelven de a un evento por vez, sin tomar nunca dos locks a la vez.
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva>;

    /// Propone `cantidad` asientos libres, idealmente contiguos, sin reservarlos.
    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva>;

    /// Reserva de forma atómica (todo o nada) los asientos para el `pedido`.
    ///
    /// Mientras la reserva del `pedido` sigue vigente, repetir la misma solicitud devuelve el
    /// mismo resultado sin extender su vencimiento.
    ///
    /// No informa quién compra ni cuánto paga; para eso está
    /// [`reservar_asientos_de_cliente`](MotorReserva::reservar_asientos_de_cliente).
    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva>;

    /// Igual que [`reservar_asientos`](MotorReserva::reservar_asientos), e informa el `cliente_id`
    /// que compra y el `monto` que se le cobra.
    ///
    /// Los motores que solo administran asientos no necesitan esos datos, así que por defecto
    /// los ignoran. Quien los guarda (el motor con WAL) los sobreescribe, para que una
    /// recuperación tras una caída sepa a quién y cuánto cobrar.
    fn reservar_asientos_de_cliente(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        _cliente_id: u32,
        _monto: u64,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.reservar_asientos(evento_id, asientos, pedido, ahora)
    }

    /// Confirma la compra del `pedido`, emite un ticket por asiento y cierra la reserva activa.
    ///
    /// Si el pedido no tiene una reserva activa (nunca existió, ya se confirmó o fue liberado),
    /// devuelve [`ErrorReserva::ReservaNoVigente`].
    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva>;

    /// Libera la reserva activa del `pedido`, por ejemplo si el pago fue rechazado.
    ///
    /// Si el pedido no tiene una reserva activa (ya fue liberado, ya se confirmó o nunca
    /// existió), no modifica asientos vendidos y devuelve `Ok(())`.
    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva>;

    /// Consulta sin mutar si un ticket existe y aún no fue utilizado en `evento_id`.
    ///
    /// Permite a capas de persistencia Write-Ahead validar el ticket antes de escribir y replicar
    /// en el WAL y recién después consumirlo en memoria.
    fn puede_ingresar(&self, _evento_id: u32, _ticket_id: &str) -> Result<bool, ErrorReserva> {
        Ok(true)
    }

    /// Valida un ticket en molinete y lo consume atómicamente evitando reingresos.
    ///
    /// Devuelve `false` si el ticket no existe, es de otro evento o ya se usó.
    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, ErrorReserva>;
}
