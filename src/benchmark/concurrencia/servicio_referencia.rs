//! La referencia como línea base: `EstadoEvento` en un solo hilo, sin sincronización.

use super::servicio::Servicio;
use crate::concurrencia::estado_evento::EstadoEvento;
use crate::constantes::TTL_RESERVA_MS_DEFAULT;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::evento::Evento;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use std::collections::HashMap;

/// Los eventos de la corrida, sin ningún lock ni canal: es el techo de rendimiento.
///
/// Aplica las mismas reglas de catálogo que los motores: un evento inexistente da
/// `EventoInexistente`, salvo al validar un ingreso, donde el ticket simplemente no entra.
pub struct ServicioReferencia {
    estados: HashMap<u32, EstadoEvento>,
}

impl ServicioReferencia {
    /// Crea la referencia con `eventos`, uno por id.
    pub fn nuevo(eventos: Vec<Evento>) -> Self {
        let estados = eventos
            .into_iter()
            .map(|evento| (evento.id(), EstadoEvento::nuevo(evento)))
            .collect();
        Self { estados }
    }

    /// Estado del evento, o `EventoInexistente`.
    fn estado(&mut self, evento: u32) -> Result<&mut EstadoEvento, ErrorReserva> {
        self.estados
            .get_mut(&evento)
            .ok_or(ErrorReserva::EventoInexistente(evento))
    }
}

impl Servicio for ServicioReferencia {
    fn sugerir(
        &mut self,
        evento: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.estado(evento)?.sugerir(cantidad, ahora)
    }

    fn reservar(
        &mut self,
        evento: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.estado(evento)?
            .reservar(pedido, asientos, ahora, TTL_RESERVA_MS_DEFAULT)
    }

    fn confirmar(&mut self, evento: u32, pedido: PedidoId) -> Result<Vec<Ticket>, ErrorReserva> {
        self.estado(evento)?.confirmar(pedido)
    }

    fn liberar(&mut self, evento: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.estado(evento)?.liberar(pedido)
    }

    fn validar(&mut self, evento: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        Ok(match self.estados.get_mut(&evento) {
            Some(estado) => estado.validar_ingreso(ticket_id),
            None => false,
        })
    }
}
