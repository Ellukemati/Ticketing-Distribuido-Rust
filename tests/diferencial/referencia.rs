//! La referencia: `EstadoEvento` usado directamente desde un solo hilo, sin sincronización.

use super::operacion::Operacion;
use super::respuesta::Respuesta;
use std::collections::HashMap;
use tp_besteffort::concurrencia::EstadoEvento;
use tp_besteffort::constantes::TTL_RESERVA_MS_DEFAULT;
use tp_besteffort::dominio::{ErrorReserva, Evento};

/// Oráculo del test diferencial: la respuesta correcta de cada operación sin concurrencia.
///
/// Aplica las reglas del catálogo que comparten los motores: un evento inexistente da
/// `EventoInexistente`, salvo al validar un ingreso, donde el ticket simplemente no entra.
pub struct Referencia {
    estados: HashMap<u32, EstadoEvento>,
}

impl Referencia {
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

    /// Aplica la operación y devuelve la respuesta esperada.
    pub fn aplicar(&mut self, operacion: &Operacion) -> Respuesta {
        match operacion {
            Operacion::Sugerir {
                evento,
                cantidad,
                ahora,
            } => Respuesta::Sugerencia(
                self.estado(*evento)
                    .and_then(|estado| estado.sugerir(*cantidad, *ahora)),
            ),
            Operacion::Reservar {
                evento,
                asientos,
                pedido,
                ahora,
            } => Respuesta::Reserva(self.estado(*evento).and_then(|estado| {
                estado.reservar(*pedido, asientos, *ahora, TTL_RESERVA_MS_DEFAULT)
            })),
            Operacion::Confirmar { evento, pedido } => Respuesta::Tickets(
                self.estado(*evento)
                    .and_then(|estado| estado.confirmar(*pedido)),
            ),
            Operacion::Liberar { evento, pedido } => Respuesta::Liberacion(
                self.estado(*evento)
                    .and_then(|estado| estado.liberar(*pedido)),
            ),
            Operacion::Validar { evento, ticket_id } => {
                Respuesta::Ingreso(Ok(match self.estados.get_mut(evento) {
                    Some(estado) => estado.validar_ingreso(ticket_id),
                    None => false,
                }))
            }
        }
    }
}
