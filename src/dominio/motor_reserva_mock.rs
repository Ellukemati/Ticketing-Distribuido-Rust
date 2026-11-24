//! Implementación mock de referencia en memoria para el contrato MotorReserva.

use crate::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE, TTL_RESERVA_MS_DEFAULT,
};
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::evento::Evento;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Motor de reserva de referencia thread-safe en memoria para pruebas y validaciones iniciales.
///
/// Orden de adquisición de locks: siempre `eventos` antes que `tickets_emitidos`
/// (`validar_ingreso` toma solo el segundo), por lo que no hay deadlock.
pub struct MotorReservaMock {
    eventos: Arc<RwLock<HashMap<u32, Evento>>>,
    tickets_emitidos: Arc<RwLock<HashMap<String, Ticket>>>,
}

impl Default for MotorReservaMock {
    fn default() -> Self {
        Self::nuevo()
    }
}

impl MotorReservaMock {
    /// Inicializa un motor de reserva con un evento precargado de prueba (ID 1, 10 filas x 20 asientos).
    pub fn nuevo() -> Self {
        let mut mapa = HashMap::new();
        // Las dimensiones por defecto son constantes válidas, por lo que no falla.
        if let Ok(evento) = Evento::nuevo(
            EVENTO_DEFAULT_ID,
            EVENTO_DEFAULT_NOMBRE,
            EVENTO_DEFAULT_FILAS,
            EVENTO_DEFAULT_ASIENTOS_POR_FILA,
        ) {
            mapa.insert(evento.id(), evento);
        }
        Self {
            eventos: Arc::new(RwLock::new(mapa)),
            tickets_emitidos: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Agrega un evento al catálogo en memoria.
    pub fn agregar_evento(&self, evento: Evento) -> Result<(), ErrorReserva> {
        let mut eventos = self.eventos.write()?;
        eventos.insert(evento.id(), evento);
        Ok(())
    }
}

impl MotorReserva for MotorReservaMock {
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        // Mismo orden de locks que `confirmar_reserva`: primero `eventos`, después los tickets.
        let eventos = self.eventos.read()?;
        let tickets = self.tickets_emitidos.read()?;
        let mut resumenes: Vec<ResumenEvento> = eventos
            .values()
            .map(|evento| {
                let ingresados = tickets
                    .values()
                    .filter(|t| t.evento_id == evento.id() && t.usado)
                    .count();
                evento.resumen(ahora, ingresados)
            })
            .collect();
        resumenes.sort_unstable_by_key(|resumen| resumen.evento_id);
        Ok(resumenes)
    }

    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        let eventos = self.eventos.read()?;
        eventos
            .get(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?
            .sugerir_asientos(cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        let mut eventos = self.eventos.write()?;
        let evento = eventos
            .get_mut(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?;

        let vence = evento.reservar(pedido, asientos, ahora, TTL_RESERVA_MS_DEFAULT)?;

        let mut asientos = asientos.to_vec();
        asientos.sort_unstable();
        Ok(ResultadoReserva {
            pedido,
            evento_id,
            asientos,
            vence,
        })
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        // Se toman ambos locks antes de modificar nada, siempre en el mismo orden.
        let mut eventos = self.eventos.write()?;
        let mut tickets_emitidos = self.tickets_emitidos.write()?;
        let evento = eventos
            .get_mut(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?;

        let asientos = evento.confirmar(pedido)?;

        // `or_insert` conserva el ticket ya emitido: reconfirmar no vuelve a poner `usado` en false.
        Ok(asientos
            .into_iter()
            .map(|asiento| {
                let ticket = Ticket::emitir(evento_id, asiento, pedido);
                tickets_emitidos
                    .entry(ticket.ticket_id.clone())
                    .or_insert(ticket)
                    .clone()
            })
            .collect())
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        let mut eventos = self.eventos.write()?;
        eventos
            .get_mut(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))?
            .liberar(pedido)
    }

    fn puede_ingresar(&self, evento_id: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        let tickets_emitidos = self.tickets_emitidos.read()?;
        Ok(tickets_emitidos
            .get(ticket_id)
            .is_some_and(|ticket| ticket.evento_id == evento_id && !ticket.usado))
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        _molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        let mut tickets_emitidos = self.tickets_emitidos.write()?;
        match tickets_emitidos.get_mut(ticket_id) {
            Some(ticket) if ticket.evento_id == evento_id && !ticket.usado => {
                ticket.usado = true;
                Ok(true)
            }
            _ => Ok(false),
        }
    }
}
