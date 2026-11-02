//! Implementación mock de referencia en memoria para el contrato MotorReserva.

use crate::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE,
};
use crate::dominio::estado_asiento::EstadoAsiento;
use crate::dominio::evento::Evento;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::ticket::Ticket;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Motor de reserva de referencia thread-safe en memoria para pruebas y validaciones iniciales.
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
        mapa.insert(
            EVENTO_DEFAULT_ID,
            Evento::nuevo(
                EVENTO_DEFAULT_ID,
                EVENTO_DEFAULT_NOMBRE,
                EVENTO_DEFAULT_FILAS,
                EVENTO_DEFAULT_ASIENTOS_POR_FILA,
            ),
        );
        Self {
            eventos: Arc::new(RwLock::new(mapa)),
            tickets_emitidos: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Agrega un evento al catálogo en memoria.
    pub fn agregar_evento(&self, evento: Evento) {
        let mut guard = self.eventos.write().unwrap();
        guard.insert(evento.id, evento);
    }
}

impl MotorReserva for MotorReservaMock {
    fn sugerir_asientos(&self, evento_id: u32, cantidad: usize) -> Result<Vec<u32>, String> {
        let guard = self.eventos.read().unwrap();
        let evento = guard
            .get(&evento_id)
            .ok_or_else(|| format!("Evento #{} no encontrado", evento_id))?;
        evento
            .sugerir_asientos_contiguos(cantidad)
            .ok_or_else(|| format!("No hay {} asientos disponibles", cantidad))
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        cliente_id: u32,
    ) -> Result<ResultadoReserva, String> {
        let mut guard = self.eventos.write().unwrap();
        let evento = guard
            .get_mut(&evento_id)
            .ok_or_else(|| format!("Evento #{} no encontrado", evento_id))?;

        for &id in asientos {
            let pos = (id as usize).checked_sub(1).ok_or("Asiento inválido")?;
            if let Some(a) = evento.asientos.get(pos) {
                if !a.esta_libre() {
                    return Ok(ResultadoReserva::fallo(format!(
                        "El asiento #{} ya fue ocupado",
                        id
                    )));
                }
            } else {
                return Ok(ResultadoReserva::fallo(format!(
                    "Asiento #{} fuera de rango",
                    id
                )));
            }
        }

        let mut tickets = Vec::with_capacity(asientos.len());
        let mut tickets_guard = self.tickets_emitidos.write().unwrap();

        for &id in asientos {
            let pos = (id as usize) - 1;
            let ticket_id = format!("EV{}-S{}-CLI{}", evento_id, id, cliente_id);
            evento.asientos[pos].estado = EstadoAsiento::Vendido {
                ticket_id: ticket_id.clone(),
            };

            let ticket = Ticket::nuevo(ticket_id.clone(), evento_id, id, cliente_id);
            tickets_guard.insert(ticket_id, ticket.clone());
            tickets.push(ticket);
        }

        let tx_id = format!("TX-{}-CLI{}", evento_id, cliente_id);
        Ok(ResultadoReserva::exitoso(tx_id, tickets))
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        _molinete_id: u32,
    ) -> Result<bool, String> {
        let mut guard = self.tickets_emitidos.write().unwrap();
        if let Some(ticket) = guard.get_mut(ticket_id) {
            if ticket.evento_id != evento_id {
                return Ok(false);
            }
            if ticket.usado {
                return Ok(false);
            }
            ticket.usado = true;
            Ok(true)
        } else {
            Ok(false)
        }
    }
}
