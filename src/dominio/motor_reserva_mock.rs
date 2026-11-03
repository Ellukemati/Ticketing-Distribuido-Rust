//! Implementación mock de referencia en memoria para el contrato MotorReserva.

use crate::constantes::{
    EVENTO_DEFAULT_ASIENTOS_POR_FILA, EVENTO_DEFAULT_FILAS, EVENTO_DEFAULT_ID,
    EVENTO_DEFAULT_NOMBRE, TTL_RESERVA_MS_DEFAULT,
};
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::evento::Evento;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::ticket::Ticket;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

/// Mensaje devuelto si un lock quedó envenenado por el pánico de otro hilo.
const ERROR_LOCK_ENVENENADO: &str = "Estado interno del motor inconsistente (lock envenenado)";

/// Instante usado mientras el trait no recibe `ahora`: el mock reserva y confirma
/// en un mismo paso, por lo que ninguna reserva llega a vencer.
const AHORA_MOCK_MS: u64 = 0;

/// Motor de reserva de referencia thread-safe en memoria para pruebas y validaciones iniciales.
///
/// Orden de adquisición de locks: siempre `eventos` antes que `tickets_emitidos`
/// (`validar_ingreso` toma solo el segundo), por lo que no hay deadlock.
pub struct MotorReservaMock {
    eventos: Arc<RwLock<HashMap<u32, Evento>>>,
    tickets_emitidos: Arc<RwLock<HashMap<String, Ticket>>>,
    proximo_pedido: AtomicU64,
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
            proximo_pedido: AtomicU64::new(1),
        }
    }

    /// Agrega un evento al catálogo en memoria.
    pub fn agregar_evento(&self, evento: Evento) -> Result<(), String> {
        let mut guard = self
            .eventos
            .write()
            .map_err(|_| ERROR_LOCK_ENVENENADO.to_string())?;
        guard.insert(evento.id(), evento);
        Ok(())
    }
}

impl MotorReserva for MotorReservaMock {
    fn sugerir_asientos(&self, evento_id: u32, cantidad: usize) -> Result<Vec<u32>, String> {
        let guard = self
            .eventos
            .read()
            .map_err(|_| ERROR_LOCK_ENVENENADO.to_string())?;
        let evento = guard
            .get(&evento_id)
            .ok_or_else(|| format!("Evento #{} no encontrado", evento_id))?;
        evento
            .sugerir_asientos(cantidad, AHORA_MOCK_MS)
            .map(|sugerencia| sugerencia.asientos)
            .map_err(|error| error.to_string())
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        cliente_id: u32,
    ) -> Result<ResultadoReserva, String> {
        let mut guard = self
            .eventos
            .write()
            .map_err(|_| ERROR_LOCK_ENVENENADO.to_string())?;
        let evento = guard
            .get_mut(&evento_id)
            .ok_or_else(|| format!("Evento #{} no encontrado", evento_id))?;
        let mut tickets_guard = self
            .tickets_emitidos
            .write()
            .map_err(|_| ERROR_LOCK_ENVENENADO.to_string())?;

        let pedido = self.proximo_pedido.fetch_add(1, Ordering::Relaxed);
        let confirmados = evento
            .reservar(pedido, asientos, AHORA_MOCK_MS, TTL_RESERVA_MS_DEFAULT)
            .and_then(|_| evento.confirmar(pedido));
        let confirmados = match confirmados {
            Ok(ids) => ids,
            // Un índice roto no es un rechazo de negocio: se informa como error.
            Err(
                error @ (ErrorReserva::AsientoInconsistente(_)
                | ErrorReserva::PedidoInconsistente(_)),
            ) => return Err(error.to_string()),
            Err(error) => return Ok(ResultadoReserva::fallo(error.to_string())),
        };

        let mut tickets = Vec::with_capacity(confirmados.len());
        for id in confirmados {
            let ticket_id = format!("EV{}-S{}-CLI{}", evento_id, id, cliente_id);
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
        let mut guard = self
            .tickets_emitidos
            .write()
            .map_err(|_| ERROR_LOCK_ENVENENADO.to_string())?;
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
