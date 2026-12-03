//! Motor de reservas con memoria compartida: un `Mutex` por evento.
//!
//! Diseño en `docs/diseno/05_diseno_variantes_concurrencia.md`, sección 4.1.

use crate::concurrencia::estado_evento::EstadoEvento;
use crate::constantes::TTL_RESERVA_MS_DEFAULT;
use crate::dominio::error_reserva::ErrorReserva;
use crate::dominio::evento::Evento;
use crate::dominio::motor_reserva::MotorReserva;
use crate::dominio::resultado_reserva::ResultadoReserva;
use crate::dominio::resumen_evento::ResumenEvento;
use crate::dominio::sugerencia::Sugerencia;
use crate::dominio::ticket::Ticket;
use crate::dominio::PedidoId;
use std::collections::HashMap;
use std::sync::Mutex;

/// Motor de reservas donde cada evento está protegido por su propio [`Mutex`].
///
/// El catálogo de eventos se fija al construirlo, así que se consulta sin lock. Eventos
/// distintos no comparten ningún lock, y operaciones sobre un mismo evento se serializan.
///
/// **Sin deadlock:** cada operación toma exactamente un lock (el de su evento) y lo suelta
/// antes de devolver; nunca se pide un segundo lock con uno tomado, por lo que no hay
/// "mantener y esperar" ni espera circular.
pub struct MotorMutex {
    eventos: HashMap<u32, Mutex<EstadoEvento>>,
    ttl_reserva_ms: u64,
}

impl MotorMutex {
    /// Crea un motor con `eventos`, todos sin asientos vendidos ni tickets emitidos.
    ///
    /// Si dos eventos tienen el mismo id, queda el último.
    pub fn nuevo(eventos: Vec<Evento>) -> Self {
        Self::desde_estados(eventos.into_iter().map(EstadoEvento::nuevo).collect())
    }

    /// Crea un motor con `estados` ya construidos, por ejemplo recuperados de un WAL.
    ///
    /// Conservan sus asientos reservados y vendidos, sus tickets emitidos y cuáles de ellos
    /// ya se usaron en un molinete. Si dos estados tienen el mismo id, queda el último.
    pub fn desde_estados(estados: Vec<EstadoEvento>) -> Self {
        let eventos = estados
            .into_iter()
            .map(|estado| (estado.evento().id(), Mutex::new(estado)))
            .collect();
        Self {
            eventos,
            ttl_reserva_ms: TTL_RESERVA_MS_DEFAULT,
        }
    }

    /// Configura el TTL (en milisegundos) aplicado a las nuevas reservas temporales.
    pub fn con_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.ttl_reserva_ms = ttl_ms;
        self
    }

    /// Estado protegido del evento, o `EventoInexistente` si no está en el catálogo.
    fn estado(&self, evento_id: u32) -> Result<&Mutex<EstadoEvento>, ErrorReserva> {
        self.eventos
            .get(&evento_id)
            .ok_or(ErrorReserva::EventoInexistente(evento_id))
    }
}

impl MotorReserva for MotorMutex {
    /// Recorre el catálogo tomando el lock de un evento por vez y soltándolo antes de pasar
    /// al siguiente, así que mantiene la regla de un solo lock por operación.
    ///
    /// Mientras se resume un evento sus ventas esperan: el recorrido es proporcional solo a las
    /// reservas temporales activas del evento, no a la cantidad de asientos ni de ventas confirmadas.
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        let mut resumenes = Vec::with_capacity(self.eventos.len());
        for estado in self.eventos.values() {
            resumenes.push(estado.lock()?.resumen(ahora));
        }
        resumenes.sort_unstable_by_key(|resumen| resumen.evento_id);
        Ok(resumenes)
    }

    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.estado(evento_id)?.lock()?.sugerir(cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.estado(evento_id)?
            .lock()?
            .reservar(pedido, asientos, ahora, self.ttl_reserva_ms)
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        self.estado(evento_id)?.lock()?.confirmar(pedido)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.estado(evento_id)?.lock()?.liberar(pedido)
    }

    /// Consulta sin consumir si el ticket existe y está libre en `evento_id`.
    fn puede_ingresar(&self, evento_id: u32, ticket_id: &str) -> Result<bool, ErrorReserva> {
        match self.eventos.get(&evento_id) {
            Some(estado) => Ok(estado.lock()?.puede_ingresar(ticket_id)),
            None => Ok(false),
        }
    }

    /// Un evento inexistente devuelve `Ok(false)`, igual que un ticket que no existe.
    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        _molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        match self.eventos.get(&evento_id) {
            Some(estado) => Ok(estado.lock()?.validar_ingreso(ticket_id)),
            None => Ok(false),
        }
    }
}
