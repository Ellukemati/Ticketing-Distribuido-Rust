//! Motor espía: delega en un motor real y anota el `ahora` que recibe cada operación.

use std::sync::{Arc, Mutex};
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{
    ErrorReserva, Evento, MotorReserva, PedidoId, ResultadoReserva, ResumenEvento, Sugerencia,
    Ticket,
};

/// Motor que funciona como un [`MotorMutex`] y recuerda el `ahora` de cada llamada que lo recibe.
pub struct MotorEspia {
    motor: MotorMutex,
    instantes: Mutex<Vec<u64>>,
}

impl MotorEspia {
    /// Crea un motor espía con un solo evento.
    pub fn con_evento(evento: Evento) -> Arc<Self> {
        Arc::new(Self {
            motor: MotorMutex::nuevo(vec![evento]),
            instantes: Mutex::new(Vec::new()),
        })
    }

    /// Los `ahora` recibidos hasta ahora, en orden de llegada.
    pub fn instantes(&self) -> Vec<u64> {
        self.instantes.lock().expect("lock del espía").clone()
    }

    fn anotar(&self, ahora: u64) {
        self.instantes.lock().expect("lock del espía").push(ahora);
    }
}

impl MotorReserva for MotorEspia {
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        self.anotar(ahora);
        self.motor.listar_eventos(ahora)
    }

    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.anotar(ahora);
        self.motor.sugerir_asientos(evento_id, cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.anotar(ahora);
        self.motor
            .reservar_asientos(evento_id, asientos, pedido, ahora)
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        self.motor.confirmar_reserva(evento_id, pedido)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.motor.liberar_reserva(evento_id, pedido)
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        self.motor
            .validar_ingreso(evento_id, ticket_id, molinete_id)
    }
}
