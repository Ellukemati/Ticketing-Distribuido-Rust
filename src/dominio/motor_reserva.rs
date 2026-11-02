//! Contrato y abstracción agnóstica para los motores de concurrencia de reservas.

use crate::dominio::resultado_reserva::ResultadoReserva;

/// Interfaz común que desacopla la sincronización interna del transporte de red y de los clientes.
///
/// Permite intercambiar libremente las implementaciones subyacentes
/// (Mutex, Canales Tokio/MPSC, o Actores Actix) sin alterar la capa de sockets ni los protocolos.
pub trait MotorReserva: Send + Sync {
    /// Intenta sugerir `cantidad` asientos libres contiguos para un evento.
    fn sugerir_asientos(&self, evento_id: u32, cantidad: usize) -> Result<Vec<u32>, String>;

    /// Ejecuta la reserva atómica de los asientos especificados para un cliente.
    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        cliente_id: u32,
    ) -> Result<ResultadoReserva, String>;

    /// Valida un ticket en molinete y lo consume atómicamente evitando reingresos.
    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, String>;
}
