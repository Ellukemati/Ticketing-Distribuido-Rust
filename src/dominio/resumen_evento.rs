//! Resumen de la disponibilidad de un evento en un instante.

use serde::{Deserialize, Serialize};

/// Estado de un evento: su nombre, cuántos asientos hay en cada estado y cuántos ya ingresaron.
///
/// Es una foto de un único evento tomada de forma consistente (con su lock o desde su hilo
/// dueño): `libres + reservados + vendidos == total`. Entre dos resúmenes de eventos
/// distintos no hay ninguna garantía de simultaneidad.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumenEvento {
    /// Identificador del evento.
    pub evento_id: u32,
    /// Nombre descriptivo del evento.
    pub nombre: String,
    /// Cantidad total de asientos del recinto.
    pub total: usize,
    /// Asientos que se pueden sugerir o reservar: libres o con reserva vencida.
    pub libres: usize,
    /// Asientos retenidos por una reserva todavía vigente.
    pub reservados: usize,
    /// Asientos vendidos.
    pub vendidos: usize,
    /// Entradas vendidas que ya entraron al estadio por un molinete.
    pub ingresados: usize,
    /// Precio unitario de cada asiento del evento.
    pub precio_asiento: u64,
}
