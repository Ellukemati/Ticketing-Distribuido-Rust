//! Contrato del gestor de pagos que usa el orquestador de compra.

use crate::compra::resultado_cobro::ResultadoCobro;
use crate::protocolo::solicitud_pago_json::SolicitudPagoJson;

/// Quien sabe cobrar: recibe un pedido de cobro y dice cómo terminó.
///
/// La implementación real habla por TCP con el procesador de pagos (en desarrollo,
/// `mock_pagos`). En los tests se usan implementaciones falsas que devuelven el
/// resultado que cada caso necesita, sin red.
///
/// Todos los fallos del intento (conexión rechazada, timeout, respuesta ilegible)
/// se informan como [`ResultadoCobro::Incierto`] en lugar de un error: para el
/// orquestador son el mismo caso, "no sé si cobró".
///
/// Debe ser `Send + Sync` porque varios hilos del servidor compran a la vez
/// compartiendo el mismo gestor. Un gestor no debe tomar ningún lock del motor de
/// reservas mientras espera al procesador.
pub trait GestorPagos: Send + Sync {
    /// Pide el cobro y espera el resultado.
    ///
    /// La `transaccion_id` de la solicitud tiene que ser la misma en cada reintento
    /// del mismo pedido: el procesador la usa para no cobrar dos veces.
    fn cobrar(&self, solicitud: &SolicitudPagoJson) -> ResultadoCobro;
}
