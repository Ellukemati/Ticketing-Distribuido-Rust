//! Estructura de solicitud enviada al servicio Mock de Pagos.

use serde::{Deserialize, Serialize};

/// Carga de datos transmitida vía socket TCP para procesar un cobro o consultar su estado.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SolicitudPagoJson {
    /// Identificador único de transacción para control de idempotencia.
    pub transaccion_id: String,
    /// Identificador numérico del cliente que realiza la compra.
    pub cliente_id: u32,
    /// Identificador del evento asociado.
    pub evento_id: u32,
    /// Importe monetario a debitar en pesos/unidades.
    pub monto: u64,
    /// Si es `true`, solo consulta si la transacción ya fue registrada sin ejecutar un cobro nuevo.
    #[serde(default)]
    pub solo_consulta: bool,
}

impl SolicitudPagoJson {
    /// Construye una nueva solicitud de cobro.
    pub fn nuevo(
        transaccion_id: impl Into<String>,
        cliente_id: u32,
        evento_id: u32,
        monto: u64,
    ) -> Self {
        Self {
            transaccion_id: transaccion_id.into(),
            cliente_id,
            evento_id,
            monto,
            solo_consulta: false,
        }
    }

    /// Construye una solicitud de solo consulta de estado (usada en failover sobre huérfanas).
    pub fn consulta(
        transaccion_id: impl Into<String>,
        cliente_id: u32,
        evento_id: u32,
        monto: u64,
    ) -> Self {
        Self {
            transaccion_id: transaccion_id.into(),
            cliente_id,
            evento_id,
            monto,
            solo_consulta: true,
        }
    }
}
