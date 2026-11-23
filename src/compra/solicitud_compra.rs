//! Datos que el orquestador necesita para llevar adelante una compra.

use crate::dominio::PedidoId;

/// Pedido de compra de asientos de un cliente, ya listo para reservar y cobrar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SolicitudCompra {
    /// Pedido de la compra. Lo asigna quien invoca al orquestador y no cambia entre reintentos.
    pub pedido: PedidoId,
    /// Evento al que pertenecen los asientos.
    pub evento_id: u32,
    /// Asientos que se quieren comprar.
    pub asientos: Vec<u32>,
    /// Cliente al que se le cobra.
    pub cliente_id: u32,
    /// Importe total a cobrar.
    pub monto: u64,
    /// Correo al que se envían las entradas si la compra se confirma.
    ///
    /// Si falta, la compra se hace igual pero no se envía ningún mail.
    pub email: Option<String>,
}

impl SolicitudCompra {
    /// Construye una solicitud de compra, sin email.
    pub fn nuevo(
        pedido: PedidoId,
        evento_id: u32,
        asientos: Vec<u32>,
        cliente_id: u32,
        monto: u64,
    ) -> Self {
        Self {
            pedido,
            evento_id,
            asientos,
            cliente_id,
            monto,
            email: None,
        }
    }

    /// Indica el correo al que se enviarán las entradas.
    pub fn con_email(mut self, email: impl Into<String>) -> Self {
        self.email = Some(email.into());
        self
    }

    /// Identificador de la transacción de cobro (`TX-{evento}-P{pedido}`).
    ///
    /// Se deriva del pedido, así que es el mismo en cada reintento: el procesador de
    /// pagos lo usa para no cobrar dos veces el mismo pedido.
    pub fn transaccion_id(&self) -> String {
        format!("TX-{}-P{}", self.evento_id, self.pedido)
    }
}
