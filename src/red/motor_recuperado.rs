//! Arranque del nodo con persistencia: recupera el estado del WAL y arma el motor que lo usa.

use crate::concurrencia::MotorMutex;
use crate::dominio::{Evento, MotorReserva, PedidoId};
use crate::persistencia::{GestorWal, MotorConWal, OperacionHuerfana, ReconstructorWal};
use std::sync::Arc;

/// Motor de reservas con WAL, ya reconstruido con lo que había en disco.
///
/// Cada evento del catálogo parte de su estado recuperado (asientos vendidos y reservados,
/// tickets emitidos y cuáles ya entraron por un molinete); un evento sin registros en el WAL
/// arranca vacío. El motor devuelto escribe en el WAL cada operación antes de confirmarla.
pub struct MotorRecuperado {
    /// Motor de reservas listo para servir: un `MotorMutex` envuelto en un [`MotorConWal`].
    pub motor: Arc<dyn MotorReserva>,
    /// Mayor número de pedido que aparece en el WAL, para numerar los pedidos siguientes.
    pub ultimo_pedido: PedidoId,
    /// Reservas que quedaron en vuelo, sin venta ni cancelación, cuando cayó el nodo.
    pub huerfanas: Vec<OperacionHuerfana>,
    /// Cantidad de registros del WAL que se reprodujeron para reconstruir el estado.
    pub registros_aplicados: usize,
}

impl MotorRecuperado {
    /// Reconstruye el estado de cada evento de `eventos` desde `wal` y arma el motor con WAL.
    ///
    /// Las reservas en vuelo **no se resuelven** contra el procesador de pagos: se vuelven a
    /// registrar en el motor y siguen retenidas hasta que venza su TTL, o hasta que se
    /// confirmen o se liberen. Consultar un pago puede cobrarlo si nunca llegó a cobrarse,
    /// por lo que esa decisión se toma aparte.
    ///
    /// Falla, con un mensaje, si algún WAL no se puede leer o pertenece a otro evento.
    pub fn desde_wal(wal: Arc<GestorWal>, eventos: Vec<Evento>) -> Result<Self, String> {
        let mut estados = Vec::with_capacity(eventos.len());
        let mut ultimo_pedido: PedidoId = 0;
        let mut huerfanas = Vec::new();
        let mut registros_aplicados = 0;

        for evento in eventos {
            let evento_id = evento.id();
            let recuperado = ReconstructorWal::reconstruir_evento(&wal, evento)
                .map_err(|error| format!("No se pudo recuperar el evento #{evento_id}: {error}"))?;
            ultimo_pedido = ultimo_pedido.max(recuperado.ultimo_pedido_id);
            registros_aplicados += recuperado.registros_aplicados;
            huerfanas.extend(recuperado.operaciones_huerfanas);
            estados.push(recuperado.estado);
        }

        let motor_en_memoria = Arc::new(MotorMutex::desde_estados(estados));
        let motor = Arc::new(MotorConWal::nuevo(motor_en_memoria, wal));
        motor
            .registrar_reservas_recuperadas(&huerfanas)
            .map_err(|error| format!("No se pudieron registrar las reservas en vuelo: {error}"))?;

        Ok(Self {
            motor,
            ultimo_pedido,
            huerfanas,
            registros_aplicados,
        })
    }
}
