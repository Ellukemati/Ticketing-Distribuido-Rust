//! Arranque del nodo con persistencia: recupera el estado del WAL y arma el motor que lo usa.

use crate::concurrencia::MotorDesacoplado;
use crate::constantes::TTL_RESERVA_MS_DEFAULT;
use crate::dominio::{Evento, MotorReserva, PedidoId};
use crate::persistencia::{
    GestorWal, MotorConWal, OperacionHuerfana, ReconstructorWal, ReplicadorWal,
};
use std::sync::Arc;

/// Motor de reservas con WAL, ya reconstruido con lo que había en disco.
///
/// Cada evento del catálogo parte de su estado recuperado (asientos vendidos y reservados,
/// tickets emitidos y cuáles ya entraron por un molinete); un evento sin registros en el WAL
/// arranca vacío. El motor devuelto escribe en el WAL cada operación antes de confirmarla.
pub struct MotorRecuperado {
    /// Motor de reservas listo para servir: un [`MotorDesacoplado`] envuelto en un [`MotorConWal`].
    pub motor: Arc<dyn MotorReserva>,
    /// Referencia concreta al [`MotorConWal`] para aplicar registros replicados en Followers.
    pub motor_wal: Arc<MotorConWal>,
    /// Mayor número de pedido que aparece en el WAL, para numerar los pedidos siguientes.
    pub ultimo_pedido: PedidoId,
    /// Reservas que quedaron en vuelo, sin venta ni cancelación, cuando cayó el nodo.
    pub huerfanas: Vec<OperacionHuerfana>,
    /// Cantidad de registros del WAL que se reprodujeron para reconstruir el estado.
    pub registros_aplicados: usize,
}

impl MotorRecuperado {
    /// Reconstruye el estado de cada evento de `eventos` desde `wal` y arma el motor con WAL local.
    pub fn desde_wal(wal: Arc<GestorWal>, eventos: Vec<Evento>) -> Result<Self, String> {
        Self::desde_wal_con_replicador(wal, eventos, None)
    }

    /// Reconstruye el estado de `eventos` desde `wal` y arma el motor con WAL y replicador opcional.
    ///
    /// Las reservas en vuelo **no se resuelven** contra el procesador de pagos: se vuelven a
    /// registrar en el motor y siguen retenidas hasta que venza su TTL, o hasta que se
    /// confirmen o se liberen.
    pub fn desde_wal_con_replicador(
        wal: Arc<GestorWal>,
        eventos: Vec<Evento>,
        replicador: Option<Arc<dyn ReplicadorWal>>,
    ) -> Result<Self, String> {
        Self::desde_wal_con_opciones(wal, eventos, replicador, TTL_RESERVA_MS_DEFAULT)
    }

    /// Igual que [`desde_wal_con_replicador`](Self::desde_wal_con_replicador), permitiendo
    /// configurar el TTL (en milisegundos) aplicado a las nuevas reservas.
    pub fn desde_wal_con_opciones(
        wal: Arc<GestorWal>,
        eventos: Vec<Evento>,
        replicador: Option<Arc<dyn ReplicadorWal>>,
        ttl_reserva_ms: u64,
    ) -> Result<Self, String> {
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

        let motor_en_memoria =
            Arc::new(MotorDesacoplado::desde_estados(estados).con_ttl_ms(ttl_reserva_ms));
        let motor_wal = Arc::new(match replicador {
            Some(rep) => MotorConWal::con_replicador(motor_en_memoria, wal, rep),
            None => MotorConWal::nuevo(motor_en_memoria, wal),
        });
        motor_wal
            .registrar_reservas_recuperadas(&huerfanas)
            .map_err(|error| format!("No se pudieron registrar las reservas en vuelo: {error}"))?;
        let motor: Arc<dyn MotorReserva> = Arc::clone(&motor_wal) as Arc<dyn MotorReserva>;

        Ok(Self {
            motor,
            motor_wal,
            ultimo_pedido,
            huerfanas,
            registros_aplicados,
        })
    }
}
