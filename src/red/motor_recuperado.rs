//! Arranque del nodo con persistencia: recupera el estado del WAL y arma el motor que lo usa.

use crate::concurrencia::MotorDesacoplado;
use crate::constantes::TTL_RESERVA_MS_DEFAULT;
use crate::dominio::{Evento, MotorReserva, PedidoId};
use crate::persistencia::{
    GestorWal, MotorConWal, OperacionHuerfana, ReconstructorWal, ReplicadorWal,
};
use std::collections::HashMap;
use std::sync::Arc;

/// Motor de reservas con WAL, ya reconstruido con lo que había en disco.
pub struct MotorRecuperado {
    /// Motor de reservas listo para servir: un [`MotorDesacoplado`] envuelto en un [`MotorConWal`].
    pub motor: Arc<dyn MotorReserva>,
    /// Referencia concreta al [`MotorConWal`] para aplicar registros replicados y consultar WAL.
    pub motor_wal: Arc<MotorConWal>,
    /// Mayor número de pedido que aparece en el WAL globalmente (compatibilidad heredada).
    pub ultimo_pedido: PedidoId,
    /// Mayor número de pedido recuperado por `evento_id`.
    pub ultimo_pedido_por_evento: HashMap<u32, PedidoId>,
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
        let eventos_base = eventos.clone();
        let mut estados = Vec::with_capacity(eventos.len());
        let mut ultimo_pedido: PedidoId = 0;
        let mut ultimo_pedido_por_evento = HashMap::with_capacity(eventos.len());
        let mut commit_por_evento = Vec::with_capacity(eventos.len());
        let mut huerfanas = Vec::new();
        let mut registros_aplicados = 0;

        for evento in eventos {
            let evento_id = evento.id();
            let recuperado = ReconstructorWal::reconstruir_evento(&wal, evento)
                .map_err(|error| format!("No se pudo recuperar el evento #{evento_id}: {error}"))?;
            ultimo_pedido = ultimo_pedido.max(recuperado.ultimo_pedido_id);
            ultimo_pedido_por_evento.insert(evento_id, recuperado.ultimo_pedido_id);
            commit_por_evento.push((evento_id, recuperado.ultimo_seq));
            registros_aplicados += recuperado.registros_aplicados;
            huerfanas.extend(recuperado.operaciones_huerfanas);
            estados.push(recuperado.estado);
        }

        let motor_en_memoria =
            Arc::new(MotorDesacoplado::desde_estados(estados).con_ttl_ms(ttl_reserva_ms));
        let motor_wal = Arc::new(
            match replicador {
                Some(rep) => MotorConWal::con_replicador(motor_en_memoria, wal, rep),
                None => MotorConWal::nuevo(motor_en_memoria, wal),
            }
            .con_eventos_base(eventos_base),
        );
        for (evento_id, commit_seq) in commit_por_evento {
            motor_wal.inicializar_commit_evento(evento_id, commit_seq);
        }
        let motor: Arc<dyn MotorReserva> = Arc::clone(&motor_wal) as Arc<dyn MotorReserva>;

        Ok(Self {
            motor,
            motor_wal,
            ultimo_pedido,
            ultimo_pedido_por_evento,
            huerfanas,
            registros_aplicados,
        })
    }
}
