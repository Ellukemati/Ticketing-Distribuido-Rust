//! Registro atómico del Sharded WAL compartido con la replicación de cluster.

use crate::dominio::PedidoId;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use serde::{Deserialize, Serialize};

/// Registro atómico de transacción para el Sharded WAL y replicación de cluster.
///
/// Cada registro se serializa en una única línea NDJSON dentro de `wal_evento_{evento_id}.jsonl`.
/// Incluye `epoca` (ronda de la vista del cluster) para permitir *fencing* de líderes depuestos
/// e idempotencia por `(seq, epoca)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistroWalEvento {
    /// Identificador del recital o partido.
    pub evento_id: u32,
    /// Número de secuencia monótonamente creciente propio del evento (comienza en 1).
    pub seq: u64,
    /// Época (ronda de la vista) en la que el líder generó este registro.
    #[serde(default)]
    pub epoca: u64,
    /// Timestamp Unix en milisegundos de la operación.
    pub timestamp: u64,
    /// Identificador unívoco de la transacción de compra (ej. `TX-{evento}-P{pedido}`).
    pub transaccion_id: String,
    /// Detalle específico de la operación realizada.
    pub tipo: TipoOperacionWal,
}

impl RegistroWalEvento {
    /// Construye un nuevo registro WAL con `epoca = 0`.
    pub fn nuevo(
        evento_id: u32,
        seq: u64,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Self {
        Self::nuevo_con_epoca(evento_id, seq, 0, timestamp, transaccion_id, tipo)
    }

    /// Construye un nuevo registro WAL especificando su `epoca` (ronda de vista).
    pub fn nuevo_con_epoca(
        evento_id: u32,
        seq: u64,
        epoca: u64,
        timestamp: u64,
        transaccion_id: impl Into<String>,
        tipo: TipoOperacionWal,
    ) -> Self {
        Self {
            evento_id,
            seq,
            epoca,
            timestamp,
            transaccion_id: transaccion_id.into(),
            tipo,
        }
    }

    /// Devuelve el registro con el campo `epoca` actualizado.
    pub fn con_epoca(mut self, epoca: u64) -> Self {
        self.epoca = epoca;
        self
    }

    /// Intenta extraer el [`PedidoId`] si `transaccion_id` sigue la convención `TX-{evento}-P{pedido}`.
    pub fn pedido_id(&self) -> Option<PedidoId> {
        Self::extraer_pedido_id(&self.transaccion_id)
    }

    /// Extrae el [`PedidoId`] de una cadena con formato `TX-{evento}-P{pedido}`.
    pub fn extraer_pedido_id(transaccion_id: &str) -> Option<PedidoId> {
        let resto = transaccion_id.strip_prefix("TX-")?;
        let (_, pedido_str) = resto.split_once("-P")?;
        pedido_str.parse::<PedidoId>().ok()
    }
}
