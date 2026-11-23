//! Adaptador de [`AplicadorWal`] que aplica registros replicados en un nodo backend.

use crate::cluster::AplicadorWal;
use crate::constantes::MAX_REGISTROS_SYNC_LOTE;
use crate::dominio::PedidoId;
use crate::persistencia::{MotorConWal, RegistroWalEvento};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Conecta el puerto de control del cluster con [`MotorConWal`] y el contador de pedidos.
///
/// Cuando el nodo actúa como Follower y recibe un `SyncWal` (o un lote de `PedirSync`),
/// persiste en el WAL local, aplica la mutación en el motor en memoria y avanza el contador
/// compartido `ultimo_pedido` para evitar colisiones de `PedidoId` si luego asume como Líder.
pub struct AplicadorWalNodo {
    motor_wal: Arc<MotorConWal>,
    ultimo_pedido: Arc<Mutex<PedidoId>>,
}

impl AplicadorWalNodo {
    /// Crea el aplicador compartido entre el servidor de control y la sesión del nodo.
    pub fn nuevo(motor_wal: Arc<MotorConWal>, ultimo_pedido: Arc<Mutex<PedidoId>>) -> Self {
        Self {
            motor_wal,
            ultimo_pedido,
        }
    }
}

impl AplicadorWal for AplicadorWalNodo {
    fn aplicar_sync(&self, registro: &RegistroWalEvento) -> Result<(), String> {
        let aplicado = self
            .motor_wal
            .aplicar_registro_replicado(registro)
            .map_err(|error| format!("Error aplicando SyncWal seq {}: {error}", registro.seq))?;

        if aplicado {
            if let Some(pedido) = registro.pedido_id() {
                if let Ok(mut ultimo) = self.ultimo_pedido.lock() {
                    if pedido > *ultimo {
                        *ultimo = pedido;
                    }
                }
            }
        }
        Ok(())
    }

    fn registros_faltantes(
        &self,
        progreso: &HashMap<u32, u64>,
    ) -> Result<Vec<RegistroWalEvento>, String> {
        self.motor_wal
            .wal()
            .registros_faltantes(progreso, MAX_REGISTROS_SYNC_LOTE)
            .map_err(|error| format!("Error leyendo registros faltantes del WAL: {error}"))
    }

    fn progreso_local(&self) -> Result<HashMap<u32, u64>, String> {
        self.motor_wal
            .wal()
            .progreso_local()
            .map_err(|error| format!("Error consultando progreso local del WAL: {error}"))
    }
}
