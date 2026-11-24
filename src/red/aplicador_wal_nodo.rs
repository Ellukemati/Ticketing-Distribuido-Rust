//! Adaptador de [`AplicadorWal`] que aplica registros replicados en un nodo backend.

use crate::cluster::AplicadorWal;
use crate::constantes::MAX_REGISTROS_SYNC_LOTE;
use crate::dominio::PedidoId;
use crate::persistencia::{ErrorPersistencia, MotorConWal, RegistroWalEvento};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

/// Conecta el puerto de control del cluster con [`MotorConWal`] y el contador de pedidos.
///
/// Cuando el nodo actúa como Follower y recibe un `SyncWal` (o un lote de `PedirSync`),
/// persiste en el WAL local, aplica la mutación en el motor en memoria y avanza el contador
/// compartido `ultimo_pedido` para evitar colisiones de `PedidoId` si luego asume como Líder.
/// Si detecta un salto de secuencia (`SecuenciaInvalida`), invoca opcionalmente un disparador
/// para iniciar catch-up reactivo contra el Líder.
pub struct AplicadorWalNodo {
    motor_wal: Arc<MotorConWal>,
    ultimo_pedido: Arc<Mutex<PedidoId>>,
    al_detectar_gap: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl AplicadorWalNodo {
    /// Crea el aplicador compartido entre el servidor de control y la sesión del nodo.
    pub fn nuevo(motor_wal: Arc<MotorConWal>, ultimo_pedido: Arc<Mutex<PedidoId>>) -> Self {
        Self {
            motor_wal,
            ultimo_pedido,
            al_detectar_gap: None,
        }
    }

    /// Registra un callback invocado cuando llega un `SyncWal` con hueco de secuencia
    /// (`SecuenciaInvalida`), para disparar catch-up reactivo en segundo plano.
    pub fn con_disparador_gap(mut self, disparador: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.al_detectar_gap = Some(disparador);
        self
    }
}

impl AplicadorWal for AplicadorWalNodo {
    fn aplicar_sync(&self, registro: &RegistroWalEvento) -> Result<(), String> {
        let aplicado = match self.motor_wal.aplicar_registro_replicado_wal(registro) {
            Ok(aplicado) => aplicado,
            Err(ErrorPersistencia::SecuenciaInvalida { esperada, recibida }) => {
                if let Some(disparador) = &self.al_detectar_gap {
                    disparador();
                }
                return Err(format!(
                    "Gap de secuencia en SyncWal evento #{} (esperada {esperada}, recibida {recibida})",
                    registro.evento_id
                ));
            }
            Err(error) => {
                return Err(format!(
                    "Error aplicando SyncWal seq {}: {error}",
                    registro.seq
                ));
            }
        };

        if aplicado {
            if let Some(pedido) = registro.pedido_id() {
                let mut ultimo = self
                    .ultimo_pedido
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if pedido > *ultimo {
                    *ultimo = pedido;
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
