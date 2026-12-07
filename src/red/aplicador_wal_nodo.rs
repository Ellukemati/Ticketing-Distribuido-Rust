//! Adaptador de [`AplicadorWal`] que aplica registros replicados, resuelve divergencias
//! y sirve resúmenes de eventos locales para *scatter-gather*.

use crate::cluster::AplicadorWal;
use crate::constantes::MAX_REGISTROS_SYNC_LOTE;
use crate::dominio::{PedidoId, ResumenEvento};
use crate::persistencia::{ErrorPersistencia, MotorConWal, RegistroWalEvento};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

/// Conecta el puerto de control del cluster con [`MotorConWal`] y el contador de pedidos.
///
/// - `SyncWal`: persiste con fencing por época y aplica en RAM solo hasta `commit_seq`.
/// - `AvanzarCommit`: aplica en RAM los registros ya persistidos hasta el nuevo `commit_seq`.
/// - `PedirSync`: detecta divergencias por `(ultimo_seq, epoca)` y filtra por `eventos_locales`.
/// - `PedirResumen`: devuelve los resúmenes de disponibilidad de los eventos locales.
pub struct AplicadorWalNodo {
    motor_wal: Arc<MotorConWal>,
    ultimo_pedido: Arc<Mutex<PedidoId>>,
    al_detectar_gap: Option<Arc<dyn Fn(u32) + Send + Sync>>,
    eventos_locales: Option<Vec<u32>>,
}

impl AplicadorWalNodo {
    /// Crea el aplicador compartido entre el servidor de control y la sesión del nodo.
    pub fn nuevo(motor_wal: Arc<MotorConWal>, ultimo_pedido: Arc<Mutex<PedidoId>>) -> Self {
        Self {
            motor_wal,
            ultimo_pedido,
            al_detectar_gap: None,
            eventos_locales: None,
        }
    }

    /// Registra un callback invocado con `evento_id` cuando llega un `SyncWal` con hueco de
    /// secuencia (`SecuenciaInvalida`), para disparar catch-up reactivo contra el líder del shard.
    pub fn con_disparador_gap(mut self, disparador: Arc<dyn Fn(u32) + Send + Sync>) -> Self {
        self.al_detectar_gap = Some(disparador);
        self
    }

    /// Restringe las solicitudes `PedirSync` a los `eventos_locales` asignados a este nodo.
    pub fn con_eventos_locales(mut self, eventos_locales: Vec<u32>) -> Self {
        self.eventos_locales = Some(eventos_locales);
        self
    }

    /// Avanza el contador global heredado si `pedido` es mayor (compatibilidad con tests sin sharding).
    fn actualizar_contador_global(&self, pedido: PedidoId) {
        let mut ultimo = self
            .ultimo_pedido
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if pedido > *ultimo {
            *ultimo = pedido;
        }
    }
}

impl AplicadorWal for AplicadorWalNodo {
    fn aplicar_sync(&self, registro: &RegistroWalEvento) -> Result<(), String> {
        self.aplicar_sync_con_commit(registro, registro.seq)
    }

    fn aplicar_sync_con_commit(
        &self,
        registro: &RegistroWalEvento,
        commit_seq: u64,
    ) -> Result<(), String> {
        let aplicado = match self
            .motor_wal
            .aplicar_registro_replicado_con_commit(registro, commit_seq)
        {
            Ok(aplicado) => aplicado,
            Err(ErrorPersistencia::SecuenciaInvalida { esperada, recibida }) => {
                if let Some(disparador) = &self.al_detectar_gap {
                    disparador(registro.evento_id);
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
                self.actualizar_contador_global(pedido);
            }
        }
        Ok(())
    }

    fn aplicar_catchup_con_commit(
        &self,
        registro: &RegistroWalEvento,
        commit_seq: u64,
    ) -> Result<(), String> {
        let aplicado = self
            .motor_wal
            .aplicar_catchup_con_commit(registro, commit_seq)
            .map_err(|error| format!("Error aplicando catch-up seq {}: {error}", registro.seq))?;
        if aplicado {
            if let Some(pedido) = registro.pedido_id() {
                self.actualizar_contador_global(pedido);
            }
        }
        Ok(())
    }

    fn aplicar_lote_sync_con_commit(
        &self,
        registros: &[RegistroWalEvento],
        commit_seq: u64,
    ) -> Result<(), String> {
        let evento_id = registros.first().map(|r| r.evento_id).unwrap_or(0);
        let aplicado = match self
            .motor_wal
            .aplicar_lote_replicado_con_commit(registros.to_vec(), commit_seq)
        {
            Ok(aplicado) => aplicado,
            Err(ErrorPersistencia::SecuenciaInvalida { esperada, recibida }) => {
                if let Some(disparador) = &self.al_detectar_gap {
                    disparador(evento_id);
                }
                return Err(format!(
                    "Gap de secuencia en SyncWalLote evento #{evento_id} (esperada {esperada}, recibida {recibida})"
                ));
            }
            Err(error) => {
                return Err(format!(
                    "Error aplicando SyncWalLote evento #{evento_id}: {error}"
                ));
            }
        };

        if aplicado {
            for registro in registros {
                if let Some(pedido) = registro.pedido_id() {
                    self.actualizar_contador_global(pedido);
                }
            }
        }
        Ok(())
    }

    fn avanzar_commit(&self, evento_id: u32, epoca: u64, commit_seq: u64) -> Result<(), String> {
        self.motor_wal
            .avanzar_commit_remoto(evento_id, epoca, commit_seq)
            .map(|_| ())
            .map_err(|error| format!("Error avanzando commit evento #{evento_id}: {error}"))
    }

    fn registros_faltantes(
        &self,
        progreso: &HashMap<u32, u64>,
    ) -> Result<Vec<RegistroWalEvento>, String> {
        self.registros_faltantes_filtrados(progreso, None)
    }

    fn registros_faltantes_filtrados(
        &self,
        progreso: &HashMap<u32, u64>,
        eventos_filtro: Option<&[u32]>,
    ) -> Result<Vec<RegistroWalEvento>, String> {
        self.motor_wal
            .wal()
            .registros_faltantes_filtrados(progreso, eventos_filtro, MAX_REGISTROS_SYNC_LOTE)
            .map_err(|error| format!("Error leyendo registros faltantes del WAL: {error}"))
    }

    fn progreso_local(&self) -> Result<HashMap<u32, u64>, String> {
        self.motor_wal
            .wal()
            .progreso_local()
            .map_err(|error| format!("Error consultando progreso local del WAL: {error}"))
    }

    fn progreso_local_con_epoca(&self) -> Result<HashMap<u32, (u64, u64)>, String> {
        self.motor_wal
            .wal()
            .progreso_local_con_epoca()
            .map_err(|error| format!("Error consultando progreso con época del WAL: {error}"))
    }

    fn commits_locales(&self) -> Vec<(u32, u64)> {
        let Ok(eventos) = self.motor_wal.wal().listar_eventos_en_disco() else {
            return Vec::new();
        };
        eventos
            .into_iter()
            .map(|ev| (ev, self.motor_wal.commit_seq(ev)))
            .collect()
    }

    fn eventos_filtrados(&self) -> Option<Vec<u32>> {
        self.eventos_locales.clone()
    }

    fn detectar_divergencia(
        &self,
        progreso: &HashMap<u32, u64>,
        epocas: &HashMap<u32, u64>,
    ) -> Result<Option<(u32, u64)>, String> {
        for (&evento_id, &seq_remoto) in progreso {
            if seq_remoto == 0 {
                continue;
            }
            let Some(&epoca_remota) = epocas.get(&evento_id) else {
                continue;
            };
            if let Some(prefijo_comun) = self
                .motor_wal
                .wal()
                .detectar_divergencia(evento_id, seq_remoto, epoca_remota)
                .map_err(|e| format!("Error verificando divergencia evento #{evento_id}: {e}"))?
            {
                return Ok(Some((evento_id, prefijo_comun)));
            }
        }
        Ok(None)
    }

    fn resolver_divergencia(&self, evento_id: u32, hasta_seq: u64) -> Result<(), String> {
        self.motor_wal
            .resolver_divergencia(evento_id, hasta_seq)
            .map_err(|e| format!("Error resolviendo divergencia evento #{evento_id}: {e}"))
    }

    fn resumenes_eventos(&self, eventos: &[u32], ahora: u64) -> Result<Vec<ResumenEvento>, String> {
        let mut resumenes = Vec::with_capacity(eventos.len());
        for &evento_id in eventos {
            if let Ok(resumen) = self.motor_wal.resumen_evento(evento_id, ahora) {
                resumenes.push(resumen);
            }
        }
        Ok(resumenes)
    }
}
