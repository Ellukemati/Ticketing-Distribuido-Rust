//! Aplicador ordenado de commits sobre [`MotorTransaccional`].

use crate::dominio::{ErrorReserva, MotorTransaccional, Preparacion};
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::seguidor_commit::SeguidorCommit;
use std::sync::{Arc, Mutex, PoisonError};

/// Aplica en RAM, en orden de `seq` y sin retener locks durante I/O, las operaciones ya
/// comprometidas en el WAL y en el quórum del shard.
pub struct AplicadorCommits {
    motor: Arc<dyn MotorTransaccional>,
    seguidor: SeguidorCommit,
    /// Serializa las aplicaciones en RAM (nanosegundos, sin I/O) para garantizar que un hilo
    /// que espera `completar_hasta(seq)` nunca retorne antes de que otro hilo haya terminado de
    /// aplicar `seq` en memoria.
    lock_ram: Mutex<()>,
}

impl AplicadorCommits {
    /// Crea un aplicador sobre `motor` con seguimiento de commits vacío.
    pub fn nuevo(motor: Arc<dyn MotorTransaccional>) -> Self {
        Self {
            motor,
            seguidor: SeguidorCommit::nuevo(),
            lock_ram: Mutex::new(()),
        }
    }

    /// Inicializa el `commit_seq` conocido de un evento (por ejemplo al recuperar desde WAL).
    pub fn inicializar_evento(&self, evento_id: u32, commit_seq: u64) {
        self.seguidor.inicializar_evento(evento_id, commit_seq);
    }

    /// Devuelve el `commit_seq` actual de `evento_id`.
    pub fn commit_seq(&self, evento_id: u32) -> u64 {
        self.seguidor.commit_seq(evento_id)
    }

    /// Registra una preparación local en espera de quórum.
    pub fn registrar_pendiente(&self, seq: u64, prep: Preparacion) {
        self.seguidor.registrar_pendiente(seq, prep);
    }

    /// Avanza `commit_seq` hasta `hasta_seq` y completa en RAM, en orden ascendente de `seq`,
    /// todas las preparaciones locales pendientes con `seq <= hasta_seq`.
    pub fn completar_hasta(&self, evento_id: u32, hasta_seq: u64) {
        let _guard = self.lock_ram.lock().unwrap_or_else(PoisonError::into_inner);
        let listas = self.seguidor.confirmar_hasta(evento_id, hasta_seq);
        for prep in &listas {
            self.motor.completar(prep);
        }
    }

    /// Aplica en RAM una secuencia de registros ya comprometidos recibidos por replicación o catch-up.
    pub fn aplicar_comprometidos(
        &self,
        registros: &[RegistroWalEvento],
    ) -> Result<(), ErrorReserva> {
        let _guard = self.lock_ram.lock().unwrap_or_else(PoisonError::into_inner);
        for reg in registros {
            self.motor.aplicar_comprometido(reg)?;
            self.seguidor.inicializar_evento(reg.evento_id, reg.seq);
        }
        Ok(())
    }

    /// Completa en RAM las preparaciones locales pendientes hasta `ultimo_seq` y aplica además
    /// cualquier registro de `comprometidos` que no tuviera preparación local (registros de
    /// follower), todo bajo `lock_ram` y en orden ascendente de `seq`.
    pub fn completar_o_aplicar_pendientes(
        &self,
        evento_id: u32,
        ultimo_seq: u64,
        comprometidos: &[RegistroWalEvento],
    ) {
        let _guard = self.lock_ram.lock().unwrap_or_else(PoisonError::into_inner);
        let commit_previo = self.seguidor.commit_seq(evento_id);
        let listas = self.seguidor.confirmar_hasta(evento_id, ultimo_seq);
        let tuvo_locales = !listas.is_empty();
        for prep in &listas {
            self.motor.completar(prep);
        }
        if !tuvo_locales {
            for reg in comprometidos {
                if reg.seq > commit_previo {
                    let _ = self.motor.aplicar_comprometido(reg);
                    self.seguidor.inicializar_evento(reg.evento_id, reg.seq);
                }
            }
        }
    }

    /// Reinicia el estado de seguimiento de `evento_id` tras un truncado y reconstrucción.
    pub fn reiniciar_evento(&self, evento_id: u32, commit_seq: u64) {
        self.seguidor.reiniciar_evento(evento_id, commit_seq);
    }
}
