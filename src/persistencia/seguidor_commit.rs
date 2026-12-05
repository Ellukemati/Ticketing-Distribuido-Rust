//! Seguimiento de `commit_seq` y operaciones pendientes por evento.

use crate::dominio::Preparacion;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, PoisonError};

/// Estado de commit de un evento: `(commit_seq, mapa ordenado de preparaciones pendientes)`.
type EstadoCommitEvento = (u64, BTreeMap<u64, Preparacion>);

/// Coordina el `commit_seq` y las preparaciones pendientes de commit por `evento_id`.
///
/// Mantiene un mapa compacto de preparaciones indexadas por `seq` dentro de cada evento.
/// Cuando `commit_seq` avanza (al alcanzar quórum o al comprometer registros posteriores),
/// extrae todas las preparaciones con `seq <= commit_seq` en estricto orden ascendente de `seq`.
#[derive(Default)]
pub struct SeguidorCommit {
    /// Mapa `{ evento_id -> (commit_seq, { seq -> Preparacion }) }`.
    estados: Mutex<HashMap<u32, EstadoCommitEvento>>,
}

impl SeguidorCommit {
    /// Crea un seguidor de commits vacío.
    pub fn nuevo() -> Self {
        Self::default()
    }

    /// Inicializa el `commit_seq` conocido de un evento (por ejemplo tras crash recovery).
    pub fn inicializar_evento(&self, evento_id: u32, commit_seq: u64) {
        let mut estados = self.estados.lock().unwrap_or_else(PoisonError::into_inner);
        let entrada = estados
            .entry(evento_id)
            .or_insert_with(|| (0, BTreeMap::new()));
        if commit_seq > entrada.0 {
            entrada.0 = commit_seq;
        }
    }

    /// Devuelve el `commit_seq` actual de `evento_id`.
    pub fn commit_seq(&self, evento_id: u32) -> u64 {
        let estados = self.estados.lock().unwrap_or_else(PoisonError::into_inner);
        estados.get(&evento_id).map_or(0, |(c, _)| *c)
    }

    /// Registra una preparación asociada a `seq` que espera confirmación de quórum.
    pub fn registrar_pendiente(&self, seq: u64, prep: Preparacion) {
        let mut estados = self.estados.lock().unwrap_or_else(PoisonError::into_inner);
        let entrada = estados
            .entry(prep.evento_id)
            .or_insert_with(|| (0, BTreeMap::new()));
        entrada.1.insert(seq, prep);
    }

    /// Avanza `commit_seq` de `evento_id` hasta al menos `hasta_seq` y extrae en orden todas las
    /// preparaciones pendientes con `seq <= commit_seq`.
    pub fn confirmar_hasta(&self, evento_id: u32, hasta_seq: u64) -> Vec<Preparacion> {
        let mut estados = self.estados.lock().unwrap_or_else(PoisonError::into_inner);
        let entrada = estados
            .entry(evento_id)
            .or_insert_with(|| (0, BTreeMap::new()));
        if hasta_seq > entrada.0 {
            entrada.0 = hasta_seq;
        }
        let limite = entrada.0;
        let claves: Vec<u64> = entrada.1.range(..=limite).map(|(&seq, _)| seq).collect();
        let mut listas = Vec::with_capacity(claves.len());
        for seq in claves {
            if let Some(prep) = entrada.1.remove(&seq) {
                listas.push(prep);
            }
        }
        listas
    }

    /// Descarta todas las preparaciones pendientes de `evento_id` y ajusta `commit_seq` (usado al
    /// reconstruir un evento tras truncado por divergencia).
    pub fn reiniciar_evento(&self, evento_id: u32, commit_seq: u64) {
        let mut estados = self.estados.lock().unwrap_or_else(PoisonError::into_inner);
        estados.insert(evento_id, (commit_seq, BTreeMap::new()));
    }
}
