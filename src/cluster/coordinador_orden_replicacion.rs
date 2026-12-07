//! Coordinador liviano de orden de encolado por `(evento_id, turno)` para replicación.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, PoisonError};

/// Acción no bloqueante que encola un trabajo en los canales de los pares en orden estricto.
type AccionDespacho = Box<dyn FnOnce() + Send>;

/// Estado pendiente por evento: `(siguiente_turno_esperado, mapa_turnos_futuros)`.
type ColaEvento = (u64, BTreeMap<u64, AccionDespacho>);

/// Garantiza que los registros persistidos por el *group commit* de
/// [`EscritorWal`](crate::persistencia::EscritorWal) se encolen hacia las réplicas en el mismo
/// orden monotónico en que fueron asignados, sin retener jamás el lock durante I/O de red o disco.
pub(crate) struct CoordinadorOrdenReplicacion {
    por_evento: Mutex<HashMap<u32, ColaEvento>>,
}

impl CoordinadorOrdenReplicacion {
    /// Crea un coordinador sin turnos pendientes.
    pub(crate) fn nuevo() -> Self {
        Self {
            por_evento: Mutex::new(HashMap::new()),
        }
    }

    /// Registra `accion` para `(evento_id, turno)` y ejecuta inmediatamente todas las acciones
    /// contiguas desde el siguiente turno esperado.
    ///
    /// Las acciones ejecutadas deben ser puramente no bloqueantes (p. ej. `SyncSender::try_send`),
    /// de modo que el lock se sostenga solo durante nanosegundos en memoria.
    pub(crate) fn despachar_en_orden(
        &self,
        evento_id: u32,
        turno: u64,
        accion: impl FnOnce() + Send + 'static,
    ) {
        let mut mapa = self
            .por_evento
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (siguiente, pendientes) = mapa
            .entry(evento_id)
            .or_insert_with(|| (0, BTreeMap::new()));
        if turno < *siguiente {
            // Turno ya superado (no debería ocurrir con contadores monotónicos); ejecutar directo.
            accion();
            return;
        }
        pendientes.insert(turno, Box::new(accion));
        while let Some(despacho) = pendientes.remove(siguiente) {
            *siguiente = siguiente.saturating_add(1);
            despacho();
        }
    }
}
