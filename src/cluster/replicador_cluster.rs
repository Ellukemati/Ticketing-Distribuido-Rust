//! Replicador semi-sincrónico del WAL con quórum de mayoría sobre el puerto de control.

use crate::cluster::conexion_control::enviar_esperando_ack;
use crate::cluster::mensaje_control::MensajeControl;
use crate::cluster::nodo_par::NodoPar;
use crate::constantes::TIMEOUT_REPLICACION_MS_DEFAULT;
use crate::persistencia::{ErrorPersistencia, RegistroWalEvento, ReplicadorWal};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

/// Envía cada [`RegistroWalEvento`] del Líder a los demás miembros y exige quórum de mayoría.
///
/// # Política de Quórum
/// Para un cluster de $N$ nodos configurados, el quórum de mayoría es $\lfloor N/2 \rfloor + 1$.
/// Como el Líder ya persistió el registro en su WAL local, necesita al menos
/// `acks_requeridos = N / 2` ACKs de followers:
/// - $N = 1$: 0 ACKs
/// - $N = 2$: 1 ACK (2 de 2)
/// - $N = 3$: 1 ACK (2 de 3; tolera 1 caída)
/// - $N = 5$: 2 ACKs (3 de 5; tolera 2 caídas)
///
/// Si no alcanza el quórum dentro de `timeout`, retorna `Err` para que `MotorConWal` aborte
/// la operación y evite ventas sin respaldo ante particiones de red (*split-brain*).
pub struct ReplicadorCluster {
    pares: Vec<NodoPar>,
    acks_requeridos: usize,
    timeout: Duration,
}

impl ReplicadorCluster {
    /// Crea un replicador con quórum de mayoría (`nodos.len() / 2` ACKs de followers).
    pub fn desde_nodos(id_propio: u32, nodos: &[NodoPar]) -> Self {
        let pares: Vec<NodoPar> = nodos
            .iter()
            .filter(|nodo| nodo.id != id_propio)
            .cloned()
            .collect();
        let acks_requeridos = nodos.len() / 2;
        Self {
            pares,
            acks_requeridos,
            timeout: Duration::from_millis(TIMEOUT_REPLICACION_MS_DEFAULT),
        }
    }

    /// Ajusta el timeout máximo de espera por cada réplica.
    pub fn con_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Cantidad de ACKs de followers requeridos para considerar replicada una mutación.
    pub fn acks_requeridos(&self) -> usize {
        self.acks_requeridos
    }
}

impl ReplicadorWal for ReplicadorCluster {
    fn replicar(&self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia> {
        if self.acks_requeridos == 0 {
            return Ok(());
        }
        if self.pares.len() < self.acks_requeridos {
            return Err(ErrorPersistencia::Recuperacion(format!(
                "Sin suficientes pares para quórum (requeridos {}, disponibles {})",
                self.acks_requeridos,
                self.pares.len()
            )));
        }

        let mensaje = MensajeControl::SyncWal {
            registro: registro.clone(),
        };
        let linea = mensaje
            .a_linea_ndjson()
            .map_err(|e| ErrorPersistencia::Serializacion(e.to_string()))?;

        let (tx, rx) = mpsc::channel();
        let timeout = self.timeout;
        let acks_recibidos = thread::scope(|scope| {
            for par in &self.pares {
                let direccion = par.direccion_cluster();
                let linea_ref = linea.as_str();
                let tx_hilo = tx.clone();
                scope.spawn(move || {
                    let ok = enviar_esperando_ack(&direccion, linea_ref, timeout, timeout).is_ok();
                    let _ = tx_hilo.send(ok);
                });
            }
            drop(tx);

            let mut confirmados = 0usize;
            for ok in rx {
                if ok {
                    confirmados += 1;
                }
            }
            confirmados
        });

        if acks_recibidos >= self.acks_requeridos {
            Ok(())
        } else {
            Err(ErrorPersistencia::Recuperacion(format!(
                "Quórum de replicación no alcanzado para evento #{} seq {}: {acks_recibidos}/{} ACKs",
                registro.evento_id, registro.seq, self.acks_requeridos
            )))
        }
    }
}
