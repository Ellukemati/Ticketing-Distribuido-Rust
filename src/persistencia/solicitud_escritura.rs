//! Comandos enviados al actor [`EscritorWal`](crate::persistencia::EscritorWal).

use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::registro_wal_evento::RegistroWalEvento;
use crate::persistencia::tipo_operacion_wal::TipoOperacionWal;
use std::sync::mpsc::Sender;

/// Solicitud procesada de forma serializada por el hilo dueño [`EscritorWal`](crate::persistencia::EscritorWal).
pub enum SolicitudEscritura {
    /// Asigna `seq`, `epoca` y un `turno` local monotónico por evento, persiste en lote
    /// (*group commit*) y devuelve `(registro, commit_seq, turno)`.
    EscribirLocal {
        /// Evento objetivo.
        evento_id: u32,
        /// Timestamp Unix en milisegundos.
        timestamp: u64,
        /// Identificador de la transacción.
        transaccion_id: String,
        /// Payload de la operación.
        tipo: TipoOperacionWal,
        /// Canal de respuesta única con `(registro_persistido, commit_seq_previo, turno_local)`.
        respuesta: Sender<Result<(RegistroWalEvento, u64, u64), ErrorPersistencia>>,
    },
    /// Persiste un registro recibido por `SyncWal` (fencing estricto) o por `PedirSync`
    /// (`es_catchup = true`, acepta registros históricos `<= epoca_maxima`), devolviendo si hubo
    /// cambio en disco y los registros con `seq <= commit_seq_lider` listos para aplicar en RAM.
    AplicarReplicado {
        /// Registro recibido del líder del shard.
        registro: RegistroWalEvento,
        /// `commit_seq` anunciado por el líder del shard.
        commit_seq_lider: u64,
        /// `true` para *pull* de catch-up (`PedirSync`), `false` para *push* en vivo (`SyncWal`).
        es_catchup: bool,
        /// Canal con `(hubo_cambio_en_disco, registros_comprometidos_para_ram)`.
        respuesta: Sender<Result<(bool, Vec<RegistroWalEvento>), ErrorPersistencia>>,
    },
    /// Persiste un lote contiguo de registros recibidos por `SyncWalLote` en un único `sync_data`.
    AplicarLoteReplicado {
        /// Registros contiguos del mismo evento recibidos del líder del shard.
        registros: Vec<RegistroWalEvento>,
        /// `commit_seq` anunciado por el líder del shard.
        commit_seq_lider: u64,
        /// Canal con `(hubo_cambio_en_disco, registros_comprometidos_para_ram)`.
        respuesta: Sender<Result<(bool, Vec<RegistroWalEvento>), ErrorPersistencia>>,
    },
    /// Avanza el `commit_seq` de un evento (por ejemplo tras alcanzar quórum o recibir `AvanzarCommit`)
    /// y devuelve los registros recién comprometidos listos para aplicar en RAM.
    AvanzarCommit {
        /// Evento objetivo.
        evento_id: u32,
        /// Época del emisor (0 si es local).
        epoca: u64,
        /// Nuevo `commit_seq` conocido.
        commit_seq: u64,
        /// Canal con los registros recién comprometidos.
        respuesta: Sender<Result<Vec<RegistroWalEvento>, ErrorPersistencia>>,
    },
    /// Compromete todos los registros locales de `evento_id` hasta su `ultimo_seq` al asumir
    /// como nuevo líder de un shard.
    ComprometerLocal {
        /// Evento objetivo.
        evento_id: u32,
        /// Canal con los registros recién comprometidos.
        respuesta: Sender<Result<Vec<RegistroWalEvento>, ErrorPersistencia>>,
    },
    /// Trunca el WAL de `evento_id` hasta `hasta_seq` al detectarse divergencia al reincorporarse.
    TruncarHasta {
        /// Evento objetivo.
        evento_id: u32,
        /// Prefijo común a conservar (`0` vacía el archivo).
        hasta_seq: u64,
        /// Canal de confirmación.
        respuesta: Sender<Result<(), ErrorPersistencia>>,
    },
    /// Actualiza la época activa del actor para futuras escrituras locales y fencing.
    ActualizarEpoca {
        /// Nueva época (ronda de vista).
        epoca: u64,
    },
}
