//! Motor de persistencia en disco (Sharded WAL), recuperación tras caídas y procesos batch.
//!
//! Implementa los entregables de persistencia, consistencia y batch:
//! - **Sharded WAL sin locks durante I/O** ([`EscritorWal`], [`GestorWal`], [`WalEvento`],
//!   [`SeguidorCommit`], [`AplicadorCommits`]): actor escritor con *group commit*, lecturas
//!   *lock-free* en streaming y fencing por época.
//! - **Crash Recovery y Failover** ([`ReconstructorWal`], [`EstadoRecuperado`],
//!   [`OperacionHuerfana`], [`EstadoCompraWal`], [`ResolutorHuerfanas`]).
//! - **Decorador Transaccional** ([`MotorConWal`]): pipeline *preparar → encolar → esperar → completar*.
//! - **Batch Impositivo** ([`LoggerBatch`], [`ProcesadorBatch`], [`ReporteDiario`],
//!   [`ReporteMensual`]): logs estructurados y reportes concurrentes MapReduce.

pub mod aplicador_commits;
pub mod error_persistencia;
pub mod escritor_wal;
pub mod estado_compra_wal;
pub mod estado_recuperado;
pub mod fecha_utc;
pub mod gestor_wal;
pub mod logger_batch;
pub mod motor_con_wal;
pub mod operacion_huerfana;
pub mod procesador_batch;
pub mod reconstructor_wal;
pub mod registro_compras_batch;
pub mod registro_pago_batch;
pub mod registro_venta_diaria;
pub mod registro_wal_evento;
pub mod replicador_wal;
pub mod reporte_diario;
pub mod reporte_mensual;
pub mod resolutor_huerfanas;
pub mod resumen_estado_pago;
pub mod resumen_evento_diario;
pub mod resumen_failover;
pub mod seguidor_commit;
pub mod solicitud_escritura;
pub mod tipo_operacion_wal;
pub mod wal_evento;

pub use aplicador_commits::AplicadorCommits;
pub use error_persistencia::ErrorPersistencia;
pub use escritor_wal::EscritorWal;
pub use estado_compra_wal::EstadoCompraWal;
pub use estado_recuperado::EstadoRecuperado;
pub use fecha_utc::FechaUtc;
pub use gestor_wal::GestorWal;
pub use logger_batch::LoggerBatch;
pub use motor_con_wal::MotorConWal;
pub use operacion_huerfana::OperacionHuerfana;
pub use procesador_batch::ProcesadorBatch;
pub use reconstructor_wal::ReconstructorWal;
pub use registro_compras_batch::RegistroComprasBatch;
pub use registro_pago_batch::RegistroPagoBatch;
pub use registro_venta_diaria::RegistroVentaDiaria;
pub use registro_wal_evento::RegistroWalEvento;
pub use replicador_wal::ReplicadorWal;
pub use reporte_diario::ReporteDiario;
pub use reporte_mensual::ReporteMensual;
pub use resolutor_huerfanas::ResolutorHuerfanas;
pub use resumen_estado_pago::ResumenEstadoPago;
pub use resumen_evento_diario::ResumenEventoDiario;
pub use resumen_failover::ResumenFailover;
pub use seguidor_commit::SeguidorCommit;
pub use solicitud_escritura::SolicitudEscritura;
pub use tipo_operacion_wal::TipoOperacionWal;
pub use wal_evento::WalEvento;
