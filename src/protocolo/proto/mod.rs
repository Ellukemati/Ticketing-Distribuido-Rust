//! Protocolo experimental en Protocol Buffers (`prost`).
//!
//! # Estado: Descartado / Preservado para Benchmarks
//! Este submódulo se conserva exclusivamente para la ejecución del runner de benchmarking
//! (`src/bin/benchmark_protocolo.rs`) y sus pruebas asociadas, justificando empíricamente
//! ante la cátedra la adopción de NDJSON. En el flujo productivo del sistema se utiliza
//! únicamente el protocolo NDJSON ubicado en [`crate::protocolo`].

pub mod ingreso_request_proto;
pub mod ingreso_response_proto;
pub mod reservar_request_proto;
pub mod reservar_response_proto;
pub mod sugerir_request_proto;
pub mod sugerir_response_proto;

pub use ingreso_request_proto::IngresoRequestProto;
pub use ingreso_response_proto::IngresoResponseProto;
pub use reservar_request_proto::ReservarRequestProto;
pub use reservar_response_proto::ReservarResponseProto;
pub use sugerir_request_proto::SugerirRequestProto;
pub use sugerir_response_proto::SugerirResponseProto;
