//! Resumen de las corridas del benchmark: estadísticas por combinación y tablas de Markdown.

pub mod corrida_medida;
pub mod error_resumen;
pub mod estadisticas;
pub mod resumir;

pub use corrida_medida::CorridaMedida;
pub use error_resumen::ErrorResumen;
pub use estadisticas::Estadisticas;
pub use resumir::resumir_csv;
