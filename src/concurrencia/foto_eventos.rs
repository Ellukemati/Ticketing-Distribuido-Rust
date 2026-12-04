//! Instantánea inmutable del catálogo de eventos publicada por [`CacheAnalytics`](super::CacheAnalytics).

use crate::dominio::resumen_evento::ResumenEvento;
use std::sync::Arc;
use std::time::Instant;

/// Foto consistente de los resúmenes del catálogo de eventos junto al instante en que se tomó.
///
/// Compartir los resúmenes dentro de un [`Arc`] permite que los lectores clonen solo el puntero
/// y liberen de inmediato el `RwLock` de la caché antes de serializar JSON o armar la respuesta.
#[derive(Debug, Clone)]
pub struct FotoEventos {
    /// Resúmenes de cada evento, ordenados por identificador.
    pub resumenes: Arc<Vec<ResumenEvento>>,
    /// Instante monotónico en que se tomó la foto.
    pub tomada_en: Instant,
}

impl FotoEventos {
    /// Envuelve `resumenes` marcando el instante actual como momento de captura.
    pub fn nueva(resumenes: Vec<ResumenEvento>) -> Self {
        Self {
            resumenes: Arc::new(resumenes),
            tomada_en: Instant::now(),
        }
    }

    /// Antigüedad aproximada de la foto en milisegundos.
    pub fn edad_ms(&self) -> u64 {
        u64::try_from(self.tomada_en.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}
