//! Parámetros de una corrida del benchmark de analytics.

use crate::benchmark::concurrencia::{ErrorBenchmark, Variante};
use crate::constantes::{ANALYTICS_ASIENTOS_POR_FILA, BENCH_MAX_ASIENTOS_POR_PEDIDO};

/// Qué medir: unos hilos que venden sobre un mismo evento mientras otros lo consultan.
///
/// Los vendedores reservan y liberan sin parar, y los lectores piden la cartelera del evento
/// (`listar_eventos`), que es lo que se recorre para responder analytics. Todos usan el mismo
/// evento: es el peor caso, porque compiten por el mismo lock (o el mismo hilo dueño).
/// Opcionalmente se pueden precargar `vendidas_previas` ventas confirmadas (de un asiento por
/// pedido) para medir el impacto del historial de ventas sobre las consultas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfiguracionAnalytics {
    /// Motor que se mide (`Mutex`, `Mpsc` o `Desacoplado`).
    pub variante: Variante,
    /// TTL de [`CacheAnalytics`](crate::concurrencia::CacheAnalytics) en ms; `0` consulta directo al motor.
    pub cache_ms: u64,
    /// Asientos del evento, redondeados hacia arriba a filas completas.
    pub asientos: u32,
    /// Ventas confirmadas (un asiento por pedido) precargadas antes de la ventana medida.
    pub vendidas_previas: u32,
    /// Hilos que venden.
    pub hilos: usize,
    /// Hilos que consultan; con 0 se mide la venta sin ninguna consulta.
    pub lectores: usize,
    /// Pausa de cada lector entre consultas, en microsegundos; con 0 consulta sin parar.
    pub pausa_lector_us: u64,
    /// Duración de la ventana medida, en milisegundos.
    pub duracion_ms: u64,
    /// Semilla del generador de pedidos.
    pub semilla: u64,
}

impl ConfiguracionAnalytics {
    /// Arma y valida una configuración sin ventas confirmadas previas ni caché de analytics.
    pub fn nuevo(
        variante: Variante,
        asientos: u32,
        hilos: usize,
        lectores: usize,
        pausa_lector_us: u64,
        duracion_ms: u64,
    ) -> Result<Self, ErrorBenchmark> {
        if variante == Variante::Referencia {
            return Err(ErrorBenchmark::Argumentos(
                "la referencia de un solo hilo no sirve para medir lectores concurrentes"
                    .to_owned(),
            ));
        }
        if asientos == 0 {
            return Err(ErrorBenchmark::Argumentos(
                "asientos debe ser al menos 1".to_owned(),
            ));
        }
        if hilos == 0 {
            return Err(ErrorBenchmark::Argumentos(
                "hilos debe ser al menos 1".to_owned(),
            ));
        }
        if duracion_ms == 0 {
            return Err(ErrorBenchmark::Argumentos(
                "la duración debe ser al menos 1 ms".to_owned(),
            ));
        }
        Ok(Self {
            variante,
            cache_ms: 0,
            asientos,
            vendidas_previas: 0,
            hilos,
            lectores,
            pausa_lector_us,
            duracion_ms,
            semilla: 1,
        })
    }

    /// Envuelve el motor con [`CacheAnalytics`](crate::concurrencia::CacheAnalytics) de vigencia
    /// `cache_ms` milisegundos (`0` desactiva la caché).
    pub fn con_cache_ms(mut self, cache_ms: u64) -> Self {
        self.cache_ms = cache_ms;
        self
    }

    /// Etiqueta legible de la variante (por ejemplo `desacoplado` o `desacoplado+cache(250ms)`).
    pub fn etiqueta_variante(&self) -> String {
        if self.cache_ms == 0 {
            self.variante.nombre().to_owned()
        } else {
            format!("{}+cache({}ms)", self.variante.nombre(), self.cache_ms)
        }
    }

    /// Precarga `vendidas_previas` ventas confirmadas (de un asiento por pedido) antes de medir.
    ///
    /// Exige que queden libres al menos `BENCH_MAX_ASIENTOS_POR_PEDIDO` asientos para que los
    /// hilos vendedores puedan seguir operando con bloques de hasta ese tamaño.
    pub fn con_vendidas_previas(mut self, vendidas_previas: u32) -> Result<Self, ErrorBenchmark> {
        let minimo_libre = u32::try_from(BENCH_MAX_ASIENTOS_POR_PEDIDO).unwrap_or(u32::MAX);
        if vendidas_previas.saturating_add(minimo_libre) > self.capacidad() {
            return Err(ErrorBenchmark::Argumentos(format!(
                "vendidas_previas ({vendidas_previas}) debe dejar al menos {minimo_libre} asientos libres en una capacidad de {}",
                self.capacidad()
            )));
        }
        self.vendidas_previas = vendidas_previas;
        Ok(self)
    }

    /// Filas del evento: las necesarias para llegar a `asientos`.
    pub fn filas(&self) -> u32 {
        self.asientos.div_ceil(ANALYTICS_ASIENTOS_POR_FILA)
    }

    /// Asientos que realmente tiene el evento (filas completas).
    pub fn capacidad(&self) -> u32 {
        self.filas().saturating_mul(ANALYTICS_ASIENTOS_POR_FILA)
    }

    /// La misma carga, más corta y con otra semilla, para calentar antes de medir.
    pub fn para_calentamiento(&self) -> Self {
        Self {
            duracion_ms: (self.duracion_ms / 4).max(50),
            semilla: self.semilla.wrapping_add(1),
            ..*self
        }
    }
}
