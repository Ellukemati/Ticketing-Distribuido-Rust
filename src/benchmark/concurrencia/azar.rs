//! Generador pseudoaleatorio y determinista para la carga del benchmark.

/// Generador lineal congruencial (constantes de Knuth, MMIX), sin crates externos.
///
/// La misma semilla produce siempre la misma secuencia, así que dos corridas con la misma
/// configuración piden lo mismo y solo difieren en cómo las planifica el sistema operativo.
#[derive(Debug, Clone)]
pub struct Azar {
    estado: u64,
}

impl Azar {
    /// Crea un generador a partir de `semilla`.
    pub fn nuevo(semilla: u64) -> Self {
        Self { estado: semilla }
    }

    /// Número pseudoaleatorio en `0..tope`. Con `tope == 0` devuelve 0.
    pub fn menor_que(&mut self, tope: u64) -> u64 {
        self.estado = self
            .estado
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        // Los bits altos son los de mejor calidad en un LCG.
        (self.estado >> 33).checked_rem(tope).unwrap_or(0)
    }
}
