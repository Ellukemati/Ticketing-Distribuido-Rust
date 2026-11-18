//! Estadísticas de una serie de repeticiones de una misma combinación.

/// Resumen de los valores que una métrica tomó en las repeticiones de una combinación.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Estadisticas {
    /// Cantidad de valores.
    pub n: usize,
    /// Promedio.
    pub media: f64,
    /// Valor central; con una cantidad par, el promedio de los dos centrales.
    pub mediana: f64,
    /// Menor valor.
    pub minimo: f64,
    /// Mayor valor.
    pub maximo: f64,
    /// Desviación estándar muestral (divide por `n - 1`); es 0 con un solo valor.
    pub desviacion: f64,
}

impl Estadisticas {
    /// Calcula las estadísticas de `valores`, o `None` si no hay ninguno.
    pub fn desde(valores: &[f64]) -> Option<Self> {
        let n = valores.len();
        if n == 0 {
            return None;
        }
        let mut ordenados = valores.to_vec();
        ordenados.sort_by(f64::total_cmp);

        let media = ordenados.iter().sum::<f64>() / n as f64;
        let central = |i: usize| ordenados.get(i).copied().unwrap_or(media);
        let mediana = if n % 2 == 1 {
            central(n / 2)
        } else {
            (central(n / 2 - 1) + central(n / 2)) / 2.0
        };
        let desviacion = if n > 1 {
            let cuadrados: f64 = ordenados.iter().map(|v| (v - media).powi(2)).sum();
            (cuadrados / (n as f64 - 1.0)).sqrt()
        } else {
            0.0
        };

        Some(Self {
            n,
            media,
            mediana,
            minimo: central(0),
            maximo: central(n - 1),
            desviacion,
        })
    }
}
