//! Una fila del CSV de corridas.

use super::error_resumen::ErrorResumen;
use std::collections::HashMap;

/// Una corrida del benchmark: qué combinación era y los valores que midió.
#[derive(Debug, Clone, PartialEq)]
pub struct CorridaMedida {
    /// Motor medido (`mutex`, `mpsc` o `referencia`).
    pub variante: String,
    /// Escenario de carga (`e1` o `e2`).
    pub escenario: String,
    /// Hilos de carga.
    pub hilos: usize,
    /// Llamadas pedidas.
    pub llamadas_objetivo: usize,
    columnas: HashMap<String, f64>,
}

impl CorridaMedida {
    /// Interpreta una fila. `linea` es su número en el archivo, para los mensajes de error.
    ///
    /// Las columnas de la combinación son obligatorias. Las demás deben ser numéricas o estar
    /// vacías (un dato que no se pudo medir).
    pub fn desde_registro(
        encabezado: &[&str],
        campos: &[&str],
        linea: usize,
    ) -> Result<Self, ErrorResumen> {
        if encabezado.len() != campos.len() {
            return Err(ErrorResumen::Formato(format!(
                "línea {linea}: se esperaban {} columnas y hay {}",
                encabezado.len(),
                campos.len()
            )));
        }
        let por_nombre: HashMap<&str, &str> = encabezado
            .iter()
            .copied()
            .zip(campos.iter().copied())
            .collect();
        let texto = |nombre: &str| -> Result<String, ErrorResumen> {
            por_nombre
                .get(nombre)
                .map(|valor| (*valor).to_owned())
                .ok_or_else(|| ErrorResumen::Formato(format!("falta la columna {nombre}")))
        };
        let entero = |nombre: &str| -> Result<usize, ErrorResumen> {
            texto(nombre)?.parse().map_err(|_| {
                ErrorResumen::Formato(format!("línea {linea}: {nombre} no es un entero"))
            })
        };

        let mut columnas = HashMap::new();
        for (nombre, valor) in &por_nombre {
            if valor.is_empty() {
                continue;
            }
            if let Ok(numero) = valor.parse::<f64>() {
                columnas.insert((*nombre).to_owned(), numero);
            } else if !matches!(*nombre, "variante" | "escenario") {
                return Err(ErrorResumen::Formato(format!(
                    "línea {linea}: {nombre} no es un número: {valor}"
                )));
            }
        }

        Ok(Self {
            variante: texto("variante")?,
            escenario: texto("escenario")?,
            hilos: entero("hilos")?,
            llamadas_objetivo: entero("llamadas_objetivo")?,
            columnas,
        })
    }

    /// Valor de una columna numérica, o `None` si no existe o quedó vacía.
    pub fn valor(&self, columna: &str) -> Option<f64> {
        self.columnas.get(columna).copied()
    }
}
