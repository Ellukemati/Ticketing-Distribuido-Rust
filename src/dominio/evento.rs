//! Entidad de dominio que representa un evento y su distribución de asientos.

use crate::dominio::asiento::Asiento;
use crate::dominio::estado_asiento::EstadoAsiento;

/// Espectáculo deportivo o musical con su grilla de butacas en tribunas.
#[derive(Debug, Clone)]
pub struct Evento {
    /// Identificador numérico del evento.
    pub id: u32,
    /// Nombre descriptivo del evento.
    pub nombre: String,
    /// Cantidad de filas disponibles.
    pub total_filas: u32,
    /// Cantidad de asientos por fila.
    pub asientos_por_fila: u32,
    /// Listado plano de asientos indexados.
    pub asientos: Vec<Asiento>,
}

impl Evento {
    /// Inicializa un nuevo evento generando la cuadrícula completa de asientos libres.
    pub fn nuevo(id: u32, nombre: impl Into<String>, filas: u32, asientos_por_fila: u32) -> Self {
        let mut asientos = Vec::with_capacity((filas * asientos_por_fila) as usize);
        let mut id_asiento = 1;

        for fila in 1..=filas {
            for col in 1..=asientos_por_fila {
                asientos.push(Asiento::nuevo(id_asiento, fila, col));
                id_asiento += 1;
            }
        }

        Self {
            id,
            nombre: nombre.into(),
            total_filas: filas,
            asientos_por_fila,
            asientos,
        }
    }

    /// Implementa el algoritmo de "Sugerir N" asientos contiguos en la misma fila.
    ///
    /// Si no encuentra `n` asientos contiguos en una misma fila, realiza fallback
    /// sugiriendo los primeros `n` asientos libres disponibles en el recinto.
    pub fn sugerir_asientos_contiguos(&self, n: usize) -> Option<Vec<u32>> {
        if n == 0 {
            return Some(Vec::new());
        }

        // Búsqueda prioritaria: racha de N asientos contiguos en la misma fila
        for fila in 1..=self.total_filas {
            let mut racha_actual = Vec::with_capacity(n);
            for asiento in self.asientos.iter().filter(|a| a.fila == fila) {
                if asiento.esta_libre() {
                    racha_actual.push(asiento.id);
                    if racha_actual.len() == n {
                        return Some(racha_actual);
                    }
                } else {
                    racha_actual.clear();
                }
            }
        }

        // Fallback: los primeros N asientos libres del recinto
        let libres: Vec<u32> = self
            .asientos
            .iter()
            .filter(|a| a.esta_libre())
            .map(|a| a.id)
            .take(n)
            .collect();

        if libres.len() == n {
            Some(libres)
        } else {
            None
        }
    }

    /// Marca temporalmente una lista de asientos como reservados para un cliente.
    pub fn reservar_temporalmente(
        &mut self,
        asientos_ids: &[u32],
        cliente_id: u32,
        expiracion_ms: u64,
    ) -> Result<(), String> {
        for &id in asientos_ids {
            let pos = (id as usize).checked_sub(1).ok_or("ID inválido")?;
            if let Some(asiento) = self.asientos.get(pos) {
                if !asiento.esta_libre() {
                    return Err(format!("El asiento #{} ya no se encuentra libre", id));
                }
            } else {
                return Err(format!("El asiento #{} no existe en este evento", id));
            }
        }

        for &id in asientos_ids {
            let pos = (id as usize) - 1;
            self.asientos[pos].estado = EstadoAsiento::ReservadoTemporal {
                cliente_id,
                timestamp_expiracion: expiracion_ms,
            };
        }

        Ok(())
    }
}
