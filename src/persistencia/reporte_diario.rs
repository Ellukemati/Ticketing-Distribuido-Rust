//! Reporte impositivo diario de ventas concretadas.

use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::resumen_evento_diario::ResumenEventoDiario;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

/// Reporte consolidado del proceso batch diario (ventas concretadas por evento y totales).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReporteDiario {
    /// Fecha o filtro reportado (ej. `2026-11-22` o `todas`).
    pub fecha: String,
    /// Cantidad de archivos de log procesados.
    pub archivos_procesados: usize,
    /// Cantidad total de ventas confirmadas.
    pub ventas_totales: u64,
    /// Cantidad total de entradas vendidas.
    pub entradas_totales: u64,
    /// Recaudación total consolidada.
    pub recaudacion_total: u64,
    /// Desglose ordenado por `evento_id`.
    pub por_evento: BTreeMap<u32, ResumenEventoDiario>,
}

impl ReporteDiario {
    /// Crea un reporte diario vacío para la fecha indicada.
    pub fn vacio(fecha: impl Into<String>) -> Self {
        Self {
            fecha: fecha.into(),
            archivos_procesados: 0,
            ventas_totales: 0,
            entradas_totales: 0,
            recaudacion_total: 0,
            por_evento: BTreeMap::new(),
        }
    }

    /// Incorpora los totales de otro reporte parcial (fase Reduce del procesamiento paralelo).
    pub fn combinar(&mut self, parcial: Self) {
        self.archivos_procesados += parcial.archivos_procesados;
        self.ventas_totales = self.ventas_totales.saturating_add(parcial.ventas_totales);
        self.entradas_totales = self
            .entradas_totales
            .saturating_add(parcial.entradas_totales);
        self.recaudacion_total = self
            .recaudacion_total
            .saturating_add(parcial.recaudacion_total);

        for (evento_id, resumen) in parcial.por_evento {
            self.por_evento
                .entry(evento_id)
                .and_modify(|actual| actual.acumular(&resumen))
                .or_insert(resumen);
        }
    }

    /// Genera una representación legible para salida estándar (CLI).
    pub fn formatear_resumen(&self) -> String {
        let mut salida = String::new();
        salida.push_str("=== REPORTE BATCH DIARIO (VENTAS CONCRETADAS) ===\n");
        salida.push_str(&format!("Fecha: {}\n", self.fecha));
        salida.push_str(&format!(
            "Archivos procesados: {}\n",
            self.archivos_procesados
        ));
        salida.push_str(&format!("Ventas concretadas: {}\n", self.ventas_totales));
        salida.push_str(&format!("Entradas vendidas: {}\n", self.entradas_totales));
        salida.push_str(&format!("Recaudación total: ${}\n", self.recaudacion_total));
        if !self.por_evento.is_empty() {
            salida.push_str("Detalle por evento:\n");
            for resumen in self.por_evento.values() {
                salida.push_str(&format!(
                    "  - Evento #{}: {} ventas | {} entradas | ${}\n",
                    resumen.evento_id,
                    resumen.ventas_concretadas,
                    resumen.entradas_vendidas,
                    resumen.recaudacion_total
                ));
            }
        }
        salida
    }

    /// Exporta el reporte en formato CSV a `ruta`.
    pub fn exportar_csv(&self, ruta: impl AsRef<Path>) -> Result<(), ErrorPersistencia> {
        let ruta = ruta.as_ref();
        if let Some(padre) = ruta.parent() {
            if !padre.as_os_str().is_empty() {
                fs::create_dir_all(padre)?;
            }
        }
        let mut contenido = String::from(
            "fecha,evento_id,ventas_concretadas,entradas_vendidas,recaudacion_total\n",
        );
        for resumen in self.por_evento.values() {
            contenido.push_str(&format!(
                "{},{},{},{},{}\n",
                self.fecha,
                resumen.evento_id,
                resumen.ventas_concretadas,
                resumen.entradas_vendidas,
                resumen.recaudacion_total
            ));
        }
        contenido.push_str(&format!(
            "{},TOTAL,{},{},{}\n",
            self.fecha, self.ventas_totales, self.entradas_totales, self.recaudacion_total
        ));
        fs::write(ruta, contenido)?;
        Ok(())
    }

    /// Exporta el reporte en formato JSON legible a `ruta`.
    pub fn exportar_json(&self, ruta: impl AsRef<Path>) -> Result<(), ErrorPersistencia> {
        let ruta = ruta.as_ref();
        if let Some(padre) = ruta.parent() {
            if !padre.as_os_str().is_empty() {
                fs::create_dir_all(padre)?;
            }
        }
        let contenido = serde_json::to_string_pretty(self)?;
        fs::write(ruta, contenido)?;
        Ok(())
    }
}
