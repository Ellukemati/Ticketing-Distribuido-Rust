//! Reporte impositivo mensual de operaciones de pago agrupadas por estado final.

use crate::persistencia::error_persistencia::ErrorPersistencia;
use crate::persistencia::resumen_estado_pago::ResumenEstadoPago;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

/// Reporte consolidado del proceso batch mensual (operaciones de pago por estado final).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReporteMensual {
    /// Período reportado (ej. `2026-11` o `todos`).
    pub periodo: String,
    /// Cantidad de archivos de pagos procesados.
    pub archivos_procesados: usize,
    /// Cantidad total de operaciones de pago procesadas.
    pub operaciones_totales: u64,
    /// Suma total de montos de todas las operaciones procesadas.
    pub monto_total_general: u64,
    /// Totales agrupados por estado (`Aprobado`, `Rechazado`, `ErrorServicio`).
    pub por_estado: BTreeMap<String, ResumenEstadoPago>,
}

impl ReporteMensual {
    /// Crea un reporte mensual vacío para el período indicado.
    pub fn vacio(periodo: impl Into<String>) -> Self {
        Self {
            periodo: periodo.into(),
            archivos_procesados: 0,
            operaciones_totales: 0,
            monto_total_general: 0,
            por_estado: BTreeMap::new(),
        }
    }

    /// Incorpora los totales de otro reporte parcial (fase Reduce del procesamiento paralelo).
    pub fn combinar(&mut self, parcial: Self) {
        self.archivos_procesados += parcial.archivos_procesados;
        self.operaciones_totales = self
            .operaciones_totales
            .saturating_add(parcial.operaciones_totales);
        self.monto_total_general = self
            .monto_total_general
            .saturating_add(parcial.monto_total_general);

        for (estado, resumen) in parcial.por_estado {
            self.por_estado
                .entry(estado)
                .and_modify(|actual| actual.acumular(&resumen))
                .or_insert(resumen);
        }
    }

    /// Genera una representación legible para salida estándar (CLI).
    pub fn formatear_resumen(&self) -> String {
        let mut salida = String::new();
        salida.push_str("=== REPORTE BATCH MENSUAL (PAGOS POR ESTADO) ===\n");
        salida.push_str(&format!("Período: {}\n", self.periodo));
        salida.push_str(&format!(
            "Archivos procesados: {}\n",
            self.archivos_procesados
        ));
        salida.push_str(&format!(
            "Operaciones totales: {}\n",
            self.operaciones_totales
        ));
        salida.push_str(&format!(
            "Monto total procesado: ${}\n",
            self.monto_total_general
        ));
        if !self.por_estado.is_empty() {
            salida.push_str("Desglose por estado final:\n");
            for (estado, resumen) in &self.por_estado {
                salida.push_str(&format!(
                    "  - {}: {} operaciones | ${}\n",
                    estado, resumen.cantidad_operaciones, resumen.monto_total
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
        let mut contenido = String::from("periodo,estado,cantidad_operaciones,monto_total\n");
        for (estado, resumen) in &self.por_estado {
            contenido.push_str(&format!(
                "{},{},{},{}\n",
                self.periodo, estado, resumen.cantidad_operaciones, resumen.monto_total
            ));
        }
        contenido.push_str(&format!(
            "{},TOTAL,{},{}\n",
            self.periodo, self.operaciones_totales, self.monto_total_general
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
