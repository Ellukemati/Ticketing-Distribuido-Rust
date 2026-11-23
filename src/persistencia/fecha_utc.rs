//! Fecha del calendario en UTC calculada desde un instante Unix, sin crates externos.

/// Día del calendario (UTC) al que pertenece un instante, para nombrar los logs impositivos.
///
/// La biblioteca estándar no trae calendario, así que se convierte con el algoritmo de días
/// civiles de Howard Hinnant, válido para todo el calendario gregoriano.
///
/// Es UTC y no hora local: una venta de las 22:00 en Argentina (UTC-3) cae al día siguiente.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FechaUtc {
    /// Año.
    pub anio: u64,
    /// Mes, de 1 a 12.
    pub mes: u64,
    /// Día del mes, de 1 a 31.
    pub dia: u64,
}

/// Milisegundos que dura un día.
const MS_POR_DIA: u64 = 86_400_000;

impl FechaUtc {
    /// Calcula la fecha del instante `ms`, en milisegundos desde la época Unix.
    pub fn desde_ms(ms: u64) -> Self {
        // Se desplaza el origen al 1 de marzo del año 0, donde el año arranca en marzo y el
        // día bisiesto queda al final: así todos los ciclos tienen la misma forma.
        let dias = ms / MS_POR_DIA + 719_468;
        let era = dias / 146_097;
        let dia_de_era = dias - era * 146_097;
        let anio_de_era =
            (dia_de_era - dia_de_era / 1_460 + dia_de_era / 36_524 - dia_de_era / 146_096) / 365;
        let dia_del_anio = dia_de_era - (365 * anio_de_era + anio_de_era / 4 - anio_de_era / 100);
        let mes_desde_marzo = (5 * dia_del_anio + 2) / 153;
        let dia = dia_del_anio - (153 * mes_desde_marzo + 2) / 5 + 1;
        let mes = if mes_desde_marzo < 10 {
            mes_desde_marzo + 3
        } else {
            mes_desde_marzo - 9
        };
        let anio = anio_de_era + era * 400 + u64::from(mes <= 2);
        Self { anio, mes, dia }
    }

    /// Fecha en formato `YYYY-MM-DD`.
    pub fn fecha_iso(&self) -> String {
        format!("{:04}-{:02}-{:02}", self.anio, self.mes, self.dia)
    }

    /// Período mensual en formato `YYYY-MM`.
    pub fn periodo_iso(&self) -> String {
        format!("{:04}-{:02}", self.anio, self.mes)
    }
}
