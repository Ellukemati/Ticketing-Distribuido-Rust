//! Pruebas de la conversión de un instante Unix a fecha del calendario en UTC.

use tp_besteffort::persistencia::FechaUtc;

/// Fechas de referencia calculadas con `datetime` de Python: (milisegundos, fecha ISO).
const REFERENCIAS: [(u64, &str); 8] = [
    (0, "1970-01-01"),
    (951_782_400_000, "2000-02-29"),
    (1_700_000_000_000, "2023-11-14"),
    (1_704_067_199_000, "2023-12-31"),
    (1_704_067_200_000, "2024-01-01"),
    (1_709_208_000_000, "2024-02-29"),
    (4_107_542_400_000, "2100-03-01"),
    (1_795_404_600_000, "2026-11-23"),
];

#[test]
fn convierte_las_fechas_de_referencia() {
    for (ms, esperada) in REFERENCIAS {
        assert_eq!(FechaUtc::desde_ms(ms).fecha_iso(), esperada, "ms = {ms}");
    }
}

#[test]
fn el_dia_cambia_justo_a_la_medianoche_utc() {
    assert_eq!(
        FechaUtc::desde_ms(1_704_067_199_999).fecha_iso(),
        "2023-12-31"
    );
    assert_eq!(
        FechaUtc::desde_ms(1_704_067_200_000).fecha_iso(),
        "2024-01-01"
    );
}

#[test]
fn el_periodo_es_anio_y_mes_con_ceros() {
    assert_eq!(FechaUtc::desde_ms(0).periodo_iso(), "1970-01");
    assert_eq!(
        FechaUtc::desde_ms(1_795_404_600_000).periodo_iso(),
        "2026-11"
    );
}

#[test]
fn avanza_un_dia_por_cada_dia_durante_cuatro_anios() {
    // Recorre un ciclo bisiesto completo y compara cada día con el anterior: nunca debe
    // retroceder ni saltar más de un día, y el calendario tiene que sumar 1461 días.
    let dia_ms = 86_400_000;
    let mut anterior = FechaUtc::desde_ms(0);
    let mut cambios_de_mes = 0;
    for dia in 1..=1_461u64 {
        let fecha = FechaUtc::desde_ms(dia * dia_ms);
        if fecha.mes != anterior.mes {
            cambios_de_mes += 1;
            assert_eq!(fecha.dia, 1, "un mes nuevo arranca el día 1: {fecha:?}");
        } else {
            assert_eq!(fecha.dia, anterior.dia + 1, "{anterior:?} -> {fecha:?}");
        }
        assert!((1..=12).contains(&fecha.mes) && (1..=31).contains(&fecha.dia));
        anterior = fecha;
    }
    assert_eq!(cambios_de_mes, 48);
    assert_eq!(anterior.fecha_iso(), "1974-01-01");
}
