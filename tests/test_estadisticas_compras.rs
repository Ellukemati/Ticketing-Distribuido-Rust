//! Pruebas de los contadores en vivo de compras y del registro que reparte avisos.

mod falsos;

use falsos::registro_compras_falso::{Aviso, RegistroComprasFalso};
use std::sync::{Arc, Barrier};
use std::thread;
use tp_besteffort::compra::{
    EstadisticasCompras, RegistroCompras, RegistroComprasMultiple, ResultadoCobro, ResumenCompras,
    SolicitudCompra,
};
use tp_besteffort::dominio::Ticket;

const MONTO: u64 = 1500;

fn solicitud(pedido: u64) -> SolicitudCompra {
    SolicitudCompra::nuevo(pedido, 1, vec![1, 2], 7, MONTO)
}

fn rechazado() -> ResultadoCobro {
    ResultadoCobro::Rechazado {
        motivo: String::from("sin fondos"),
    }
}

fn incierto() -> ResultadoCobro {
    ResultadoCobro::Incierto {
        motivo: String::from("timeout"),
    }
}

fn tickets(pedido: u64) -> Vec<Ticket> {
    vec![Ticket::emitir(1, 1, pedido), Ticket::emitir(1, 2, pedido)]
}

#[test]
fn arranca_en_cero() {
    assert_eq!(
        EstadisticasCompras::default().resumen(),
        ResumenCompras::default()
    );
}

#[test]
fn cuenta_cada_cobro_segun_su_resultado_y_cada_venta() {
    let estadisticas = EstadisticasCompras::default();

    estadisticas.cobro_resuelto(&solicitud(1), &ResultadoCobro::Aprobado, 0);
    estadisticas.venta_confirmada(&solicitud(1), &tickets(1), 0);
    estadisticas.cobro_resuelto(&solicitud(2), &rechazado(), 0);
    estadisticas.cobro_resuelto(&solicitud(3), &incierto(), 0);
    estadisticas.cobro_resuelto(&solicitud(4), &rechazado(), 0);

    assert_eq!(
        estadisticas.resumen(),
        ResumenCompras {
            cobros_aprobados: 1,
            cobros_rechazados: 2,
            cobros_inciertos: 1,
            ventas_confirmadas: 1,
            entradas_vendidas: 2,
            recaudacion: MONTO,
        }
    );
}

/// Muchos hilos informando a la vez: ningún incremento se pierde, porque cada contador es atómico.
#[test]
fn los_contadores_no_pierden_avisos_con_hilos_concurrentes() {
    const HILOS: usize = 16;
    const COMPRAS_POR_HILO: u64 = 500;
    let estadisticas = EstadisticasCompras::default();
    let barrera = Barrier::new(HILOS);

    thread::scope(|s| {
        for hilo in 0..HILOS {
            let (estadisticas, barrera) = (&estadisticas, &barrera);
            s.spawn(move || {
                barrera.wait();
                for compra in 0..COMPRAS_POR_HILO {
                    let pedido = hilo as u64 * COMPRAS_POR_HILO + compra;
                    let solicitud = solicitud(pedido);
                    if compra.is_multiple_of(2) {
                        estadisticas.cobro_resuelto(&solicitud, &ResultadoCobro::Aprobado, 0);
                        estadisticas.venta_confirmada(&solicitud, &tickets(pedido), 0);
                    } else {
                        estadisticas.cobro_resuelto(&solicitud, &rechazado(), 0);
                    }
                }
            });
        }
    });

    let total = HILOS as u64 * COMPRAS_POR_HILO;
    let resumen = estadisticas.resumen();
    assert_eq!(resumen.cobros_aprobados, total / 2);
    assert_eq!(resumen.cobros_rechazados, total / 2);
    assert_eq!(resumen.ventas_confirmadas, total / 2);
    assert_eq!(resumen.entradas_vendidas, total);
    assert_eq!(resumen.recaudacion, total / 2 * MONTO);
}

#[test]
fn el_registro_multiple_avisa_a_todos_en_el_orden_dado() {
    let primero = Arc::new(RegistroComprasFalso::default());
    let segundo = Arc::new(RegistroComprasFalso::default());
    let estadisticas = Arc::new(EstadisticasCompras::default());
    let multiple = RegistroComprasMultiple::nuevo(vec![
        Arc::clone(&primero) as Arc<dyn RegistroCompras>,
        Arc::clone(&estadisticas) as Arc<dyn RegistroCompras>,
        Arc::clone(&segundo) as Arc<dyn RegistroCompras>,
    ]);

    multiple.cobro_resuelto(&solicitud(1), &ResultadoCobro::Aprobado, 10);
    multiple.venta_confirmada(&solicitud(1), &tickets(1), 11);

    let esperados = vec![
        Aviso::Cobro(1, ResultadoCobro::Aprobado, 10),
        Aviso::Venta(1, vec![1, 2], 11),
    ];
    assert_eq!(primero.avisos(), esperados);
    assert_eq!(segundo.avisos(), esperados);
    assert_eq!(estadisticas.resumen().ventas_confirmadas, 1);
}

#[test]
fn el_registro_multiple_sin_registros_no_hace_nada() {
    let vacio = RegistroComprasMultiple::nuevo(Vec::new());

    vacio.cobro_resuelto(&solicitud(1), &ResultadoCobro::Aprobado, 0);
    vacio.venta_confirmada(&solicitud(1), &tickets(1), 0);
}
