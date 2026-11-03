//! Pruebas de "Sugerir N": contigüidad, fallback y errores.
//!
//! Salvo que se indique otra cosa, usan una grilla de 2x4 (ids 1-4 en la fila 1
//! y 5-8 en la fila 2). Los asientos se ocupan vendiéndolos con la API pública.

use tp_besteffort::dominio::{ErrorReserva, Evento, Sugerencia, TipoSugerencia};

const TTL: u64 = 1000;

fn evento(filas: u32, columnas: u32) -> Evento {
    Evento::nuevo(1, "Test", filas, columnas).expect("grilla válida")
}

fn vender(evento: &mut Evento, pedido: u64, ids: &[u32]) {
    evento.reservar(pedido, ids, 0, TTL).expect("reserva");
    evento.confirmar(pedido).expect("confirmación");
}

fn sugerir(evento: &Evento, n: usize) -> Sugerencia {
    evento.sugerir_asientos(n, 0).expect("sugerencia")
}

#[test]
fn s1_grilla_libre_sugiere_el_inicio_de_la_primera_fila() {
    let evento = evento(5, 10);

    let sugerencia = sugerir(&evento, 3);

    assert_eq!(sugerencia.asientos, vec![1, 2, 3]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::Contigua);
}

#[test]
fn s2_salta_a_la_fila_siguiente_si_la_primera_no_alcanza() {
    let mut evento = evento(2, 4);
    vender(&mut evento, 1, &[2, 3]);

    let sugerencia = sugerir(&evento, 3);

    assert_eq!(sugerencia.asientos, vec![5, 6, 7]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::Contigua);
}

#[test]
fn s3_una_racha_rota_se_reinicia() {
    let mut evento = evento(2, 4);
    vender(&mut evento, 1, &[2]);

    let sugerencia = sugerir(&evento, 2);

    assert_eq!(sugerencia.asientos, vec![3, 4]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::Contigua);
}

#[test]
fn s5_n_igual_al_ancho_de_la_fila_usa_la_fila_completa() {
    let evento = evento(2, 4);

    let sugerencia = sugerir(&evento, 4);

    assert_eq!(sugerencia.asientos, vec![1, 2, 3, 4]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::Contigua);
}

#[test]
fn s6_n_mayor_al_ancho_de_la_fila_cae_al_fallback() {
    let evento = evento(2, 4);

    let sugerencia = sugerir(&evento, 5);

    assert_eq!(sugerencia.asientos, vec![1, 2, 3, 4, 5]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::NoContigua);
}

#[test]
fn s7_sin_racha_suficiente_devuelve_los_primeros_libres_como_no_contiguos() {
    let mut evento = evento(2, 4);
    // Libres: 1, 3, 4, 5, 7, 8. La racha más larga es de 2.
    vender(&mut evento, 1, &[2, 6]);

    let sugerencia = sugerir(&evento, 3);

    assert_eq!(sugerencia.asientos, vec![1, 3, 4]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::NoContigua);
}

#[test]
fn s8_pocos_libres_es_un_error() {
    let mut evento = evento(2, 4);
    vender(&mut evento, 1, &[1, 2, 3, 4, 5, 6]);

    assert_eq!(
        evento.sugerir_asientos(3, 0),
        Err(ErrorReserva::SinDisponibilidad(3))
    );
    // Con exactamente los libres que quedan sí alcanza.
    assert_eq!(sugerir(&evento, 2).asientos, vec![7, 8]);
}

#[test]
fn s9_cantidad_cero_es_invalida() {
    let evento = evento(2, 4);

    assert_eq!(
        evento.sugerir_asientos(0, 0),
        Err(ErrorReserva::CantidadInvalida)
    );
}

#[test]
fn s9b_cantidad_enorme_no_entra_en_panico_y_no_hay_disponibilidad() {
    let evento = evento(2, 4);

    assert_eq!(
        evento.sugerir_asientos(usize::MAX, 0),
        Err(ErrorReserva::SinDisponibilidad(usize::MAX))
    );
    assert_eq!(
        evento.sugerir_asientos(9, 0),
        Err(ErrorReserva::SinDisponibilidad(9))
    );
}

#[test]
fn s9c_pedir_todos_los_asientos_libres_es_valido() {
    let evento = evento(2, 4);

    let sugerencia = sugerir(&evento, 8);

    assert_eq!(sugerencia.asientos, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::NoContigua);
}

#[test]
fn s10_sugerir_no_modifica_el_evento() {
    let evento = evento(2, 4);

    let primera = sugerir(&evento, 3);
    let segunda = sugerir(&evento, 3);

    assert_eq!(primera, segunda);
    assert_eq!(evento.contar_por_estado(0), (8, 0, 0));
}

#[test]
fn s11_desempate_menor_fila_y_menor_columna() {
    let mut una_fila = evento(1, 8);
    vender(&mut una_fila, 1, &[4]);
    // Rachas: 1-3 y 5-8. Con N=2 gana la de la izquierda aunque haya una más justa.
    assert_eq!(sugerir(&una_fila, 2).asientos, vec![1, 2]);
    // Con N=4 solo entra la de la derecha.
    assert_eq!(sugerir(&una_fila, 4).asientos, vec![5, 6, 7, 8]);

    let mut dos_filas = evento(2, 4);
    vender(&mut dos_filas, 1, &[1]);
    // La fila 1 tiene una racha de 3 (2-4) y la fila 2 también: gana la fila 1.
    assert_eq!(sugerir(&dos_filas, 3).asientos, vec![2, 3, 4]);
}

#[test]
fn s12_fin_de_una_fila_e_inicio_de_la_siguiente_no_son_contiguos() {
    let mut evento = evento(2, 4);
    // Quedan libres solo el 4 (fin de la fila 1) y el 5 (inicio de la fila 2).
    vender(&mut evento, 1, &[1, 2, 3, 6, 7, 8]);

    let sugerencia = sugerir(&evento, 2);

    assert_eq!(sugerencia.asientos, vec![4, 5]);
    assert_eq!(sugerencia.tipo, TipoSugerencia::NoContigua);
}

#[test]
fn s13_los_asientos_con_reserva_vigente_no_se_sugieren() {
    let mut evento = evento(2, 4);
    evento.reservar(1, &[1, 2], 0, TTL).expect("reserva");

    assert_eq!(
        evento
            .sugerir_asientos(2, 500)
            .expect("sugerencia")
            .asientos,
        vec![3, 4]
    );
}
