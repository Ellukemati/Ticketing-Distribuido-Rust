//! Pruebas del cliente de carga contra servidores TCP reales: muchos clientes a la vez.

mod falsos;
mod roto;

use falsos::gestor_pagos_falso::GestorPagosFalso;
use falsos::servidor_async::{direccion_cerrada, estado_de_replica, servir, servir_compartida};
use roto::{Defecto, MotorReservaRoto};
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use tp_besteffort::compra::ResultadoCobro;
use tp_besteffort::concurrencia::{MotorDesacoplado, MotorMpsc, MotorMutex};
use tp_besteffort::dominio::{Evento, MotorReserva};
use tp_besteffort::protocolo::{ReservarRequestJson, RespuestaServidor, SolicitudCliente};
use tp_besteffort::red::{ClienteCarga, EscenarioCarga, ResultadoCarga, SesionCliente};

const CLIENTES: usize = 50;

fn evento(filas: u32, columnas: u32) -> Evento {
    Evento::nuevo(1, "Final", filas, columnas).expect("grilla válida")
}

fn motor_mutex(filas: u32, columnas: u32) -> Arc<dyn MotorReserva> {
    Arc::new(MotorMutex::nuevo(vec![evento(filas, columnas)]))
}

fn motor_mpsc(filas: u32, columnas: u32) -> Arc<dyn MotorReserva> {
    Arc::new(MotorMpsc::nuevo(vec![evento(filas, columnas)]))
}

fn motor_desacoplado(filas: u32, columnas: u32) -> Arc<dyn MotorReserva> {
    Arc::new(MotorDesacoplado::nuevo(vec![evento(filas, columnas)]))
}

/// Compra los `asientos` por la sesión y devuelve si la compra se confirmó.
fn comprar(sesion: &SesionCliente, asientos: &[u32]) -> bool {
    let solicitud = ReservarRequestJson::nuevo(1, asientos.to_vec(), 99);
    match sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(solicitud)) {
        RespuestaServidor::ResultadoReserva(respuesta) => respuesta.exito,
        otra => panic!("se esperaba un resultado de reserva, no {otra:?}"),
    }
}

/// Entradas vendidas del evento 1, según los analytics de la sesión.
fn vendidas(sesion: &SesionCliente) -> u64 {
    match sesion.procesar_solicitud(SolicitudCliente::ConsultarAnalytics) {
        RespuestaServidor::Analytics(a) => a.eventos[0].entradas_vendidas,
        otra => panic!("se esperaba analytics, no {otra:?}"),
    }
}

/// Entradas ingresadas del evento 1, según los analytics de la sesión.
fn ingresadas(sesion: &SesionCliente) -> u64 {
    match sesion.procesar_solicitud(SolicitudCliente::ConsultarAnalytics) {
        RespuestaServidor::Analytics(a) => a.eventos[0].ingresados,
        otra => panic!("se esperaba analytics, no {otra:?}"),
    }
}

fn misma_entrada_en(motor: Arc<dyn MotorReserva>) {
    let sesion = Arc::new(SesionCliente::nuevo(motor));
    let direccion = servir_compartida(Arc::clone(&sesion));

    let resultado = ClienteCarga::nuevo(direccion.to_string(), CLIENTES)
        .ejecutar(EscenarioCarga::MismaEntrada)
        .expect("prueba válida");

    assert_eq!(resultado.exitosos, 1, "{resultado:?}");
    assert_eq!(resultado.rechazados, CLIENTES - 1, "{resultado:?}");
    assert_eq!(resultado.errores, 0, "{resultado:?}");
    assert!(resultado.consistente());
    // El inventario coincide: se vendieron los 3 asientos una sola vez.
    assert_eq!(vendidas(&sesion), 3);
}

#[test]
fn con_mutex_de_50_clientes_por_los_mismos_asientos_solo_uno_compra() {
    misma_entrada_en(motor_mutex(2, 5));
}

#[test]
fn con_mpsc_de_50_clientes_por_los_mismos_asientos_solo_uno_compra() {
    misma_entrada_en(motor_mpsc(2, 5));
}

#[test]
fn con_desacoplado_de_50_clientes_por_los_mismos_asientos_solo_uno_compra() {
    misma_entrada_en(motor_desacoplado(2, 5));
}

#[test]
fn aunque_el_cobro_sea_lento_solo_uno_compra() {
    // Mientras el primero espera su cobro, su reserva retiene los asientos: los demás
    // chocan con ella en vez de cobrarse.
    let pagos = Arc::new(GestorPagosFalso::con_efecto(
        ResultadoCobro::Aprobado,
        || thread::sleep(Duration::from_millis(150)),
    ));
    let sesion = Arc::new(SesionCliente::nuevo(motor_mutex(2, 5)).con_pagos(pagos.clone()));
    let direccion = servir_compartida(Arc::clone(&sesion));

    let resultado = ClienteCarga::nuevo(direccion.to_string(), CLIENTES)
        .ejecutar(EscenarioCarga::MismaEntrada)
        .expect("prueba válida");

    assert_eq!(resultado.exitosos, 1, "{resultado:?}");
    assert!(resultado.consistente());
    // Solo se cobró una vez: a los rechazados no se les cobró nada.
    assert_eq!(pagos.cobros_recibidos().len(), 1);
}

#[test]
fn con_un_ticket_valido_de_50_molinetes_solo_uno_deja_entrar() {
    let sesion = Arc::new(SesionCliente::nuevo(motor_mutex(2, 5)));
    assert!(comprar(&sesion, &[1]));
    let direccion = servir_compartida(Arc::clone(&sesion));

    let resultado = ClienteCarga::nuevo(direccion.to_string(), CLIENTES)
        .ejecutar(EscenarioCarga::TicketRepetido)
        .expect("prueba válida");

    assert_eq!(resultado.exitosos, 1, "{resultado:?}");
    assert_eq!(resultado.rechazados, CLIENTES - 1);
    assert!(resultado.consistente());
    assert_eq!(ingresadas(&sesion), 1);
}

#[test]
fn un_ticket_que_no_existe_no_deja_entrar_a_nadie() {
    let direccion = servir(SesionCliente::nuevo(motor_mutex(2, 5)));
    let mut cliente = ClienteCarga::nuevo(direccion.to_string(), 20);
    cliente.ticket_id = String::from("EV1-S9-P9");

    let resultado = cliente
        .ejecutar(EscenarioCarga::TicketRepetido)
        .expect("prueba válida");

    assert_eq!((resultado.exitosos, resultado.rechazados), (0, 20));
    assert!(resultado.consistente());
}

#[test]
fn en_compras_distintas_todos_compran_y_el_inventario_coincide() {
    let sesion = Arc::new(SesionCliente::nuevo(motor_mutex(10, 20)));
    let direccion = servir_compartida(Arc::clone(&sesion));

    let resultado = ClienteCarga::nuevo(direccion.to_string(), 100)
        .ejecutar(EscenarioCarga::ComprasDistintas)
        .expect("prueba válida");

    assert_eq!(resultado.exitosos, 100, "{resultado:?}");
    assert!(resultado.consistente());
    assert_eq!(vendidas(&sesion), 100);
}

#[test]
fn si_hay_mas_clientes_que_asientos_sobran_rechazos_y_no_hay_sobreventa() {
    let sesion = Arc::new(SesionCliente::nuevo(motor_mutex(2, 5)));
    let direccion = servir_compartida(Arc::clone(&sesion));

    let resultado = ClienteCarga::nuevo(direccion.to_string(), 15)
        .ejecutar(EscenarioCarga::ComprasDistintas)
        .expect("prueba válida");

    assert_eq!((resultado.exitosos, resultado.rechazados), (10, 5));
    assert!(resultado.consistente());
    assert_eq!(vendidas(&sesion), 10);
}

#[test]
fn los_clientes_apuntados_a_una_replica_siguen_al_lider() {
    let sesion_lider = Arc::new(SesionCliente::nuevo(motor_mutex(2, 5)));
    let lider = servir_compartida(Arc::clone(&sesion_lider));
    let estado = estado_de_replica(Some(lider.port()));
    let replica = servir(SesionCliente::nuevo(motor_mutex(2, 5)).con_cluster(estado));

    let resultado = ClienteCarga::nuevo(replica.to_string(), 30)
        .ejecutar(EscenarioCarga::MismaEntrada)
        .expect("prueba válida");

    assert_eq!(
        (resultado.exitosos, resultado.errores),
        (1, 0),
        "{resultado:?}"
    );
    // La compra se hizo en el líder, no en la réplica.
    assert_eq!(vendidas(&sesion_lider), 3);
}

#[test]
fn con_el_nodo_caido_todos_son_errores_y_no_es_consistente() {
    let cliente = ClienteCarga::nuevo(direccion_cerrada().to_string(), 10);

    let resultado = cliente
        .ejecutar(EscenarioCarga::MismaEntrada)
        .expect("prueba válida");

    assert_eq!((resultado.exitosos, resultado.errores), (0, 10));
    assert!(!resultado.consistente());
    assert!(resultado
        .primer_error
        .as_deref()
        .is_some_and(|e| e.contains("No se pudo conectar")));
}

#[test]
fn rechaza_configuraciones_invalidas() {
    let sin_clientes = ClienteCarga::nuevo("127.0.0.1:1", 0);
    assert!(sin_clientes.ejecutar(EscenarioCarga::MismaEntrada).is_err());

    let mut sin_asientos = ClienteCarga::nuevo("127.0.0.1:1", 5);
    sin_asientos.asientos.clear();
    assert!(sin_asientos.ejecutar(EscenarioCarga::MismaEntrada).is_err());
}

/// El cliente tiene que denunciar un sistema defectuoso: con un molinete que comprueba y marca
/// el ticket en dos pasos, varios clientes pasan con el mismo ticket.
#[test]
fn detecta_un_molinete_que_deja_entrar_dos_veces_con_el_mismo_ticket() {
    let motor =
        MotorReservaRoto::con_ventana(Defecto::ValidarNoAtomico, Duration::from_millis(200));
    motor.agregar_evento(evento(2, 5)).expect("evento");
    motor.reservar_asientos(1, &[1], 1, 0).expect("reserva");
    motor.confirmar_reserva(1, 1).expect("confirmación");
    let direccion = servir(SesionCliente::nuevo(Arc::new(motor)));

    let resultado = ClienteCarga::nuevo(direccion.to_string(), 20)
        .ejecutar(EscenarioCarga::TicketRepetido)
        .expect("prueba válida");

    assert!(resultado.exitosos > 1, "{resultado:?}");
    assert!(!resultado.consistente());
    assert!(resultado.formatear().contains("INCONSISTENTE"));
}

fn resultado_de(escenario: EscenarioCarga, exitosos: usize, errores: usize) -> ResultadoCarga {
    ResultadoCarga {
        escenario,
        clientes: 10,
        exitosos,
        rechazados: 10 - exitosos - errores,
        errores,
        duracion: Duration::from_millis(40),
        latencia_p50: Duration::from_millis(12),
        latencia_p99: Duration::from_millis(38),
        primer_error: None,
        tope_exitos: None,
    }
}

#[test]
fn el_veredicto_depende_del_tope_de_exitos_y_de_los_errores() {
    use EscenarioCarga::{ComprasDistintas, MismaEntrada, TicketRepetido};
    assert!(resultado_de(MismaEntrada, 1, 0).consistente());
    assert!(resultado_de(MismaEntrada, 0, 0).consistente());
    assert!(!resultado_de(MismaEntrada, 2, 0).consistente());
    assert!(!resultado_de(TicketRepetido, 2, 0).consistente());
    assert!(!resultado_de(MismaEntrada, 1, 1).consistente());
    assert!(resultado_de(ComprasDistintas, 10, 0).consistente());
    assert!(!resultado_de(ComprasDistintas, 9, 1).consistente());
}

#[test]
fn el_texto_muestra_los_conteos_y_el_veredicto() {
    let texto = resultado_de(EscenarioCarga::MismaEntrada, 1, 0).formatear();

    assert!(texto.contains("Clientes simultáneos: 10"), "{texto}");
    assert!(texto.contains("Exitosos:             1"), "{texto}");
    assert!(texto.contains("Rechazados:           9"), "{texto}");
    assert!(texto.contains("CONSISTENTE: 1 de 10 lo logró"), "{texto}");
    assert!(texto.contains("sin sobreventa"), "{texto}");
    // El veredicto del molinete habla de reingresos, no de sobreventa.
    let molinete = resultado_de(EscenarioCarga::TicketRepetido, 1, 0).formatear();
    assert!(molinete.contains("sin reingresos"), "{molinete}");
    assert!(!molinete.contains("sobreventa"), "{molinete}");
    assert!(resultado_de(EscenarioCarga::MismaEntrada, 3, 0)
        .formatear()
        .contains("INCONSISTENTE"));
}

#[test]
fn los_escenarios_se_interpretan_desde_la_linea_de_comandos() {
    for escenario in [
        EscenarioCarga::MismaEntrada,
        EscenarioCarga::TicketRepetido,
        EscenarioCarga::ComprasDistintas,
        EscenarioCarga::ComprasAleatorias,
    ] {
        assert_eq!(
            EscenarioCarga::desde_texto(escenario.nombre()),
            Ok(escenario)
        );
    }
    assert!(EscenarioCarga::desde_texto("otro").is_err());
}

#[test]
fn compras_aleatorias_no_vende_mas_que_la_capacidad() {
    let direccion = servir(SesionCliente::nuevo(motor_mutex(2, 5)));
    let capacidad = 10_u32;
    let mut cliente = ClienteCarga::nuevo(direccion.to_string(), 40);
    cliente.capacidad = capacidad;
    cliente.semilla = 42;

    let resultado = cliente
        .ejecutar(EscenarioCarga::ComprasAleatorias)
        .expect("prueba válida");

    assert_eq!(resultado.tope_exitos, Some(capacidad as usize));
    assert!(resultado.exitosos <= capacidad as usize, "{resultado:?}");
    assert_eq!(resultado.errores, 0, "{resultado:?}");
    assert!(resultado.consistente(), "{resultado:?}");
    assert!(resultado.rechazados > 0, "{resultado:?}");
}

#[test]
fn el_binario_corre_el_escenario_y_termina_con_codigo_cero_si_es_consistente() {
    let direccion = servir(SesionCliente::nuevo(motor_mutex(2, 5)));

    let salida = Command::new(env!("CARGO_BIN_EXE_cliente_carga"))
        .args([
            "--escenario",
            "misma-entrada",
            "--clientes",
            "20",
            "--direccion",
        ])
        .arg(direccion.to_string())
        .output()
        .expect("ejecutar el binario");

    let texto = String::from_utf8_lossy(&salida.stdout);
    assert!(salida.status.success(), "{salida:?}");
    assert!(texto.contains("Exitosos:             1"), "{texto}");
    assert!(texto.contains("CONSISTENTE"), "{texto}");
}

#[test]
fn el_binario_termina_con_codigo_uno_si_no_hay_nodo() {
    let salida = Command::new(env!("CARGO_BIN_EXE_cliente_carga"))
        .args([
            "--escenario",
            "misma-entrada",
            "--clientes",
            "5",
            "--direccion",
        ])
        .arg(direccion_cerrada().to_string())
        .output()
        .expect("ejecutar el binario");

    assert_eq!(salida.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&salida.stdout).contains("INCONSISTENTE"));
}

#[test]
fn el_binario_rechaza_argumentos_invalidos_con_codigo_dos() {
    for args in [
        vec!["--clientes", "10"],
        vec!["--escenario", "inexistente"],
        vec!["--escenario", "misma-entrada", "--clientes", "mucho"],
        vec!["--escenario", "misma-entrada", "--asientos", "1,a"],
    ] {
        let salida = Command::new(env!("CARGO_BIN_EXE_cliente_carga"))
            .args(&args)
            .output()
            .expect("ejecutar el binario");

        assert_eq!(salida.status.code(), Some(2), "{args:?}");
    }
}
