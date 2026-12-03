//! Pruebas de `CacheAnalytics`: foto inicial, reutilización dentro del TTL, refresco de turno
//! único bajo concurrencia, recuperación ante pánico e integración con `SesionCliente`.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;
use tp_besteffort::concurrencia::{CacheAnalytics, MotorMutex};
use tp_besteffort::dominio::{
    ErrorReserva, Evento, MotorReserva, PedidoId, ResultadoReserva, ResumenEvento, Sugerencia,
    Ticket,
};
use tp_besteffort::protocolo::{ReservarRequestJson, RespuestaServidor, SolicitudCliente};
use tp_besteffort::red::SesionCliente;

const EVENTO: u32 = 1;
const AHORA: u64 = 1_000;

/// Motor contador de llamadas a `listar_eventos`, con pausa y pánico opcionales para probar
/// concurrencia del refresco perezoso.
struct MotorContado {
    interno: MotorMutex,
    llamadas_listar: AtomicUsize,
    pausa_listar: Duration,
    entrar_en_panico: AtomicBool,
}

impl MotorContado {
    fn nuevo(pausa_listar: Duration) -> Arc<Self> {
        let evento = Evento::nuevo(EVENTO, "Final", 2, 5).expect("grilla válida");
        Arc::new(Self {
            interno: MotorMutex::nuevo(vec![evento]),
            llamadas_listar: AtomicUsize::new(0),
            pausa_listar,
            entrar_en_panico: AtomicBool::new(false),
        })
    }

    fn llamadas(&self) -> usize {
        self.llamadas_listar.load(Ordering::SeqCst)
    }
}

impl MotorReserva for MotorContado {
    fn listar_eventos(&self, ahora: u64) -> Result<Vec<ResumenEvento>, ErrorReserva> {
        self.llamadas_listar.fetch_add(1, Ordering::SeqCst);
        if self.entrar_en_panico.swap(false, Ordering::SeqCst) {
            panic!("falla simulada en listar_eventos");
        }
        if !self.pausa_listar.is_zero() {
            thread::sleep(self.pausa_listar);
        }
        self.interno.listar_eventos(ahora)
    }

    fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
        ahora: u64,
    ) -> Result<Sugerencia, ErrorReserva> {
        self.interno.sugerir_asientos(evento_id, cantidad, ahora)
    }

    fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        pedido: PedidoId,
        ahora: u64,
    ) -> Result<ResultadoReserva, ErrorReserva> {
        self.interno
            .reservar_asientos(evento_id, asientos, pedido, ahora)
    }

    fn confirmar_reserva(
        &self,
        evento_id: u32,
        pedido: PedidoId,
    ) -> Result<Vec<Ticket>, ErrorReserva> {
        self.interno.confirmar_reserva(evento_id, pedido)
    }

    fn liberar_reserva(&self, evento_id: u32, pedido: PedidoId) -> Result<(), ErrorReserva> {
        self.interno.liberar_reserva(evento_id, pedido)
    }

    fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, ErrorReserva> {
        self.interno
            .validar_ingreso(evento_id, ticket_id, molinete_id)
    }
}

#[test]
fn toma_primera_foto_sincrona_y_sirve_lecturas_sin_tocar_el_motor_dentro_del_ttl() {
    let motor = MotorContado::nuevo(Duration::ZERO);
    let cache = CacheAnalytics::nuevo(Arc::clone(&motor) as _, Duration::from_secs(5), AHORA);

    assert_eq!(motor.llamadas(), 1, "primera foto síncrona al arrancar");

    let foto_inicial = cache.obtener(AHORA).expect("foto inicial");
    assert_eq!(foto_inicial.resumenes[0].vendidos, 0);

    // Una venta ocurre en el motor, pero dentro del TTL los lectores leen la foto cacheada.
    motor.reservar_asientos(EVENTO, &[1, 2], 1, AHORA).unwrap();
    motor.confirmar_reserva(EVENTO, 1).unwrap();

    for _ in 0..50 {
        let foto = cache.obtener(AHORA).expect("foto cacheada");
        assert!(Arc::ptr_eq(&foto.resumenes, &foto_inicial.resumenes));
        assert_eq!(foto.resumenes[0].vendidos, 0);
    }
    assert_eq!(motor.llamadas(), 1, "ninguna lectura tocó el motor");
}

#[test]
fn al_vencer_el_ttl_un_solo_lector_refresca_y_los_demas_no_se_bloquean() {
    const LECTORES: usize = 16;
    let motor = MotorContado::nuevo(Duration::from_millis(60));
    let cache = CacheAnalytics::nuevo(Arc::clone(&motor) as _, Duration::from_millis(30), AHORA);
    assert_eq!(motor.llamadas(), 1);

    motor
        .reservar_asientos(EVENTO, &[1, 2, 3], 1, AHORA)
        .unwrap();
    motor.confirmar_reserva(EVENTO, 1).unwrap();

    thread::sleep(Duration::from_millis(45));

    let barrera = Barrier::new(LECTORES);
    let resultados: Vec<usize> = thread::scope(|s| {
        let hilos: Vec<_> = (0..LECTORES)
            .map(|_| {
                let (cache, barrera) = (&cache, &barrera);
                s.spawn(move || {
                    barrera.wait();
                    cache.obtener(AHORA).expect("foto").resumenes[0].vendidos
                })
            })
            .collect();
        hilos
            .into_iter()
            .map(|h| h.join().expect("lector sin pánico"))
            .collect()
    });

    assert_eq!(
        motor.llamadas(),
        2,
        "solo un lector debió refrescar al vencer el TTL"
    );
    assert!(
        resultados.contains(&3),
        "el lector que ganó el turno vio la foto actualizada"
    );
    assert!(
        resultados.contains(&0),
        "los demás lectores devolvieron la foto anterior sin esperar"
    );
    // La siguiente consulta ya lee la nueva foto sin volver al motor.
    assert_eq!(cache.obtener(AHORA).unwrap().resumenes[0].vendidos, 3);
    assert_eq!(motor.llamadas(), 2);
}

#[test]
fn un_panico_durante_el_refresco_libera_el_turno_para_futuros_lectores() {
    let motor = MotorContado::nuevo(Duration::ZERO);
    let cache = CacheAnalytics::nuevo(Arc::clone(&motor) as _, Duration::from_millis(20), AHORA);
    assert_eq!(motor.llamadas(), 1);

    motor.reservar_asientos(EVENTO, &[1], 1, AHORA).unwrap();
    motor.confirmar_reserva(EVENTO, 1).unwrap();
    motor.entrar_en_panico.store(true, Ordering::SeqCst);

    thread::sleep(Duration::from_millis(30));

    let intento = catch_unwind(AssertUnwindSafe(|| cache.obtener(AHORA)));
    assert!(intento.is_err(), "el pánico se propaga al llamador");

    // El turno de refresco quedó liberado: la siguiente llamada logra refrescar.
    let recuperada = cache.obtener(AHORA).expect("refresco recuperado");
    assert_eq!(recuperada.resumenes[0].vendidos, 1);
    assert_eq!(motor.llamadas(), 3);
}

#[test]
fn con_ttl_cero_cada_consulta_lee_directo_del_motor() {
    let motor = MotorContado::nuevo(Duration::ZERO);
    let cache = CacheAnalytics::nuevo(Arc::clone(&motor) as _, Duration::ZERO, AHORA);

    assert_eq!(motor.llamadas(), 0, "con TTL 0 no toma foto al arrancar");
    assert!(!cache.esta_activa());

    assert_eq!(cache.obtener(AHORA).unwrap().resumenes[0].vendidos, 0);
    motor.reservar_asientos(EVENTO, &[1], 1, AHORA).unwrap();
    motor.confirmar_reserva(EVENTO, 1).unwrap();
    assert_eq!(cache.obtener(AHORA).unwrap().resumenes[0].vendidos, 1);
    assert_eq!(motor.llamadas(), 2);
}

#[test]
fn sesion_usa_la_cache_en_analytics_y_listar_eventos_y_publica_edad_ms() {
    let motor = MotorContado::nuevo(Duration::ZERO);
    let sesion = SesionCliente::nuevo(Arc::clone(&motor) as _)
        .con_cache_analytics(Duration::from_millis(40));
    assert_eq!(motor.llamadas(), 1);

    // Compra sin pagos: confirma 2 asientos.
    let compra = ReservarRequestJson::nuevo(EVENTO, vec![1, 2], 7);
    sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(compra));

    // Dentro del TTL, ni ConsultarAnalytics ni ListarEventos tocan el motor.
    let RespuestaServidor::Analytics(analytics_cacheado) =
        sesion.procesar_solicitud(SolicitudCliente::ConsultarAnalytics)
    else {
        panic!("se esperaba Analytics");
    };
    assert_eq!(analytics_cacheado.eventos[0].entradas_vendidas, 0);
    assert!(analytics_cacheado.edad_ms.is_some());

    let RespuestaServidor::EventosListados(listado_cacheado) =
        sesion.procesar_solicitud(SolicitudCliente::ListarEventos)
    else {
        panic!("se esperaba EventosListados");
    };
    assert_eq!(listado_cacheado.eventos[0].asientos_vendidos, 0);
    assert_eq!(motor.llamadas(), 1);

    // Al vencer el TTL, la siguiente consulta refresca la foto y ve los 2 vendidos.
    thread::sleep(Duration::from_millis(55));
    let RespuestaServidor::Analytics(analytics_fresco) =
        sesion.procesar_solicitud(SolicitudCliente::ConsultarAnalytics)
    else {
        panic!("se esperaba Analytics");
    };
    assert_eq!(analytics_fresco.eventos[0].entradas_vendidas, 2);
    assert!(analytics_fresco.edad_ms.is_some());
    assert_eq!(motor.llamadas(), 2);

    // ListarEventos reutiliza la misma foto recién refrescada sin volver al motor.
    let RespuestaServidor::EventosListados(listado_fresco) =
        sesion.procesar_solicitud(SolicitudCliente::ListarEventos)
    else {
        panic!("se esperaba EventosListados");
    };
    assert_eq!(listado_fresco.eventos[0].asientos_vendidos, 2);
    assert_eq!(motor.llamadas(), 2);
}
