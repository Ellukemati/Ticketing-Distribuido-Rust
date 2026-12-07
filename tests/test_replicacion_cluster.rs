//! Tests de integración de replicación WAL con quórum de mayoría y catch-up entre nodos TCP.

use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::cluster::{
    AplicadorWal, NodoPar, ReplicadorCluster, ServidorControl, SincronizadorWal,
};
use tp_besteffort::dominio::{Evento, PedidoId};
use tp_besteffort::persistencia::{GestorWal, RegistroWalEvento, ReplicadorWal, TipoOperacionWal};
use tp_besteffort::red::{AplicadorWalNodo, MotorRecuperado};

static CONTADOR_CLUSTER_TEST: AtomicU64 = AtomicU64::new(0);

fn dir_temporal(prefijo: &str) -> PathBuf {
    let n = CONTADOR_CLUSTER_TEST.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tp_besteffort_cluster_wal_{prefijo}_{}_{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("crear dir temporal");
    dir
}

fn levantar_follower(
    dir_base: &PathBuf,
    id_nodo: u32,
) -> (
    NodoPar,
    Arc<MotorRecuperado>,
    Arc<Mutex<PedidoId>>,
    Arc<dyn AplicadorWal>,
) {
    let wal = Arc::new(GestorWal::para_nodo(dir_base, id_nodo).expect("wal follower"));
    let eventos = vec![Evento::nuevo(1, "Final", 2, 5).expect("evento")];
    let recuperado = Arc::new(MotorRecuperado::desde_wal(wal, eventos).expect("motor follower"));
    let contador = Arc::new(Mutex::new(recuperado.ultimo_pedido));
    let aplicador: Arc<dyn AplicadorWal> = Arc::new(AplicadorWalNodo::nuevo(
        Arc::clone(&recuperado.motor_wal),
        Arc::clone(&contador),
    ));

    let (tx_eventos, _rx_eventos) = mpsc::channel();
    let servidor = ServidorControl::nuevo("127.0.0.1:0", tx_eventos)
        .expect("bind control follower")
        .con_aplicador_wal(Arc::clone(&aplicador));
    let puerto_control = servidor.direccion_local().expect("addr local").port();
    thread::spawn(move || servidor.servir());

    let par = NodoPar::nuevo(id_nodo, "127.0.0.1", 0, puerto_control);
    (par, recuperado, contador, aplicador)
}

/// Verifica replicación semi-sincrónica en un cluster de 3 nodos: Líder replica a los 2
/// Followers (disco + RAM + contador de pedidos) y avanza con quórum de mayoría (1 ACK).
#[test]
fn replicacion_quorum_mayoria_replica_disco_ram_y_tolera_una_caida() {
    let dir = dir_temporal("quorum_3");

    // 1 Follower vivo (nodo 2) y 1 Follower caído (nodo 3 en un puerto sin listener)
    let (par_follower_vivo, rec_follower, contador_follower, _) = levantar_follower(&dir, 2);
    let par_follower_caido = NodoPar::nuevo(3, "127.0.0.1", 0, 1);
    let par_lider = NodoPar::nuevo(1, "127.0.0.1", 0, 0);
    let nodos = vec![par_lider, par_follower_vivo, par_follower_caido];

    let replicador =
        ReplicadorCluster::desde_nodos(1, &nodos).con_timeout(Duration::from_millis(250));
    assert_eq!(
        replicador.acks_requeridos(),
        1,
        "mayoría en 3 nodos = 1 ACK"
    );

    let wal_lider = Arc::new(GestorWal::para_nodo(&dir, 1).expect("wal lider"));
    let eventos = vec![Evento::nuevo(1, "Final", 2, 5).expect("evento")];
    let rec_lider = MotorRecuperado::desde_wal_con_replicador(
        wal_lider,
        eventos,
        Some(Arc::new(replicador) as Arc<dyn ReplicadorWal>),
    )
    .expect("motor lider");

    // Con 1 Follower vivo (2 de 3 = mayoría), reservar + confirmar + validar ingreso debe pasar
    rec_lider
        .motor
        .reservar_asientos(1, &[1, 2], 1, 10_000)
        .expect("reserva con quórum");
    let tickets = rec_lider
        .motor
        .confirmar_reserva(1, 1)
        .expect("confirmación con quórum");
    assert_eq!(tickets.len(), 2);
    assert!(rec_lider
        .motor
        .validar_ingreso(1, &tickets[0].ticket_id, 7)
        .expect("molinete con quórum"));

    // El Follower vivo debe tener los 3 registros en disco y recibir el `AvanzarCommit(3)` en RAM.
    assert_eq!(rec_follower.motor_wal.wal().ultimo_seq(1).unwrap(), 3);
    assert_eq!(*contador_follower.lock().unwrap(), 1);
    let inicio_espera = Instant::now();
    while rec_follower.motor_wal.commit_seq(1) < 3
        && inicio_espera.elapsed() < Duration::from_millis(500)
    {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(rec_follower.motor_wal.commit_seq(1), 3);
    // El ticket 0 ya fue consumido en RAM del Follower; el ticket 1 sigue válido
    assert!(!rec_follower
        .motor
        .validar_ingreso(1, &tickets[0].ticket_id, 7)
        .unwrap());

    let _ = fs::remove_dir_all(&dir);
}

/// Regla: si se pierde el quórum (0 ACKs en cluster de 3 nodos), el líder responde
/// `OperacionIncierta`, NO trunca el WAL ni reutiliza `seq`, y el siguiente pedido usa `seq = 2`.
#[test]
fn replicacion_sin_quorum_responde_incierto_y_no_reutiliza_seq() {
    let dir = dir_temporal("sin_quorum");
    let nodos = vec![
        NodoPar::nuevo(1, "127.0.0.1", 0, 0),
        NodoPar::nuevo(2, "127.0.0.1", 0, 1),
        NodoPar::nuevo(3, "127.0.0.1", 0, 2),
    ];

    let replicador =
        ReplicadorCluster::desde_nodos(1, &nodos).con_timeout(Duration::from_millis(150));
    let wal_lider = Arc::new(GestorWal::para_nodo(&dir, 1).expect("wal lider"));
    let eventos = vec![Evento::nuevo(1, "Final", 1, 4).expect("evento")];
    let rec_lider = MotorRecuperado::desde_wal_con_replicador(
        wal_lider,
        eventos,
        Some(Arc::new(replicador) as Arc<dyn ReplicadorWal>),
    )
    .expect("motor lider");

    // Sin ningún follower respondiendo, la reserva devuelve OperacionIncierta sin truncar seq=1.
    let err = rec_lider
        .motor
        .reservar_asientos(1, &[1, 2], 1, 10_000)
        .expect_err("sin quórum debe responder OperacionIncierta");
    assert!(matches!(
        err,
        tp_besteffort::dominio::ErrorReserva::OperacionIncierta(_)
    ));
    assert_eq!(rec_lider.motor_wal.wal().ultimo_seq(1).unwrap(), 1);
    assert_eq!(rec_lider.motor_wal.commit_seq(1), 0);

    // La siguiente operación sobre otros asientos usa seq=2 (nunca reutiliza seq=1).
    let _ = rec_lider.motor.reservar_asientos(1, &[3], 2, 10_500);
    assert_eq!(rec_lider.motor_wal.wal().ultimo_seq(1).unwrap(), 2);

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica que un Follower recién levantado (`seq = 0`) hace catch-up completo contra el Líder
/// vía `PedirSync` / `RegistrosSync` y queda sincronizado en disco, RAM y contador de pedidos.
#[test]
fn sincronizador_wal_pone_al_dia_a_un_follower_atrasado() {
    let dir = dir_temporal("catchup");

    // Levantar Líder con servidor de control (sin replicador externo para poblar su WAL primero)
    let (par_lider, rec_lider, _, _) = levantar_follower(&dir, 1);
    rec_lider
        .motor
        .reservar_asientos(1, &[1, 2], 10, 10_000)
        .expect("res 10");
    let tickets = rec_lider.motor.confirmar_reserva(1, 10).expect("conf 10");
    rec_lider
        .motor
        .reservar_asientos(1, &[3], 11, 10_500)
        .expect("res 11");
    rec_lider.motor.liberar_reserva(1, 11).expect("lib 11");
    assert_eq!(rec_lider.motor_wal.wal().ultimo_seq(1).unwrap(), 4);

    // Levantar Follower atrasado (WAL vacío) y sincronizar contra el Líder
    let (_, rec_follower, contador_follower, aplicador_follower) = levantar_follower(&dir, 2);
    assert_eq!(rec_follower.motor_wal.wal().ultimo_seq(1).unwrap(), 0);

    let aplicados = SincronizadorWal::sincronizar_con_lider(
        &par_lider.direccion_cluster(),
        aplicador_follower.as_ref(),
        Duration::from_millis(500),
    )
    .expect("catch-up exitoso");
    assert_eq!(aplicados, 4);
    assert_eq!(rec_follower.motor_wal.wal().ultimo_seq(1).unwrap(), 4);
    assert_eq!(*contador_follower.lock().unwrap(), 11);

    // Verificar que la RAM del Follower refleja los 2 asientos vendidos y el asiento 3 libre
    let resumen = rec_follower.motor.listar_eventos(11_000).expect("listar");
    assert_eq!(resumen[0].vendidos, 2);
    assert_eq!(resumen[0].libres, 8);
    assert!(rec_follower
        .motor
        .validar_ingreso(1, &tickets[0].ticket_id, 1)
        .unwrap());

    // Segunda sincronización es idempotente (0 registros nuevos)
    let aplicados_segunda = SincronizadorWal::sincronizar_con_lider(
        &par_lider.direccion_cluster(),
        aplicador_follower.as_ref(),
        Duration::from_millis(500),
    )
    .expect("segundo catch-up");
    assert_eq!(aplicados_segunda, 0);

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica que un nuevo Líder en Sharded WAL multi-evento absorbe diferencias puntuales de
/// otros pares vivos (`sincronizar_con_pares`) ignorando pares caídos.
#[test]
fn nuevo_lider_absorbe_diferencias_multi_evento_de_sus_pares() {
    let dir = dir_temporal("merge_multi_evento");

    let crear_nodo_dos_eventos = |id: u32| {
        let wal = Arc::new(GestorWal::para_nodo(&dir, id).expect("wal"));
        let eventos = vec![
            Evento::nuevo(1, "Evento 1", 1, 4).unwrap(),
            Evento::nuevo(2, "Evento 2", 1, 4).unwrap(),
        ];
        let rec = Arc::new(MotorRecuperado::desde_wal(wal, eventos).expect("motor"));
        let contador = Arc::new(Mutex::new(rec.ultimo_pedido));
        let aplicador: Arc<dyn AplicadorWal> = Arc::new(AplicadorWalNodo::nuevo(
            Arc::clone(&rec.motor_wal),
            Arc::clone(&contador),
        ));
        let (tx, _rx) = mpsc::channel();
        let srv = ServidorControl::nuevo("127.0.0.1:0", tx)
            .expect("bind")
            .con_aplicador_wal(Arc::clone(&aplicador));
        let puerto = srv.direccion_local().unwrap().port();
        thread::spawn(move || srv.servir());
        (format!("127.0.0.1:{puerto}"), rec, contador, aplicador)
    };

    // Par 1 tiene venta en evento 1 con pedido 5 (ev1=2, ev2=0)
    let (dir_par1, rec_par1, _, _) = crear_nodo_dos_eventos(1);
    rec_par1
        .motor
        .reservar_asientos(1, &[1], 5, 10_000)
        .unwrap();
    rec_par1.motor.confirmar_reserva(1, 5).unwrap();

    // Nuevo líder (nodo 2) tiene venta en evento 2 con pedido 2 (ev1=0, ev2=2)
    let (_, rec_lider, contador_lider, aplicador_lider) = crear_nodo_dos_eventos(2);
    *contador_lider.lock().unwrap() = 2;
    rec_lider
        .motor
        .reservar_asientos(2, &[1], 2, 10_000)
        .unwrap();
    rec_lider.motor.confirmar_reserva(2, 2).unwrap();

    // Al asumir como líder, consulta al par 1 (vivo) y al par 3 (caído en puerto 1)
    let absorbidos = SincronizadorWal::sincronizar_con_pares(
        &[dir_par1, String::from("127.0.0.1:1")],
        aplicador_lider.as_ref(),
        Duration::from_millis(300),
    );

    assert_eq!(absorbidos, 2);
    assert_eq!(rec_lider.motor_wal.wal().ultimo_seq(1).unwrap(), 2);
    assert_eq!(rec_lider.motor_wal.wal().ultimo_seq(2).unwrap(), 2);
    assert_eq!(*contador_lider.lock().unwrap(), 5);

    let resumen = rec_lider.motor.listar_eventos(11_000).unwrap();
    assert_eq!(resumen[0].vendidos, 1);
    assert_eq!(resumen[1].vendidos, 1);

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica que `ReplicadorCluster::replicar` retorna apenas alcanza el quórum requerido
/// sin quedar bloqueado esperando el timeout de un Follower lento o colgado.
#[test]
fn replicador_retorna_al_alcanzar_quorum_sin_esperar_par_lento() {
    let dir = dir_temporal("quorum_rapido");
    let (par_rapido, _, _, _) = levantar_follower(&dir, 2);

    // Par 3 acepta conexiones pero nunca responde (simula nodo colgado).
    let listener_colgado = TcpListener::bind("127.0.0.1:0").expect("bind colgado");
    let puerto_colgado = listener_colgado.local_addr().unwrap().port();
    thread::spawn(move || {
        if let Ok((_stream, _)) = listener_colgado.accept() {
            thread::sleep(Duration::from_secs(3));
        }
    });

    let nodos = vec![
        NodoPar::nuevo(1, "127.0.0.1", 0, 0),
        par_rapido,
        NodoPar::nuevo(3, "127.0.0.1", 0, puerto_colgado),
    ];
    let replicador =
        ReplicadorCluster::desde_nodos(1, &nodos).con_timeout(Duration::from_millis(2_000));
    let reg = RegistroWalEvento::nuevo(
        1,
        1,
        10_000,
        "TX-1-P1",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 7,
            monto: 1000,
            asientos: vec![1],
            expira_ts: 20_000,
        },
    );

    let inicio = Instant::now();
    replicador
        .replicar(&reg)
        .expect("debe alcanzar quórum con el par rápido");
    assert!(
        inicio.elapsed() < Duration::from_millis(500),
        "esperó al par colgado: {:?}",
        inicio.elapsed()
    );

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica que un `SyncWal` con hueco de secuencia (`seq = 2` estando en `seq = 0`) es rechazado
/// y dispara el callback de catch-up reactivo en `AplicadorWalNodo`.
#[test]
fn gap_en_sync_wal_dispara_catchup_reactivo() {
    let dir = dir_temporal("gap_reactivo");
    let wal = Arc::new(GestorWal::para_nodo(&dir, 2).expect("wal"));
    let eventos = vec![Evento::nuevo(1, "Final", 1, 4).unwrap()];
    let rec = MotorRecuperado::desde_wal(wal, eventos).expect("motor");
    let contador = Arc::new(Mutex::new(0));
    let disparado = Arc::new(AtomicBool::new(false));
    let disparado_clon = Arc::clone(&disparado);

    let aplicador = AplicadorWalNodo::nuevo(Arc::clone(&rec.motor_wal), contador)
        .con_disparador_gap(Arc::new(move |_| {
            disparado_clon.store(true, Ordering::Release);
        }));

    let reg_con_gap = RegistroWalEvento::nuevo(
        1,
        2,
        10_000,
        "TX-1-P1",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 1,
            monto: 1000,
            asientos: vec![1],
            expira_ts: 20_000,
        },
    );

    assert!(aplicador.aplicar_sync(&reg_con_gap).is_err());
    assert!(disparado.load(Ordering::Acquire));
    assert_eq!(rec.motor_wal.wal().ultimo_seq(1).unwrap(), 0);

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica + en `validar_ingreso`: si falla el quórum al validar un ticket, el ticket
/// queda en `Validando` (no consumido ni reutilizable concurrentemente) y el WAL conserva `seq = 3`
/// sin reutilizarlo; al recuperarse el quórum con una operación posterior, ambos se comprometen.
#[test]
fn validar_ingreso_sin_quorum_responde_incierto_y_no_consume_sin_commit() {
    struct ReplicadorConInterruptor(Arc<AtomicBool>);
    impl ReplicadorWal for ReplicadorConInterruptor {
        fn replicar(
            &self,
            _registro: &RegistroWalEvento,
        ) -> Result<(), tp_besteffort::persistencia::ErrorPersistencia> {
            if self.0.load(Ordering::Acquire) {
                Ok(())
            } else {
                Err(
                    tp_besteffort::persistencia::ErrorPersistencia::Recuperacion(String::from(
                        "sin quórum",
                    )),
                )
            }
        }
    }

    let dir = dir_temporal("ingreso_wal_rollback");
    let interruptor = Arc::new(AtomicBool::new(true));
    let wal = Arc::new(GestorWal::para_nodo(&dir, 1).expect("wal"));
    let eventos = vec![Evento::nuevo(1, "Final", 1, 4).unwrap()];
    let rec = MotorRecuperado::desde_wal_con_replicador(
        wal,
        eventos,
        Some(Arc::new(ReplicadorConInterruptor(Arc::clone(&interruptor)))),
    )
    .expect("motor");

    rec.motor.reservar_asientos(1, &[1], 1, 10_000).unwrap();
    let tickets = rec.motor.confirmar_reserva(1, 1).unwrap();
    assert_eq!(rec.motor_wal.wal().ultimo_seq(1).unwrap(), 2);

    // Cortamos el quórum antes de validar el ingreso: devuelve OperacionIncierta y no revoca seq=3.
    interruptor.store(false, Ordering::Release);
    let err = rec
        .motor
        .validar_ingreso(1, &tickets[0].ticket_id, 1)
        .expect_err("sin quórum debe responder OperacionIncierta");
    assert!(matches!(
        err,
        tp_besteffort::dominio::ErrorReserva::OperacionIncierta(_)
    ));
    assert_eq!(rec.motor_wal.wal().ultimo_seq(1).unwrap(), 3);
    // Mientras está en Validando, otro molinete no puede validarlo en paralelo.
    assert!(!rec.motor.puede_ingresar(1, &tickets[0].ticket_id).unwrap());

    // Al recuperarse el quórum y comprometerse seq=4, el ingreso pendiente (seq=3) se completa.
    interruptor.store(true, Ordering::Release);
    rec.motor.reservar_asientos(1, &[2], 2, 11_000).unwrap();
    let resumen = rec.motor.listar_eventos(11_000).unwrap();
    assert_eq!(resumen[0].ingresados, 1);
    assert_eq!(rec.motor_wal.wal().ultimo_seq(1).unwrap(), 4);

    let _ = fs::remove_dir_all(&dir);
}
