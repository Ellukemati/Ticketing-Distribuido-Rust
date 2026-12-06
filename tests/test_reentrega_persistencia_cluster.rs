//! Tests de regresión de la reentrega: Frentes A (cero locks en I/O), B ( con N>=5 sin Raft)
//! y C (sharding por evento con R=3, failover de shard y scatter-gather).

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::cluster::{
    AplicadorWal, EstadoCluster, NodoPar, ReplicadorCluster, ServidorControl, SincronizadorWal,
    UbicacionShard,
};
use tp_besteffort::compra::{GestorPagos, ResultadoCobro};
use tp_besteffort::dominio::{ErrorReserva, Evento, PedidoId};
use tp_besteffort::persistencia::{
    ErrorPersistencia, EstadoCompraWal, GestorWal, RegistroWalEvento, ReplicadorWal,
    ResolutorHuerfanas, TipoOperacionWal,
};
use tp_besteffort::protocolo::{
    ReservarRequestJson, RespuestaServidor, SolicitudCliente, SolicitudPagoJson,
};
use tp_besteffort::red::{AplicadorWalNodo, MotorRecuperado, SesionCliente};

static CONTADOR_TEST: AtomicU64 = AtomicU64::new(0);

fn dir_temporal(prefijo: &str) -> PathBuf {
    let n = CONTADOR_TEST.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tp_besteffort_reentrega_{prefijo}_{}_{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("crear dir temporal");
    dir
}

fn levantar_nodo_control(
    dir_base: &PathBuf,
    id_nodo: u32,
    eventos: Vec<Evento>,
    eventos_locales: Option<Vec<u32>>,
) -> (NodoPar, Arc<MotorRecuperado>, Arc<dyn AplicadorWal>) {
    let wal = Arc::new(GestorWal::para_nodo(dir_base, id_nodo).expect("wal nodo"));
    let rec = Arc::new(MotorRecuperado::desde_wal(wal, eventos).expect("motor nodo"));
    let contador = Arc::new(Mutex::new(rec.ultimo_pedido));
    let mut aplicador = AplicadorWalNodo::nuevo(Arc::clone(&rec.motor_wal), contador);
    if let Some(filtro) = eventos_locales {
        aplicador = aplicador.con_eventos_locales(filtro);
    }
    let aplicador: Arc<dyn AplicadorWal> = Arc::new(aplicador);

    let (tx_eventos, _rx_eventos) = mpsc::channel();
    let servidor = ServidorControl::nuevo("127.0.0.1:0", tx_eventos)
        .expect("bind control")
        .con_aplicador_wal(Arc::clone(&aplicador));
    let puerto_control = servidor.direccion_local().expect("addr local").port();
    thread::spawn(move || servidor.servir());

    let par = NodoPar::nuevo(id_nodo, "127.0.0.1", 0, puerto_control);
    (par, rec, aplicador)
}

/// este cambio: con un disco simulado lento (250 ms por `fsync`), las lecturas en RAM
/// (`sugerir_asientos`, `listar_eventos`) y las lecturas del WAL (`leer_evento`) NO se bloquean
/// mientras una escritura está en curso en disco.
#[test]
fn disco_lento_no_bloquea_lecturas_en_ram_ni_lecturas_del_wal() {
    let dir = dir_temporal("disco_lento_a4");
    let wal = Arc::new(
        GestorWal::nuevo_con_demora(&dir, false, Duration::from_millis(250)).expect("wal lento"),
    );
    let evento = Evento::nuevo(1, "Recital sin locks", 2, 5).expect("evento");
    let rec = Arc::new(MotorRecuperado::desde_wal(Arc::clone(&wal), vec![evento]).expect("motor"));

    let motor_escritor = Arc::clone(&rec.motor);
    let h_escritor = thread::spawn(move || {
        motor_escritor
            .reservar_asientos(1, &[1, 2], 1, 10_000)
            .expect("reserva en disco lento")
    });

    // Dar tiempo a que el escritor haya soltado el lock de RAM y esté dentro del fsync de 250 ms.
    thread::sleep(Duration::from_millis(30));

    let inicio = Instant::now();
    let sug = rec
        .motor
        .sugerir_asientos(1, 2, 10_000)
        .expect("sugerir durante fsync");
    let resumen = rec
        .motor
        .listar_eventos(10_000)
        .expect("listar durante fsync");
    let _leidos = wal.leer_evento(1).expect("leer WAL durante fsync");
    let demora_lecturas = inicio.elapsed();

    assert!(
        demora_lecturas < Duration::from_millis(120),
        "Las lecturas en RAM/WAL se bloquearon por el fsync lento: {demora_lecturas:?}"
    );
    // Los asientos 1 y 2 están en PendienteReserva, así que sugerir propone otros asientos libres.
    assert!(!sug.asientos.contains(&1));
    assert!(!sug.asientos.contains(&2));
    assert_eq!(resumen[0].total, 10);

    h_escritor.join().expect("join escritor");
    assert_eq!(wal.ultimo_seq(1).unwrap(), 1);
    let _ = fs::remove_dir_all(&dir);
}

/// este cambio ( — escenario exacto del corrector): 5 nodos (quórum = 2 ACKs de followers).
/// Solo F1 responde ACK; F2, F3 y F4 están caídos/particionados.
/// Se verifica:
/// 1. El líder responde `OperacionIncierta` y NO trunca ni reutiliza `seq = 1`.
/// 2. F1 persistió `seq = 1` en disco pero su RAM NO cambió (`commit_seq == 0`).
/// 3. La siguiente operación del líder obtiene `seq = 2`.
/// 4. Cuando vuelve la red, los 5 nodos convergen al mismo WAL y al mismo estado en RAM.
#[test]
fn escenario_corrector_5_nodos_un_solo_ack_no_diverge_y_converge() {
    let dir = dir_temporal("b4_5_nodos");
    let evento = || vec![Evento::nuevo(1, "Final 5 Nodos", 2, 5).expect("evento")];

    // F1 vivo desde el inicio; F2, F3, F4 caídos inicialmente (puertos cerrados).
    let (par_f1, rec_f1, aplicador_f1) = levantar_nodo_control(&dir, 2, evento(), None);
    let nodos_particionados = vec![
        NodoPar::nuevo(1, "127.0.0.1", 0, 0),
        par_f1.clone(),
        NodoPar::nuevo(3, "127.0.0.1", 0, 1),
        NodoPar::nuevo(4, "127.0.0.1", 0, 2),
        NodoPar::nuevo(5, "127.0.0.1", 0, 3),
    ];

    let replicador_particionado = ReplicadorCluster::desde_nodos(1, &nodos_particionados)
        .con_timeout(Duration::from_millis(200));
    assert_eq!(replicador_particionado.acks_requeridos(), 2);

    let wal_lider = Arc::new(GestorWal::para_nodo(&dir, 1).expect("wal lider"));
    let rec_lider = Arc::new(
        MotorRecuperado::desde_wal_con_replicador(
            wal_lider,
            evento(),
            Some(Arc::new(replicador_particionado) as Arc<dyn ReplicadorWal>),
        )
        .expect("motor lider"),
    );
    rec_lider.motor_wal.actualizar_epoca(1);

    // Operación 1 (asiento 1): solo F1 responde (1 de 2 ACKs) -> OperacionIncierta.
    let err = rec_lider
        .motor
        .reservar_asientos(1, &[1], 1, 10_000)
        .expect_err("con 1/2 ACKs debe responder OperacionIncierta");
    assert!(matches!(err, ErrorReserva::OperacionIncierta(_)));

    // F1 persistió seq=1 en disco (puede estar terminando su fsync tras el short-circuit de
    // los 3 pares caídos), pero NO aplicó en RAM (commit_seq == 0, 10 asientos libres).
    let inicio_f1 = Instant::now();
    while rec_f1.motor_wal.wal().ultimo_seq(1).unwrap() < 1
        && inicio_f1.elapsed() < Duration::from_millis(500)
    {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(rec_f1.motor_wal.wal().ultimo_seq(1).unwrap(), 1);
    assert_eq!(rec_f1.motor_wal.commit_seq(1), 0);
    let resumen_f1 = rec_f1.motor.listar_eventos(10_000).expect("listar F1");
    assert_eq!(
        resumen_f1[0].libres, 10,
        "La RAM de F1 NO debe mutar antes del commit_seq"
    );

    // La siguiente operación del líder (asiento 2) recibe seq=2 (jamás reutiliza seq=1).
    let _ = rec_lider.motor.reservar_asientos(1, &[2], 2, 10_500);
    assert_eq!(rec_lider.motor_wal.wal().ultimo_seq(1).unwrap(), 2);

    // Ahora vuelve la red: exponemos el puerto de control del líder y levantamos F2, F3, F4.
    let aplicador_lider: Arc<dyn AplicadorWal> = Arc::new(AplicadorWalNodo::nuevo(
        Arc::clone(&rec_lider.motor_wal),
        Arc::new(Mutex::new(2)),
    ));
    let (tx_ev, _rx_ev) = mpsc::channel();
    let srv_lider = ServidorControl::nuevo("127.0.0.1:0", tx_ev)
        .expect("bind lider")
        .con_aplicador_wal(aplicador_lider);
    let dir_lider = srv_lider.direccion_local().unwrap().to_string();
    thread::spawn(move || srv_lider.servir());

    let (_, rec_f2, aplicador_f2) = levantar_nodo_control(&dir, 3, evento(), None);
    let (_, rec_f3, aplicador_f3) = levantar_nodo_control(&dir, 4, evento(), None);
    let (_, rec_f4, aplicador_f4) = levantar_nodo_control(&dir, 5, evento(), None);

    // El líder compromete sus registros locales y todos los followers hacen catch-up.
    let _ = rec_lider.motor_wal.comprometer_pendientes_locales(1);
    for aplicador in [&aplicador_f1, &aplicador_f2, &aplicador_f3, &aplicador_f4] {
        SincronizadorWal::sincronizar_con_lider(
            &dir_lider,
            aplicador.as_ref(),
            Duration::from_millis(500),
        )
        .expect("catch-up tras volver la red");
    }

    // Los 5 nodos tienen exactamente los mismos 2 registros en WAL y el mismo estado en RAM.
    let log_esperado = rec_lider.motor_wal.wal().leer_evento(1).unwrap();
    assert_eq!(log_esperado.len(), 2);
    for (idx, rec) in [rec_f1, rec_f2, rec_f3, rec_f4].iter().enumerate() {
        let log_f = rec.motor_wal.wal().leer_evento(1).unwrap();
        assert_eq!(
            log_f,
            log_esperado,
            "WAL de follower {} debe coincidir",
            idx + 1
        );
        let res = rec.motor.listar_eventos(11_000).unwrap();
        assert_eq!(res[0].reservados, 2);
        assert_eq!(res[0].libres, 8);
    }

    let _ = fs::remove_dir_all(&dir);
}

/// este cambio ( fencing): un `SyncWal` o `AvanzarCommit` de una época vieja es rechazado y no
/// modifica ni el WAL ni la RAM del follower.
#[test]
fn epoca_vieja_es_rechazada_por_fencing() {
    let dir = dir_temporal("b4_fencing");
    let wal = Arc::new(GestorWal::para_nodo(&dir, 2).expect("wal"));
    let evento = Evento::nuevo(1, "Fencing", 1, 4).expect("evento");
    let rec = MotorRecuperado::desde_wal(wal, vec![evento]).expect("motor");

    // El follower recibe un registro de época 3 (seq 1).
    let reg_e3 = RegistroWalEvento::nuevo_con_epoca(
        1,
        1,
        3,
        10_000,
        "TX-1-P1",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 1,
            monto: 1000,
            asientos: vec![1],
            expira_ts: 20_000,
        },
    );
    rec.motor_wal
        .aplicar_registro_replicado_con_commit(&reg_e3, 1)
        .expect("época 3 aceptada");

    // Un líder depuesto de época 2 intenta enviar seq 2 -> rechazado con EpocaObsoleta.
    let reg_e2 = RegistroWalEvento::nuevo_con_epoca(
        1,
        2,
        2,
        10_500,
        "TX-1-P2",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 2,
            monto: 1000,
            asientos: vec![2],
            expira_ts: 20_500,
        },
    );
    let err = rec
        .motor_wal
        .aplicar_registro_replicado_con_commit(&reg_e2, 2)
        .expect_err("época vieja debe ser rechazada");
    assert!(matches!(
        err,
        ErrorPersistencia::EpocaObsoleta {
            actual: 3,
            recibida: 2
        }
    ));
    assert_eq!(rec.motor_wal.wal().ultimo_seq(1).unwrap(), 1);

    // También rechaza AvanzarCommit de época vieja.
    let err_commit = rec
        .motor_wal
        .avanzar_commit_remoto(1, 2, 5)
        .expect_err("AvanzarCommit de época vieja debe ser rechazado");
    assert!(matches!(
        err_commit,
        ErrorPersistencia::EpocaObsoleta {
            actual: 3,
            recibida: 2
        }
    ));

    let _ = fs::remove_dir_all(&dir);
}

/// este cambio: un líder depuesto vuelve con un sufijo no comprometido de época vieja.
/// Al sincronizar contra el nuevo líder, recibe `Divergencia`, trunca su sufijo, reconstruye
/// solo ese evento en RAM y queda idéntico al nuevo líder.
#[test]
fn lider_depuesto_trunca_sufijo_divergente_y_queda_igual_al_nuevo_lider() {
    let dir = dir_temporal("lider_depuesto");
    let evento = || vec![Evento::nuevo(1, "Divergencia", 1, 4).expect("evento")];

    // Nuevo líder (nodo 2, época 2): tiene seq=1 (época 1) y seq=2 (época 2, asiento 4).
    let (par_nuevo, rec_nuevo, _) = levantar_nodo_control(&dir, 2, evento(), None);
    let reg1 = RegistroWalEvento::nuevo_con_epoca(
        1,
        1,
        1,
        10_000,
        "TX-1-P1",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 1,
            monto: 1000,
            asientos: vec![1],
            expira_ts: 50_000,
        },
    );
    let reg2_nuevo = RegistroWalEvento::nuevo_con_epoca(
        1,
        2,
        2,
        11_000,
        "TX-1-P2",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 2,
            monto: 1000,
            asientos: vec![4],
            expira_ts: 50_000,
        },
    );
    rec_nuevo
        .motor_wal
        .aplicar_registro_replicado_con_commit(&reg1, 1)
        .unwrap();
    rec_nuevo
        .motor_wal
        .aplicar_registro_replicado_con_commit(&reg2_nuevo, 2)
        .unwrap();

    // Líder depuesto (nodo 1, época 1): tiene seq=1 (época 1) y un seq=2 DIVERGENTE (época 1, asiento 2).
    let (_, rec_depuesto, aplicador_depuesto) = levantar_nodo_control(&dir, 1, evento(), None);
    let reg2_viejo = RegistroWalEvento::nuevo_con_epoca(
        1,
        2,
        1,
        10_500,
        "TX-1-P99",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 99,
            monto: 1000,
            asientos: vec![2],
            expira_ts: 50_000,
        },
    );
    rec_depuesto
        .motor_wal
        .aplicar_registro_replicado_con_commit(&reg1, 1)
        .unwrap();
    rec_depuesto
        .motor_wal
        .aplicar_registro_replicado_con_commit(&reg2_viejo, 1)
        .unwrap();

    // Al reincorporarse, recibe Divergencia(evento=1, commit_seq=1), trunca y adopta seq=2 de época 2.
    let aplicados = SincronizadorWal::sincronizar_con_lider(
        &par_nuevo.direccion_cluster(),
        aplicador_depuesto.as_ref(),
        Duration::from_millis(500),
    )
    .expect("reincorporación exitosa");
    assert_eq!(aplicados, 1);

    let log_nuevo = rec_nuevo.motor_wal.wal().leer_evento(1).unwrap();
    let log_depuesto = rec_depuesto.motor_wal.wal().leer_evento(1).unwrap();
    assert_eq!(log_depuesto, log_nuevo);

    // En RAM del depuesto: asiento 2 volvió a Libre y asiento 4 está Reservado (igual al nuevo líder).
    assert!(rec_depuesto
        .motor
        .reservar_asientos(1, &[2], 50, 12_000)
        .is_ok());

    let _ = fs::remove_dir_all(&dir);
}

/// este cambio: failover de un shard con 5 nodos y R = 3 + carga parcial + scatter-gather
/// (`PedirResumen`) + redirección con `evento_id` + `PedidoId` por evento.
#[test]
fn sharding_failover_de_shard_scatter_gather_y_redireccion() {
    let dir = dir_temporal("c2_sharding_failover");
    let catalogo: Vec<Evento> = (1..=5)
        .map(|id| Evento::nuevo(id, format!("Evento {id}"), 1, 5).unwrap())
        .collect();
    let ubicacion = UbicacionShard::nuevo(vec![1, 2, 3, 4, 5], 3);

    // Evento 5 -> réplicas [1, 2, 3], quórum de grupo = 2 (1 ACK remoto).
    assert_eq!(ubicacion.replicas(5), vec![1, 2, 3]);
    assert_eq!(ubicacion.quorum_grupo(), 2);

    // Levantamos réplicas 2 y 3 (con sus eventos asignados) y nodo 4 (que NO replica evento 5).
    let eventos_de = |nodo_id: u32| -> Vec<Evento> {
        catalogo
            .iter()
            .filter(|ev| ubicacion.es_replica(ev.id(), nodo_id))
            .cloned()
            .collect()
    };
    let ids_de =
        |nodo_id: u32| -> Vec<u32> { eventos_de(nodo_id).iter().map(|ev| ev.id()).collect() };
    assert_eq!(ids_de(1).len(), 3);
    assert!(!ids_de(4).contains(&5));

    let (par2, rec2, aplicador2) = levantar_nodo_control(&dir, 2, eventos_de(2), Some(ids_de(2)));
    let (par3, rec3, _) = levantar_nodo_control(&dir, 3, eventos_de(3), Some(ids_de(3)));
    let (par4, rec4, _) = levantar_nodo_control(&dir, 4, eventos_de(4), Some(ids_de(4)));
    let par1 = NodoPar::nuevo(1, "127.0.0.1", 8080, 0);
    let par5 = NodoPar::nuevo(5, "127.0.0.1", 8088, 1); // caído para probar [no disponible]
    let nodos = vec![par1, par2.clone(), par3.clone(), par4.clone(), par5];

    // Líder 1 con ReplicadorCluster en modo sharding (R = 3 -> 1 ACK remoto).
    let replicador1 = ReplicadorCluster::desde_nodos(1, &nodos)
        .con_sharding(ubicacion.clone())
        .con_timeout(Duration::from_millis(300));
    assert_eq!(replicador1.acks_requeridos(), 1);

    let wal1 = Arc::new(GestorWal::para_nodo(&dir, 1).expect("wal 1"));
    let rec1 = MotorRecuperado::desde_wal_con_replicador(
        wal1,
        eventos_de(1),
        Some(Arc::new(replicador1) as Arc<dyn ReplicadorWal>),
    )
    .expect("motor 1");

    // Venta confirmada en evento 5 usando PedidoId propio del evento.
    let pedido_ev5: PedidoId = rec1.motor_wal.siguiente_pedido_evento(5).unwrap();
    assert_eq!(pedido_ev5, 1);
    rec1.motor
        .reservar_asientos_de_cliente(5, &[1, 2], pedido_ev5, 77, 2000, 10_000)
        .expect("reserva en shard 5");
    let tickets = rec1
        .motor
        .confirmar_reserva(5, pedido_ev5)
        .expect("confirmación en shard 5");
    assert_eq!(tickets.len(), 2);

    // Nodo 4 (fuera del shard de evento 5) NO recibió nada del evento 5.
    assert_eq!(rec4.motor_wal.wal().ultimo_seq(5).unwrap(), 0);

    // Simular failover del shard 5: cae nodo 1, asume nodo 2 (`líder(5, [2,3,4]) == Some(2)`).
    assert_eq!(ubicacion.lider(5, &[2, 3, 4]), Some(2));
    let _ = SincronizadorWal::sincronizar_con_pares(
        &[par3.direccion_cluster()],
        aplicador2.as_ref(),
        Duration::from_millis(300),
    );
    let _ = rec2.motor_wal.comprometer_pendientes_locales(5);

    // Nodo 2 conserva la venta confirmada (2 asientos vendidos) y los tickets son válidos.
    let res_ev5 = rec2.motor_wal.resumen_evento(5, 11_000).unwrap();
    assert_eq!(res_ev5.vendidos, 2);
    assert!(rec2.motor.puede_ingresar(5, &tickets[0].ticket_id).unwrap());

    // Verificar redirección con `evento_id` y scatter-gather (`ListarEventos`) desde nodo 4.
    let mut estado = EstadoCluster::nuevo(4, &nodos).expect("estado cluster 4");
    assert!(
        estado.aplicar_coordinador(1, 5, &[1, 2, 3, 4, 5]),
        "la sesión de la prueba usa la vista explícita de los cinco miembros"
    );
    let estado4 = Arc::new(RwLock::new(estado));
    let sesion4 = SesionCliente::nuevo(Arc::clone(&rec4.motor))
        .con_cluster(estado4)
        .con_sharding(ubicacion, &catalogo);

    // Nodo 4 no es líder de evento 5 -> responde NoSoyLider con `evento_id: Some(5)`.
    let resp_redir = sesion4.procesar_solicitud(SolicitudCliente::ReservarAsientos(
        ReservarRequestJson::nuevo(5, vec![3], 10),
    ));
    assert!(matches!(
        resp_redir,
        RespuestaServidor::NoSoyLider {
            lider_id: Some(1),
            evento_id: Some(5),
            ..
        }
    ));

    // `ListarEventos` en nodo 4 hace scatter-gather y devuelve los 5 eventos ordenados
    // (evento 1 cuyo líder es nodo 2 responde OK; evento 4 cuyo líder es nodo 5 caído queda [no disponible]).
    let resp_lista = sesion4.procesar_solicitud(SolicitudCliente::ListarEventos);
    match resp_lista {
        RespuestaServidor::EventosListados(lista) => {
            assert_eq!(lista.eventos.len(), 5);
            let ev4 = lista.eventos.iter().find(|e| e.evento_id == 4).unwrap();
            assert!(
                ev4.nombre.contains("[no disponible]"),
                "Evento 4 con líder de shard caído debe marcarse no disponible: {}",
                ev4.nombre
            );
        }
        otra => panic!("Se esperaba EventosListados, llegó {otra:?}"),
    }

    // Silenciar variable no usada si par3 ya cumplió su rol en el failover.
    assert!(rec3.motor_wal.wal().ultimo_seq(5).unwrap() <= 2);

    let _ = fs::remove_dir_all(&dir);
}

/// este cambio (adaptación PR #13): consulta de estado de compra desde WAL (`EstadoCompraWal`) y
/// resolución idempotente en `ResolutorHuerfanas::resolver_con_wal` ante una venta ya confirmada.
#[test]
fn consulta_estado_compra_desde_wal_y_resolutor_idempotente() {
    struct PagosSiempreAprobado;
    impl GestorPagos for PagosSiempreAprobado {
        fn cobrar(&self, _solicitud: &SolicitudPagoJson) -> ResultadoCobro {
            ResultadoCobro::Aprobado
        }
    }

    let dir = dir_temporal("estado_compra_wal");
    let wal = Arc::new(GestorWal::nuevo_con_sincronizacion(&dir, false).expect("wal"));
    let evento = Evento::nuevo(1, "Consulta WAL", 1, 4).expect("evento");
    let rec = MotorRecuperado::desde_wal(Arc::clone(&wal), vec![evento]).expect("motor");

    rec.motor
        .reservar_asientos_de_cliente(1, &[1, 2], 7, 42, 5000, 10_000)
        .expect("reservar");
    assert!(matches!(
        rec.motor_wal.consultar_estado_compra(1, "TX-1-P7").unwrap(),
        EstadoCompraWal::Reservada {
            cliente_id: 42,
            monto: 5000,
            ..
        }
    ));

    let huerfanas_previas = rec.motor_wal.huerfanas_activas();
    assert_eq!(huerfanas_previas.len(), 1);

    // Confirmamos la compra normalmente; ahora `confirmar_reserva` repetida daría `ReservaNoVigente`.
    rec.motor.confirmar_reserva(1, 7).expect("confirmar");
    assert!(matches!(
        rec.motor.confirmar_reserva(1, 7),
        Err(ErrorReserva::ReservaNoVigente(7))
    ));
    assert!(matches!(
        rec.motor_wal.consultar_estado_compra(1, "TX-1-P7").unwrap(),
        EstadoCompraWal::Confirmada { .. }
    ));

    // `ResolutorHuerfanas::resolver_con_wal` reconoce desde el WAL que TX-1-P7 ya se confirmó.
    let resumen = ResolutorHuerfanas::resolver_con_wal(
        &huerfanas_previas,
        rec.motor.as_ref(),
        wal.as_ref(),
        &PagosSiempreAprobado,
    );
    assert_eq!(resumen.confirmadas, vec![String::from("TX-1-P7")]);
    assert!(resumen.pendientes.is_empty());

    // Verificar que `HashMap` de progreso con época reporta correctamente (seq=2, epoca=0).
    let progreso: HashMap<u32, (u64, u64)> = wal.progreso_local_con_epoca().unwrap();
    assert_eq!(progreso.get(&1), Some(&(2, 0)));

    let _ = fs::remove_dir_all(&dir);
}
