//! Tests de integración de persistencia sin locks en I/O, consistencia con N >= 5 sin Raft,
//! sharding determinístico por evento, vista dinámica y failover de shards.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Barrier, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::cluster::{
    AplicadorWal, EstadoCluster, EventoControl, MensajeControl, NodoControl, NodoPar,
    ReplicadorCluster, ServidorControl, SincronizadorWal, UbicacionShard,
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

/// Con un disco simulado lento (250 ms por `fsync`), las lecturas en RAM y las lecturas del WAL
/// deben completar en milisegundos sin quedar bloqueadas por una escritura en curso.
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

/// Escenario de 5 nodos (quórum = 2 ACKs de followers) donde solo 1 follower responde:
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

/// Fencing por época: un `SyncWal` o `AvanzarCommit` de una época vieja es rechazado y no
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

/// Un líder depuesto vuelve con un sufijo no comprometido de época vieja y lo trunca al sincronizar.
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

/// Failover de un shard con 5 nodos y R = 3, carga parcial de eventos y scatter-gather.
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

/// Consulta de estado de compra desde WAL (`EstadoCompraWal`) y resolución idempotente en
/// `ResolutorHuerfanas::resolver_con_wal` ante una venta ya confirmada.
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

/// Regresión: ráfaga concurrente de 50 compras simultáneas sobre `MotorConWal(MotorDesacoplado)`
/// con `ReplicadorCluster` TCP real. Verifica ordenamiento por turno + *batching* `SyncWalLote`:
/// 50/50 compras confirmadas (cero `OperacionIncierta`) y réplica convergente en disco y RAM.
#[test]
fn rafaga_concurrente_con_replicador_cluster_ordena_y_confirma_sin_errores() {
    let dir = dir_temporal("rafaga_replicada");
    let wal_lider = Arc::new(GestorWal::nuevo_con_sincronizacion(dir.join("n1"), false).unwrap());
    let wal_follower =
        Arc::new(GestorWal::nuevo_con_sincronizacion(dir.join("n2"), false).unwrap());

    let ev_f = Evento::nuevo(1, "Rafaga", 10, 10).unwrap();
    let rec_f = MotorRecuperado::desde_wal(Arc::clone(&wal_follower), vec![ev_f]).unwrap();
    let aplicador_f: Arc<dyn AplicadorWal> = Arc::new(AplicadorWalNodo::nuevo(
        Arc::clone(&rec_f.motor_wal),
        Arc::new(Mutex::new(0)),
    ));
    let (tx_ctrl, _rx_ctrl) = mpsc::channel();
    let srv_f = ServidorControl::nuevo("127.0.0.1:0", tx_ctrl)
        .unwrap()
        .con_aplicador_wal(aplicador_f);
    let puerto_f = srv_f.direccion_local().unwrap().port();
    thread::spawn(move || srv_f.servir());

    let nodos = vec![
        NodoPar::nuevo(1, "127.0.0.1", 0, 0),
        NodoPar::nuevo(2, "127.0.0.1", 0, puerto_f),
    ];
    let replicador: Arc<dyn ReplicadorWal> =
        Arc::new(ReplicadorCluster::desde_nodos(1, &nodos).con_timeout(Duration::from_secs(2)));

    let ev_l = Evento::nuevo(1, "Rafaga", 10, 10).unwrap();
    let rec_l = MotorRecuperado::desde_wal_con_replicador(
        Arc::clone(&wal_lider),
        vec![ev_l],
        Some(replicador),
    )
    .unwrap();

    const CLIENTES: usize = 50;
    let barrera = Arc::new(Barrier::new(CLIENTES));
    let mut hilos = Vec::with_capacity(CLIENTES);
    for i in 1..=CLIENTES {
        let motor = Arc::clone(&rec_l.motor);
        let b = Arc::clone(&barrera);
        hilos.push(thread::spawn(move || {
            b.wait();
            let asiento = u32::try_from(i).unwrap();
            let pedido = PedidoId::try_from(i).unwrap();
            motor
                .reservar_asientos(1, &[asiento], pedido, 1000)
                .expect("reservar sin OperacionIncierta");
            motor
                .confirmar_reserva(1, pedido)
                .expect("confirmar sin OperacionIncierta");
        }));
    }
    for h in hilos {
        h.join().expect("hilo sin pánico");
    }

    let resumen_lider = rec_l.motor.listar_eventos(2000).unwrap();
    assert_eq!(resumen_lider[0].vendidos, CLIENTES);
    assert_eq!(wal_lider.ultimo_seq(1).unwrap(), (CLIENTES * 2) as u64);

    // Esperar a que el último `AvanzarCommit` alcance al follower.
    let limite = Instant::now() + Duration::from_secs(2);
    while Instant::now() < limite {
        if rec_f.motor.listar_eventos(2000).unwrap()[0].vendidos == CLIENTES {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        rec_f.motor.listar_eventos(2000).unwrap()[0].vendidos,
        CLIENTES
    );
    assert_eq!(wal_follower.ultimo_seq(1).unwrap(), (CLIENTES * 2) as u64);

    let _ = fs::remove_dir_all(&dir);
}

/// Regresión: tras subir `epoca_maxima` a una ronda nueva, el catch-up (`PedirSync`) debe
/// aceptar registros históricos de épocas anteriores (`registro.epoca <= epoca_maxima`) y
/// aplicar en RAM únicamente hasta `commit_seq`.
#[test]
fn catchup_historico_acepta_epocas_anteriores_tras_subir_epoca_maxima() {
    let dir = dir_temporal("catchup_epoca");
    let wal_l = Arc::new(GestorWal::nuevo_con_sincronizacion(dir.join("l"), false).unwrap());
    let wal_f = Arc::new(GestorWal::nuevo_con_sincronizacion(dir.join("f"), false).unwrap());

    let ev_l = Evento::nuevo(1, "Historico", 1, 5).unwrap();
    let rec_l = MotorRecuperado::desde_wal(Arc::clone(&wal_l), vec![ev_l]).unwrap();
    rec_l.motor_wal.actualizar_epoca(2);
    rec_l.motor.reservar_asientos(1, &[1], 1, 1000).unwrap();
    rec_l.motor.confirmar_reserva(1, 1).unwrap();

    let aplicador_l: Arc<dyn AplicadorWal> = Arc::new(AplicadorWalNodo::nuevo(
        Arc::clone(&rec_l.motor_wal),
        Arc::new(Mutex::new(1)),
    ));
    let (tx_ctrl, _rx_ctrl) = mpsc::channel();
    let srv_l = ServidorControl::nuevo("127.0.0.1:0", tx_ctrl)
        .unwrap()
        .con_aplicador_wal(aplicador_l);
    let dir_l = srv_l.direccion_local().unwrap().to_string();
    thread::spawn(move || srv_l.servir());

    let ev_f = Evento::nuevo(1, "Historico", 1, 5).unwrap();
    let rec_f = MotorRecuperado::desde_wal(Arc::clone(&wal_f), vec![ev_f]).unwrap();
    // Subimos `epoca_maxima` del follower a 5 (simula cambio de vista antes del catch-up).
    rec_f.motor_wal.actualizar_epoca(5);
    let aplicador_f =
        AplicadorWalNodo::nuevo(Arc::clone(&rec_f.motor_wal), Arc::new(Mutex::new(0)));

    let aplicados =
        SincronizadorWal::sincronizar_con_lider(&dir_l, &aplicador_f, Duration::from_secs(2))
            .expect("catch-up histórico debe aceptar registros de época 2 estando en época 5");
    assert_eq!(aplicados, 2);
    assert_eq!(rec_f.motor.listar_eventos(2000).unwrap()[0].vendidos, 1);

    let _ = fs::remove_dir_all(&dir);
}

/// Regresión: con `.con_reeleccion_al_caer_miembro(true)`, la caída por heartbeat de un nodo
/// presente en `vivos` que NO es el líder global dispara elección para actualizar la vista.
#[test]
fn caida_por_heartbeat_de_lider_de_shard_no_global_dispara_eleccion() {
    let nodos = vec![
        NodoPar::nuevo(1, "127.0.0.1", 8080, 8081),
        NodoPar::nuevo(2, "127.0.0.1", 8082, 8083),
        NodoPar::nuevo(3, "127.0.0.1", 8084, 8085),
    ];
    let mut estado = EstadoCluster::nuevo(1, &nodos).unwrap();
    assert!(estado.aplicar_coordinador(1, 3, &[1, 2, 3]));

    let (tx_ev, rx_ev) = mpsc::channel();
    let (tx_envio, rx_envio) = mpsc::channel();
    let actor = NodoControl::nuevo(estado, rx_ev, tx_envio).con_reeleccion_al_caer_miembro(true);
    let hilo = actor.iniciar();

    // Error puntual de `EnlaceSucesor` sobre el nodo 2 (no líder global) NO abre elección.
    tx_ev.send(EventoControl::SucesorCaido { id: 2 }).unwrap();
    assert!(
        rx_envio.recv_timeout(Duration::from_millis(60)).is_err(),
        "SucesorCaido de EnlaceSucesor sobre no-líder no debe abrir elección"
    );

    // Caída confirmada por `MonitorHeartbeat` sobre el nodo 2 SÍ abre elección para sacar al 2 de `vivos`.
    tx_ev
        .send(EventoControl::MiembroCaidoHeartbeat { id: 2 })
        .unwrap();
    let msg = rx_envio
        .recv_timeout(Duration::from_millis(200))
        .expect("MiembroCaidoHeartbeat debe disparar una nueva elección");
    assert!(matches!(msg, MensajeControl::Eleccion { ronda: 2, .. }));

    tx_ev.send(EventoControl::Detener).unwrap();
    hilo.join().unwrap();
}

/// Regresión split-brain: una partición minoritaria en modo sharding (`lider == None` o vista
/// sin mayoría) debe rechazar escrituras con `NoSoyLider`.
#[test]
fn particion_minoritaria_en_sharding_rechaza_escrituras_con_no_soy_lider() {
    let nodos: Vec<NodoPar> = (1..=5)
        .map(|id| NodoPar::nuevo(id, "127.0.0.1", 8080 + id as u16, 9080 + id as u16))
        .collect();
    let ubicacion = UbicacionShard::desde_pares(&nodos, 3);
    let evento = Evento::nuevo(5, "Ev5", 1, 10).unwrap();
    let mut estado = EstadoCluster::nuevo(1, &nodos).unwrap();
    // Vista con mayoría primero, luego se pierde el líder (`lider = None`, simulando partición).
    assert!(estado.aplicar_coordinador(1, 5, &[1, 2, 3, 4, 5]));
    estado.lider = None;
    let estado_lock = Arc::new(RwLock::new(estado));

    let motor = Arc::new(tp_besteffort::concurrencia::MotorDesacoplado::nuevo(vec![
        evento.clone(),
    ]));
    let sesion = SesionCliente::nuevo(motor)
        .con_cluster(estado_lock)
        .con_sharding(ubicacion, &[evento]);

    let resp = sesion.procesar_solicitud(SolicitudCliente::ReservarAsientos(
        ReservarRequestJson::nuevo(5, vec![1], 10),
    ));
    assert!(
        matches!(resp, RespuestaServidor::NoSoyLider { .. }),
        "sin líder/quórum de vista debe rechazar escritura con NoSoyLider, llegó {resp:?}"
    );
}
