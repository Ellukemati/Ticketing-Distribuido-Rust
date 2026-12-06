//! Tests de integración para el Sharded WAL, Crash Recovery, Failover y MotorConWal.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{
    ErrorReserva, EstadoAsiento, Evento, MotorReserva, MotorTransaccional,
};
use tp_besteffort::persistencia::{
    ErrorPersistencia, GestorWal, MotorConWal, ReconstructorWal, RegistroWalEvento,
    TipoOperacionWal, WalEvento,
};

static CONTADOR_TEMP: AtomicU64 = AtomicU64::new(0);

fn crear_dir_temporal(prefijo: &str) -> PathBuf {
    let n = CONTADOR_TEMP.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "tp_besteffort_{prefijo}_{}_{n}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("debería crear directorio temporal");
    dir
}

/// Paso 1 (Plan de Trabajo): escribe más de 100 eventos en el WAL, cierra, reabre y valida
/// que la reconstrucción del estado en RAM devuelva exactamente los asientos y tickets esperados.
#[test]
fn wal_reconstruye_mas_de_100_operaciones_con_exactitud() {
    let dir = crear_dir_temporal("wal_100_ops");
    let evento_id = 1;

    // Fase 1: escribir 120 operaciones (40 confirmadas = 80 ops, 15 canceladas = 30 ops,
    // 5 huérfanas = 5 ops, 5 molinetes = 5 ops -> 120 registros en total).
    {
        let gestor = GestorWal::nuevo_con_sincronizacion(&dir, false).expect("crear gestor WAL");
        let mut ts: u64 = 1_000_000;

        // 40 compras confirmadas: asientos 1..=40
        for i in 1..=40u32 {
            let pedido = u64::from(i);
            let tx = format!("TX-{evento_id}-P{pedido}");
            gestor
                .registrar(
                    evento_id,
                    ts,
                    &tx,
                    TipoOperacionWal::ReservaTemporal {
                        cliente_id: i,
                        monto: 0,
                        asientos: vec![i],
                        expira_ts: ts + 120_000,
                    },
                )
                .expect("registrar reserva");
            ts += 10;
            gestor
                .registrar(
                    evento_id,
                    ts,
                    &tx,
                    TipoOperacionWal::VentaConfirmada {
                        asientos: vec![i],
                        ticket_ids: vec![format!("EV{evento_id}-S{i}-P{pedido}")],
                    },
                )
                .expect("registrar venta");
            ts += 10;
        }

        // 15 reservas canceladas: asientos 41..=55 (deben volver a Libre)
        for i in 41..=55u32 {
            let pedido = u64::from(i);
            let tx = format!("TX-{evento_id}-P{pedido}");
            gestor
                .registrar(
                    evento_id,
                    ts,
                    &tx,
                    TipoOperacionWal::ReservaTemporal {
                        cliente_id: i,
                        monto: 0,
                        asientos: vec![i],
                        expira_ts: ts + 120_000,
                    },
                )
                .expect("registrar reserva a cancelar");
            ts += 10;
            gestor
                .registrar(
                    evento_id,
                    ts,
                    &tx,
                    TipoOperacionWal::ReservaCancelada {
                        asientos: vec![i],
                        motivo: String::from("Pago rechazado"),
                    },
                )
                .expect("registrar cancelación");
            ts += 10;
        }

        // 5 reservas en vuelo (huérfanas): asientos 56..=60
        for i in 56..=60u32 {
            let pedido = u64::from(i);
            let tx = format!("TX-{evento_id}-P{pedido}");
            gestor
                .registrar(
                    evento_id,
                    ts,
                    &tx,
                    TipoOperacionWal::ReservaTemporal {
                        cliente_id: i,
                        monto: 0,
                        asientos: vec![i],
                        expira_ts: ts + 120_000,
                    },
                )
                .expect("registrar reserva huérfana");
            ts += 10;
        }

        // 5 validaciones de ingreso en molinete para los tickets 1..=5
        for i in 1..=5u32 {
            let pedido = u64::from(i);
            gestor
                .registrar(
                    evento_id,
                    ts,
                    format!("MOL-{evento_id}-1-{i}"),
                    TipoOperacionWal::MolineteIngreso {
                        ticket_id: format!("EV{evento_id}-S{i}-P{pedido}"),
                        molinete_id: 1,
                    },
                )
                .expect("registrar molinete");
            ts += 10;
        }

        assert_eq!(gestor.ultimo_seq(evento_id).expect("ultimo_seq"), 120);
    }

    // Fase 2: reabrir desde cero y reconstruir el estado en RAM
    let gestor_reabierto = GestorWal::nuevo(&dir).expect("reabrir gestor WAL");
    assert_eq!(
        gestor_reabierto
            .listar_eventos_en_disco()
            .expect("listar eventos"),
        vec![evento_id]
    );
    assert_eq!(
        gestor_reabierto.ultimo_seq(evento_id).expect("ultimo_seq"),
        120
    );

    let evento_base = Evento::nuevo(evento_id, "Final Campeonato", 10, 10).expect("evento base");
    let mut recuperado =
        ReconstructorWal::reconstruir_evento(&gestor_reabierto, evento_base).expect("reconstruir");

    assert_eq!(recuperado.ultimo_seq, 120);
    assert_eq!(recuperado.registros_aplicados, 120);
    assert_eq!(recuperado.ultimo_pedido_id, 60);

    // 40 vendidos, 5 reservados (huérfanas vigentes), 55 libres (100 - 45)
    let (libres, reservados, vendidos) = recuperado.estado.evento().contar_por_estado(1_000_000);
    assert_eq!((libres, reservados, vendidos), (55, 5, 40));

    // Verificar estado puntual de asientos representativos
    assert!(matches!(
        recuperado.estado.evento().asiento(1).unwrap().estado(),
        EstadoAsiento::Vendido { pedido: 1 }
    ));
    assert!(matches!(
        recuperado.estado.evento().asiento(45).unwrap().estado(),
        EstadoAsiento::Libre
    ));
    assert!(matches!(
        recuperado.estado.evento().asiento(58).unwrap().estado(),
        EstadoAsiento::Reservado { pedido: 58, .. }
    ));

    // Los tickets 1..=5 ya ingresaron: intentar reingresar debe dar false
    assert!(!recuperado.estado.validar_ingreso("EV1-S1-P1"));
    assert!(!recuperado.estado.validar_ingreso("EV1-S5-P5"));
    // El ticket 6 todavía no ingresó: debe dar true la primera vez y false la segunda
    assert!(recuperado.estado.validar_ingreso("EV1-S6-P6"));
    assert!(!recuperado.estado.validar_ingreso("EV1-S6-P6"));

    // Exactamente 5 operaciones huérfanas detectadas (asientos 56..=60)
    assert!(recuperado.tiene_huerfanas());
    assert_eq!(recuperado.operaciones_huerfanas.len(), 5);
    let ids_huerfanas: Vec<u64> = recuperado
        .operaciones_huerfanas
        .iter()
        .map(|h| h.pedido_id)
        .collect();
    assert_eq!(ids_huerfanas, vec![56, 57, 58, 59, 60]);

    let _ = fs::remove_dir_all(&dir);
}

/// Simula un `kill -9` dejando una línea truncada al final del WAL: debe recuperar el prefijo
/// sano sin perder registros válidos y continuar numerando `seq` correctamente.
#[test]
fn crash_recovery_ignora_cola_truncada_y_falla_en_corrupcion_intermedia() {
    let dir = crear_dir_temporal("wal_crash");
    let ruta = WalEvento::ruta_para_evento(&dir, 7);

    {
        let mut wal = WalEvento::abrir(&dir, 7).expect("abrir WAL");
        wal.registrar(
            100,
            "TX-7-P1",
            TipoOperacionWal::ReservaTemporal {
                cliente_id: 1,
                monto: 0,
                asientos: vec![1, 2],
                expira_ts: 120_100,
            },
        )
        .expect("seq 1");
        wal.registrar(
            200,
            "TX-7-P1",
            TipoOperacionWal::VentaConfirmada {
                asientos: vec![1, 2],
                ticket_ids: vec![String::from("EV7-S1-P1"), String::from("EV7-S2-P1")],
            },
        )
        .expect("seq 2");
    }

    // Simular caída abrupta a mitad de escritura de la línea 3
    {
        let mut archivo = OpenOptions::new().append(true).open(&ruta).expect("abrir");
        archivo
            .write_all(br#"{"evento_id":7,"seq":3,"timestamp":300,"transac"#)
            .expect("escribir cola truncada");
    }

    let evento_base = Evento::nuevo(7, "Recital Rock", 2, 5).expect("evento");
    let recuperado =
        ReconstructorWal::reconstruir_desde_archivo(evento_base, &ruta).expect("recuperar");
    assert_eq!(recuperado.ultimo_seq, 2);
    assert_eq!(recuperado.registros_aplicados, 2);
    assert!(!recuperado.tiene_huerfanas());
    assert_eq!(recuperado.estado.evento().contar_por_estado(300), (8, 0, 2));

    // Si ahora hay una línea válida DESPUÉS de la línea corrupta, la corrupción es intermedia y falla
    {
        let mut archivo = OpenOptions::new().append(true).open(&ruta).expect("abrir");
        let reg_valido = RegistroWalEvento::nuevo(
            7,
            4,
            400,
            "TX-7-P2",
            TipoOperacionWal::ReservaTemporal {
                cliente_id: 2,
                monto: 0,
                asientos: vec![3],
                expira_ts: 120_400,
            },
        );
        writeln!(archivo).expect("salto");
        writeln!(
            archivo,
            "{}",
            serde_json::to_string(&reg_valido).expect("json")
        )
        .expect("escribir registro 4");
    }

    let error = WalEvento::leer_registros_desde_ruta(&ruta).unwrap_err();
    assert!(matches!(
        error,
        ErrorPersistencia::Deserializacion { linea: 3, .. }
    ));

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica que un nodo Follower aplica registros replicados de forma idempotente por `seq`.
#[test]
fn replicacion_follower_es_idempotente_y_valida_evento() {
    let dir_lider = crear_dir_temporal("wal_lider");
    let dir_follower = crear_dir_temporal("wal_follower");

    let gestor_lider = GestorWal::nuevo(&dir_lider).expect("gestor lider");
    let gestor_follower = GestorWal::nuevo(&dir_follower).expect("gestor follower");

    let r1 = gestor_lider
        .registrar(
            1,
            500,
            "TX-1-P10",
            TipoOperacionWal::ReservaTemporal {
                cliente_id: 99,
                monto: 0,
                asientos: vec![3, 4],
                expira_ts: 120_500,
            },
        )
        .expect("registro 1");
    let r2 = gestor_lider
        .registrar(
            1,
            600,
            "TX-1-P10",
            TipoOperacionWal::VentaConfirmada {
                asientos: vec![3, 4],
                ticket_ids: vec![String::from("EV1-S3-P10"), String::from("EV1-S4-P10")],
            },
        )
        .expect("registro 2");

    assert!(gestor_follower.aplicar_replicado(&r1).expect("aplicar r1"));
    // Reenvío duplicado de r1 debe ignorarse sin error
    assert!(!gestor_follower
        .aplicar_replicado(&r1)
        .expect("reintento r1"));
    assert!(gestor_follower.aplicar_replicado(&r2).expect("aplicar r2"));
    assert_eq!(gestor_follower.ultimo_seq(1).expect("seq follower"), 2);
    assert_eq!(gestor_follower.leer_evento(1).expect("leer").len(), 2);

    // Verificar detección de evento incompatible al usar WalEvento directamente
    let mut wal_ev2 = WalEvento::abrir(&dir_follower, 2).expect("abrir wal 2");
    let err = wal_ev2.aplicar_replicado(&r1).unwrap_err();
    assert!(matches!(
        err,
        ErrorPersistencia::EventoIncompatible {
            esperado: 2,
            recibido: 1
        }
    ));

    let _ = fs::remove_dir_all(&dir_lider);
    let _ = fs::remove_dir_all(&dir_follower);
}

/// Verifica concurrencia multi-hilo en `GestorWal` escribiendo en paralelo sobre varios eventos.
#[test]
fn gestor_wal_soporta_escrituras_concurrentes_sin_corrupcion() {
    let dir = crear_dir_temporal("wal_concurrente");
    let gestor = Arc::new(GestorWal::nuevo_con_sincronizacion(&dir, false).expect("gestor"));

    let mut handles = Vec::new();
    for hilo in 0..8u32 {
        let gestor_clon = Arc::clone(&gestor);
        handles.push(thread::spawn(move || {
            let evento_id = (hilo % 2) + 1; // 4 hilos compiten por evento 1 y 4 por evento 2
            for op in 0..25u64 {
                let tx = format!("TX-{evento_id}-P{}", u64::from(hilo) * 100 + op + 1);
                gestor_clon
                    .registrar(
                        evento_id,
                        op * 10,
                        tx,
                        TipoOperacionWal::ReservaCancelada {
                            asientos: vec![1],
                            motivo: String::from("prueba concurrente"),
                        },
                    )
                    .expect("append concurrente");
            }
        }));
    }

    for h in handles {
        h.join().expect("hilo exitoso");
    }

    for evento_id in [1u32, 2u32] {
        let registros = gestor.leer_evento(evento_id).expect("leer registros");
        assert_eq!(registros.len(), 100);
        // Secuencias estrictamente crecientes 1..=100 sin huecos ni duplicados
        for (idx, reg) in registros.iter().enumerate() {
            assert_eq!(reg.seq, (idx as u64) + 1);
            assert_eq!(reg.evento_id, evento_id);
        }
    }

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica `MotorConWal` integrado con `MotorMutex` y reconstrucción tras simular caída.
#[test]
fn motor_con_wal_persiste_y_recupera_estado_completo() {
    let dir = crear_dir_temporal("motor_con_wal");

    {
        let evento = Evento::nuevo(1, "Partido", 2, 5).expect("evento");
        let motor_interno: Arc<dyn MotorTransaccional> = Arc::new(MotorMutex::nuevo(vec![evento]));
        let gestor_wal = Arc::new(GestorWal::nuevo(&dir).expect("wal"));
        let motor = MotorConWal::nuevo(motor_interno, gestor_wal);

        // Pedido 1: reserva + compra confirmada + ingreso en molinete de 1 ticket
        motor
            .reservar_asientos(1, &[1, 2], 1, 10_000)
            .expect("reservar 1");
        let tickets = motor.confirmar_reserva(1, 1).expect("confirmar 1");
        assert_eq!(tickets.len(), 2);
        assert!(motor
            .validar_ingreso(1, &tickets[0].ticket_id, 3)
            .expect("validar ticket 0"));

        // Pedido 2: reserva + liberación
        motor
            .reservar_asientos(1, &[3, 4], 2, 10_500)
            .expect("reservar 2");
        motor.liberar_reserva(1, 2).expect("liberar 2");

        // Pedido 3: reserva en vuelo (simula caída antes de cobrar/confirmar)
        motor
            .reservar_asientos(1, &[5], 3, 11_000)
            .expect("reservar 3");
    }

    // Simular reinicio del nodo y reconstrucción desde el WAL
    let gestor_nuevo = GestorWal::nuevo(&dir).expect("reabrir wal");
    let evento_nuevo = Evento::nuevo(1, "Partido", 2, 5).expect("evento nuevo");
    let mut recuperado =
        ReconstructorWal::reconstruir_evento(&gestor_nuevo, evento_nuevo).expect("reconstruir");

    // 2 vendidos (1,2), 1 reservado (5), 7 libres
    assert_eq!(
        recuperado.estado.evento().contar_por_estado(12_000),
        (7, 1, 2)
    );
    // Ticket 1 ya usado, ticket 2 todavía válido
    assert!(!recuperado.estado.validar_ingreso("EV1-S1-P1"));
    assert!(recuperado.estado.validar_ingreso("EV1-S2-P1"));
    // Pedido 3 debe aparecer como única operación huérfana
    assert_eq!(recuperado.operaciones_huerfanas.len(), 1);
    assert_eq!(recuperado.operaciones_huerfanas[0].pedido_id, 3);
    assert_eq!(recuperado.operaciones_huerfanas[0].asientos, vec![5]);

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica `GestorWal::para_nodo` y el hook `ReplicadorWal` (éxito y rollback ante fallo).
#[test]
fn motor_con_wal_replica_y_revierte_si_falla_quorum() {
    use std::sync::Mutex;
    use tp_besteffort::persistencia::ReplicadorWal;

    struct ReplicadorMock {
        fallar: bool,
        recibidos: Mutex<Vec<RegistroWalEvento>>,
    }

    impl ReplicadorWal for ReplicadorMock {
        fn replicar(&self, registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia> {
            if self.fallar {
                return Err(ErrorPersistencia::Recuperacion(String::from(
                    "Timeout esperando ACK de réplica",
                )));
            }
            self.recibidos.lock().unwrap().push(registro.clone());
            Ok(())
        }
    }

    let dir_base = crear_dir_temporal("wal_replicador");
    let wal_nodo1 = Arc::new(GestorWal::para_nodo(&dir_base, 1).expect("wal nodo 1"));
    assert!(wal_nodo1.directorio().ends_with("nodo_1"));

    let replicador_ok = Arc::new(ReplicadorMock {
        fallar: false,
        recibidos: Mutex::new(Vec::new()),
    });
    let motor_interno: Arc<dyn MotorTransaccional> = Arc::new(MotorMutex::nuevo(vec![
        Evento::nuevo(1, "Evento", 2, 4).expect("evento"),
    ]));
    let motor_ok = MotorConWal::con_replicador(
        Arc::clone(&motor_interno),
        Arc::clone(&wal_nodo1),
        Arc::clone(&replicador_ok) as Arc<dyn ReplicadorWal>,
    );

    motor_ok
        .reservar_asientos(1, &[1, 2], 1, 1000)
        .expect("reserva replicada");
    assert_eq!(replicador_ok.recibidos.lock().unwrap().len(), 1);

    // Regla: sin quórum devuelve OperacionIncierta, NO trunca ni reutiliza `seq` y
    // mantiene los asientos 3 y 4 en estado tentativo (PendienteReserva) bloqueados.
    let replicador_falla = Arc::new(ReplicadorMock {
        fallar: true,
        recibidos: Mutex::new(Vec::new()),
    });
    let motor_falla = MotorConWal::con_replicador(
        Arc::clone(&motor_interno),
        Arc::clone(&wal_nodo1),
        replicador_falla as Arc<dyn ReplicadorWal>,
    );
    let err = motor_falla
        .reservar_asientos(1, &[3, 4], 2, 2000)
        .expect_err("sin quórum debe responder OperacionIncierta");
    assert!(matches!(err, ErrorReserva::OperacionIncierta(_)));
    assert_eq!(wal_nodo1.ultimo_seq(1).unwrap(), 2, "seq=2 no se revoca");
    assert!(
        motor_interno
            .reservar_asientos(1, &[3, 4], 99, 2500)
            .is_err(),
        "asientos pendientes no pueden ser tocados por otro pedido"
    );

    let _ = fs::remove_dir_all(&dir_base);
}

/// Verifica `ResolutorHuerfanas` con respuestas `Aprobado`, `Rechazado` e `Incierto`.
#[test]
fn resolutor_huerfanas_confirma_libera_y_deja_pendientes_segun_pagos() {
    use tp_besteffort::compra::{GestorPagos, ResultadoCobro};
    use tp_besteffort::persistencia::ResolutorHuerfanas;
    use tp_besteffort::protocolo::SolicitudPagoJson;

    struct PagosFailoverMock;

    impl GestorPagos for PagosFailoverMock {
        fn cobrar(&self, solicitud: &SolicitudPagoJson) -> ResultadoCobro {
            match solicitud.transaccion_id.as_str() {
                "TX-1-P1" => ResultadoCobro::Aprobado,
                "TX-1-P2" => ResultadoCobro::Rechazado {
                    motivo: String::from("Sin fondos"),
                },
                _ => ResultadoCobro::Incierto {
                    motivo: String::from("Timeout red"),
                },
            }
        }
    }

    let dir = crear_dir_temporal("wal_failover");
    let wal = Arc::new(GestorWal::para_nodo(&dir, 2).expect("wal nodo 2"));
    let evento = Evento::nuevo(1, "Evento", 2, 5).expect("evento");
    let motor_interno: Arc<dyn MotorTransaccional> = Arc::new(MotorMutex::nuevo(vec![evento]));
    let motor = MotorConWal::nuevo(motor_interno, Arc::clone(&wal));

    // Tres reservas que quedan en vuelo
    motor.reservar_asientos(1, &[1], 1, 1000).expect("res 1");
    motor.reservar_asientos(1, &[2], 2, 1000).expect("res 2");
    motor.reservar_asientos(1, &[3], 3, 1000).expect("res 3");

    let registros = wal.leer_evento(1).expect("leer wal");
    let huerfanas = ReconstructorWal::detectar_operaciones_huerfanas(&registros);
    assert_eq!(huerfanas.len(), 3);

    let resumen = ResolutorHuerfanas::resolver(&huerfanas, &motor, &PagosFailoverMock);
    assert_eq!(resumen.total_procesadas(), 3);
    assert_eq!(resumen.confirmadas, vec!["TX-1-P1"]);
    assert_eq!(resumen.liberadas, vec!["TX-1-P2"]);
    assert_eq!(resumen.pendientes.len(), 1);
    assert_eq!(resumen.pendientes[0].transaccion_id, "TX-1-P3");

    // Reconstruyendo el WAL tras el failover solo debe quedar TX-1-P3 como huérfana
    let evento_nuevo = Evento::nuevo(1, "Evento", 2, 5).expect("evento nuevo");
    let recuperado = ReconstructorWal::reconstruir_evento(&wal, evento_nuevo).expect("reconstruir");
    assert_eq!(recuperado.operaciones_huerfanas.len(), 1);
    assert_eq!(
        recuperado.operaciones_huerfanas[0].transaccion_id,
        "TX-1-P3"
    );
    // 1 vendido (asiento 1), 1 reservado (asiento 3), 8 libres (incluye asiento 2 liberado)
    assert_eq!(
        recuperado.estado.evento().contar_por_estado(2000),
        (8, 1, 1)
    );

    let _ = fs::remove_dir_all(&dir);
}

/// Regresión Bug 1: libera y reserva el mismo asiento en paralelo desde múltiples hilos y valida
/// que el WAL conserva el orden exacto de memoria y se puede reproducir sin errores.
#[test]
fn motor_con_wal_mantiene_orden_exacto_bajo_contencion_en_mismo_asiento() {
    let dir = crear_dir_temporal("wal_orden_concurrente");
    let wal = Arc::new(GestorWal::nuevo_con_sincronizacion(&dir, false).expect("wal"));
    let evento = Evento::nuevo(1, "Evento Caliente", 1, 2).expect("evento");
    let motor_interno: Arc<dyn MotorTransaccional> = Arc::new(MotorMutex::nuevo(vec![evento]));
    let motor = Arc::new(MotorConWal::nuevo(motor_interno, Arc::clone(&wal)));

    let mut handles = Vec::new();
    for hilo in 0..8u64 {
        let motor_clon = Arc::clone(&motor);
        handles.push(thread::spawn(move || {
            for iter in 0..30u64 {
                let pedido = hilo * 100 + iter + 1;
                let ahora = 10_000 + iter;
                if motor_clon.reservar_asientos(1, &[1], pedido, ahora).is_ok() {
                    motor_clon
                        .liberar_reserva(1, pedido)
                        .expect("liberar reserva propia");
                }
            }
        }));
    }

    for h in handles {
        h.join().expect("join hilo");
    }

    // Reproducir todo el WAL desde cero: si alguna ReservaTemporal hubiera quedado antes de la
    // ReservaCancelada previa, `reconstruir_evento` fallaría con AsientoNoDisponible(1).
    let evento_nuevo = Evento::nuevo(1, "Evento Caliente", 1, 2).expect("evento nuevo");
    let recuperado = ReconstructorWal::reconstruir_evento(&wal, evento_nuevo)
        .expect("el replay del WAL debe coincidir con el orden real en memoria");
    assert!(!recuperado.tiene_huerfanas());
    assert_eq!(
        recuperado.estado.evento().contar_por_estado(20_000),
        (2, 0, 0)
    );

    let _ = fs::remove_dir_all(&dir);
}

/// Regresión Bug 2: si falla la persistencia/replicación al confirmar, la RAM NO debe quedar en
/// `Vendido` de forma irreversible (verdadero Write-Ahead).
#[test]
fn motor_con_wal_fallo_al_confirmar_no_muta_memoria_a_vendido() {
    use std::sync::atomic::AtomicBool;
    use tp_besteffort::persistencia::ReplicadorWal;

    struct ReplicadorConFallaControlada {
        fallar: AtomicBool,
    }

    impl ReplicadorWal for ReplicadorConFallaControlada {
        fn replicar(&self, _registro: &RegistroWalEvento) -> Result<(), ErrorPersistencia> {
            if self.fallar.load(Ordering::SeqCst) {
                return Err(ErrorPersistencia::Recuperacion(String::from(
                    "Fallo simulado de disco o quórum",
                )));
            }
            Ok(())
        }
    }

    let dir = crear_dir_temporal("wal_confirmar_falla");
    let wal = Arc::new(GestorWal::nuevo(&dir).expect("wal"));
    let replicador = Arc::new(ReplicadorConFallaControlada {
        fallar: AtomicBool::new(false),
    });
    let evento = Evento::nuevo(1, "Final", 1, 4).expect("evento");
    let motor_interno: Arc<dyn MotorTransaccional> = Arc::new(MotorMutex::nuevo(vec![evento]));
    let motor = MotorConWal::con_replicador(
        Arc::clone(&motor_interno),
        wal,
        Arc::clone(&replicador) as Arc<dyn ReplicadorWal>,
    );

    // 1. Reservar funciona normalmente
    motor
        .reservar_asientos(1, &[1, 2], 1, 1000)
        .expect("reservar");

    // 2. Activar fallo antes de confirmar: devuelve OperacionIncierta SIN pasar a Vendido en RAM,
    //  y mantiene el pedido en `Confirmando` (nadie puede liberarlo ni desalojarlo).
    replicador.fallar.store(true, Ordering::SeqCst);
    let err = motor
        .confirmar_reserva(1, 1)
        .expect_err("sin quórum debe responder OperacionIncierta");
    assert!(matches!(err, ErrorReserva::OperacionIncierta(_)));
    let resumen = motor.listar_eventos(1000).expect("listar");
    assert_eq!(resumen[0].vendidos, 0, "no debe quedar Vendido sin quórum");
    assert!(
        matches!(
            motor.liberar_reserva(1, 1),
            Err(ErrorReserva::OperacionPendiente(1))
        ),
        "una confirmación en vuelo no puede ser liberada"
    );

    // 3. Al recuperarse el quórum y comprometerse una nueva operación (seq=3), el pipeline
    //  completa en orden seq=2 (Confirmar) y seq=3 (Reservar asientos 3..4).
    replicador.fallar.store(false, Ordering::SeqCst);
    motor
        .reservar_asientos(1, &[3, 4], 2, 2000)
        .expect("nueva operación compromete seq=2 y seq=3 en orden");
    let resumen_final = motor.listar_eventos(2000).expect("listar final");
    assert_eq!(resumen_final[0].vendidos, 2);

    let _ = fs::remove_dir_all(&dir);
}

/// Verifica que `registrar_reservas_recuperadas` conserva los asientos reales tras un reinicio.
#[test]
fn motor_con_wal_preserva_asientos_de_reservas_recuperadas_al_liberar() {
    let dir = crear_dir_temporal("wal_recuperadas");
    let wal = Arc::new(GestorWal::nuevo(&dir).expect("wal"));

    // Simular un nodo previo que dejó una reserva en vuelo
    {
        let evento = Evento::nuevo(1, "Evento", 1, 4).expect("evento");
        let motor_interno: Arc<dyn MotorTransaccional> = Arc::new(MotorMutex::nuevo(vec![evento]));
        let motor = MotorConWal::nuevo(motor_interno, Arc::clone(&wal));
        motor
            .reservar_asientos(1, &[2, 3], 7, 5000)
            .expect("reservar");
    }

    // Reinicio: reconstruimos estado y sembramos las huérfanas en el nuevo MotorConWal
    let evento_base = Evento::nuevo(1, "Evento", 1, 4).expect("evento base");
    let recuperado = ReconstructorWal::reconstruir_evento(&wal, evento_base).expect("reconstruir");
    assert_eq!(recuperado.operaciones_huerfanas.len(), 1);

    let motor_interno: Arc<dyn MotorTransaccional> = Arc::new(MotorMutex::nuevo(vec![
        Evento::nuevo(1, "Evento", 1, 4).unwrap(),
    ]));
    motor_interno
        .reservar_asientos(1, &[2, 3], 7, 5000)
        .expect("estado equivalente en motor");
    let motor = MotorConWal::nuevo(motor_interno, Arc::clone(&wal));
    motor
        .registrar_reservas_recuperadas(&recuperado.operaciones_huerfanas)
        .expect("sembrar reservas");

    motor.liberar_reserva(1, 7).expect("liberar tras reinicio");

    let registros = wal.leer_evento(1).expect("leer wal");
    let ultimo = registros.last().expect("debe existir ReservaCancelada");
    assert!(matches!(
        &ultimo.tipo,
        TipoOperacionWal::ReservaCancelada { asientos, .. } if asientos == &vec![2, 3]
    ));

    let _ = fs::remove_dir_all(&dir);
}

/// Regresión Crash Safety: tras una cola truncada sin `\n`, reabrir `WalEvento` debe truncar
/// físicamente la basura antes de anexar nuevos registros, evitando corrupción intermedia.
#[test]
fn wal_reabrir_trunca_cola_corrupta_y_permite_seguir_escribiendo() {
    let dir = crear_dir_temporal("wal_truncar_cola");
    let ruta = WalEvento::ruta_para_evento(&dir, 9);

    {
        let mut wal = WalEvento::abrir(&dir, 9).expect("abrir wal");
        wal.registrar(
            100,
            "TX-9-P1",
            TipoOperacionWal::ReservaTemporal {
                cliente_id: 1,
                monto: 0,
                asientos: vec![1],
                expira_ts: 120_100,
            },
        )
        .expect("seq 1");
    }

    // Simular kill -9 dejando una línea parcial SIN salto de línea final
    {
        let mut archivo = OpenOptions::new().append(true).open(&ruta).expect("abrir");
        archivo
            .write_all(br#"{"evento_id":9,"seq":2,"trunca"#)
            .expect("escribir basura");
    }

    // Reabrir, escribir un nuevo registro (seq 2) y cerrar
    {
        let mut wal = WalEvento::abrir(&dir, 9).expect("reabrir y truncar cola");
        assert_eq!(wal.ultimo_seq(), 1);
        let r2 = wal
            .registrar(
                200,
                "TX-9-P1",
                TipoOperacionWal::VentaConfirmada {
                    asientos: vec![1],
                    ticket_ids: vec![String::from("EV9-S1-P1")],
                },
            )
            .expect("escribir seq 2 tras truncado");
        assert_eq!(r2.seq, 2);
    }

    // Reabrir por segunda vez: debe leer ambos registros sin error de deserialización
    let registros = WalEvento::leer_registros_desde_ruta(&ruta).expect("leer limpio");
    assert_eq!(registros.len(), 2);
    assert_eq!(registros[0].seq, 1);
    assert_eq!(registros[1].seq, 2);

    let _ = fs::remove_dir_all(&dir);
}

/// Regresión Replay: una reserva vencida desalojada por otro pedido no debe quedar como huérfana.
#[test]
fn reconstructor_descarta_huerfana_desalojada_por_vencimiento() {
    let registros = vec![
        RegistroWalEvento::nuevo(
            1,
            1,
            1_000,
            "TX-1-P1",
            TipoOperacionWal::ReservaTemporal {
                cliente_id: 1,
                monto: 0,
                asientos: vec![1, 2],
                expira_ts: 5_000,
            },
        ),
        RegistroWalEvento::nuevo(
            1,
            2,
            6_000,
            "TX-1-P2",
            TipoOperacionWal::ReservaTemporal {
                cliente_id: 2,
                monto: 0,
                asientos: vec![2],
                expira_ts: 126_000,
            },
        ),
    ];

    let evento = Evento::nuevo(1, "Evento", 1, 4).expect("evento");
    let recuperado =
        ReconstructorWal::reconstruir_desde_registros(evento, &registros).expect("reconstruir");

    // P1 fue desalojada al vencer; solo P2 sigue activa en memoria y como huérfana
    assert_eq!(recuperado.operaciones_huerfanas.len(), 1);
    assert_eq!(
        recuperado.operaciones_huerfanas[0].transaccion_id,
        "TX-1-P2"
    );
    assert_eq!(
        recuperado.estado.evento().contar_por_estado(7_000),
        (3, 1, 0)
    );
}

/// Regresión Gaps: `aplicar_replicado` debe rechazar registros con `seq > ultimo_seq + 1` para
/// garantizar que ningún Follower quede con huecos en su WAL.
#[test]
fn replicacion_follower_rechaza_gaps_en_secuencia() {
    let dir = crear_dir_temporal("wal_sin_gaps");
    let mut wal = WalEvento::abrir(&dir, 1).expect("abrir wal");

    let r1 = RegistroWalEvento::nuevo(
        1,
        1,
        100,
        "TX-1-P1",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 1,
            asientos: vec![1],
            expira_ts: 120_100,
            monto: 1000,
        },
    );
    let r3 = RegistroWalEvento::nuevo(
        1,
        3,
        300,
        "TX-1-P2",
        TipoOperacionWal::ReservaTemporal {
            cliente_id: 2,
            asientos: vec![2],
            expira_ts: 120_300,
            monto: 1000,
        },
    );

    assert!(wal.aplicar_replicado(&r1).expect("aplicar seq 1"));
    let err = wal.aplicar_replicado(&r3).unwrap_err();
    assert!(matches!(
        err,
        ErrorPersistencia::SecuenciaInvalida {
            esperada: 2,
            recibida: 3
        }
    ));
    assert_eq!(wal.ultimo_seq(), 1);

    let _ = fs::remove_dir_all(&dir);
}
