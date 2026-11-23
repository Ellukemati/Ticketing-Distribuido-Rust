//! Tests de integración para el Sharded WAL, Crash Recovery, Failover y MotorConWal.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use tp_besteffort::concurrencia::MotorMutex;
use tp_besteffort::dominio::{EstadoAsiento, Evento, MotorReserva};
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
        let motor_interno: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(vec![evento]));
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
    let motor_interno: Arc<dyn MotorReserva> =
        Arc::new(MotorMutex::nuevo(vec![
            Evento::nuevo(1, "Evento", 2, 4).expect("evento")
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

    // Si falla la replicación (ej. sin quórum), debe devolver error y revertir la reserva en RAM
    let replicador_falla = Arc::new(ReplicadorMock {
        fallar: true,
        recibidos: Mutex::new(Vec::new()),
    });
    let motor_falla = MotorConWal::con_replicador(
        Arc::clone(&motor_interno),
        wal_nodo1,
        replicador_falla as Arc<dyn ReplicadorWal>,
    );
    assert!(motor_falla.reservar_asientos(1, &[3, 4], 2, 2000).is_err());

    // Los asientos 3 y 4 deben seguir libres en el motor interno tras el rollback
    assert!(motor_interno
        .reservar_asientos(1, &[3, 4], 99, 2500)
        .is_ok());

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
    let motor_interno: Arc<dyn MotorReserva> = Arc::new(MotorMutex::nuevo(vec![evento]));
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
