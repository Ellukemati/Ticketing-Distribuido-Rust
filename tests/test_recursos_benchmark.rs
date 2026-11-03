//! Pruebas de la medición de recursos de la ventana: análisis de `/proc` y diferencia de muestras.
//!
//! Las lecturas reales de `/proc` solo se comprueban en Linux, que es lo que exige el TP.

use std::collections::HashMap;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};
use tp_besteffort::benchmark::concurrencia::muestra_recursos::{
    parsear_cambios_de_contexto, parsear_pico_rss, parsear_schedstat,
};
use tp_besteffort::benchmark::concurrencia::{ConsumoHilo, ConsumoVentana, MuestraRecursos};

const STATUS: &str = "Name:\tcat\n\
VmPeak:\t   10000 kB\n\
VmHWM:\t    6588 kB\n\
VmRSS:\t    6000 kB\n\
voluntary_ctxt_switches:\t12\n\
nonvoluntary_ctxt_switches:\t3\n";

fn muestra(hilos: &[(u32, u64, u64, u64)]) -> MuestraRecursos {
    MuestraRecursos {
        hilos: hilos
            .iter()
            .map(|&(tid, cpu_ns, vol, invol)| {
                (
                    tid,
                    ConsumoHilo {
                        cpu_ns,
                        cambios_voluntarios: vol,
                        cambios_involuntarios: invol,
                    },
                )
            })
            .collect::<HashMap<_, _>>(),
    }
}

#[test]
fn r1_schedstat_se_interpreta_y_rechaza_basura() {
    assert_eq!(parsear_schedstat("123456 789 4\n"), Some(123_456));
    assert_eq!(parsear_schedstat("0 0 1"), Some(0));
    assert_eq!(parsear_schedstat(""), None);
    assert_eq!(parsear_schedstat("no-es-un-numero 1 2"), None);
}

#[test]
fn r2_status_entrega_cambios_de_contexto_y_pico_de_memoria() {
    assert_eq!(parsear_cambios_de_contexto(STATUS), Some((12, 3)));
    assert_eq!(parsear_pico_rss(STATUS), Some(6588));
    assert_eq!(parsear_cambios_de_contexto("Name:\tcat\n"), None);
    assert_eq!(parsear_pico_rss("Name:\tcat\n"), None);
}

#[test]
fn r3_la_diferencia_se_calcula_hilo_por_hilo() {
    let antes = muestra(&[(1, 1_000_000, 10, 1), (2, 2_000_000, 5, 0)]);
    let despues = muestra(&[(1, 4_000_000, 15, 2), (2, 2_500_000, 9, 0)]);

    let consumo = ConsumoVentana::entre(Some(&antes), Some(&despues), Some(4096));

    assert_eq!(consumo.cpu_ms, Some(3.5));
    assert_eq!(consumo.cambios_voluntarios, Some(9));
    assert_eq!(consumo.cambios_involuntarios, Some(1));
    assert_eq!(consumo.rss_pico_kb, Some(4096));
}

#[test]
fn r4_un_hilo_nacido_dentro_de_la_ventana_cuenta_completo() {
    let antes = muestra(&[(1, 1_000_000, 0, 0)]);
    let despues = muestra(&[(1, 1_000_000, 0, 0), (7, 2_000_000, 3, 1)]);

    let consumo = ConsumoVentana::entre(Some(&antes), Some(&despues), None);

    assert_eq!(consumo.cpu_ms, Some(2.0));
    assert_eq!(consumo.cambios_voluntarios, Some(3));
    assert_eq!(consumo.cambios_involuntarios, Some(1));
}

#[test]
fn r5_sin_muestras_no_se_inventan_datos_pero_se_conserva_la_memoria() {
    let consumo = ConsumoVentana::entre(None, None, Some(2048));

    assert_eq!(consumo.cpu_ms, None);
    assert_eq!(consumo.cambios_voluntarios, None);
    assert_eq!(consumo.cambios_involuntarios, None);
    assert_eq!(consumo.rss_pico_kb, Some(2048));
}

/// Trabaja en la CPU durante al menos `duracion` sin dormir.
fn ocupar_la_cpu(duracion: Duration) {
    let inicio = Instant::now();
    let mut acumulado = 0u64;
    while inicio.elapsed() < duracion {
        acumulado = std::hint::black_box(acumulado.wrapping_add(1));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn r6_una_muestra_real_mide_la_cpu_de_otro_hilo_y_no_la_del_que_mide() {
    // El hilo auxiliar trabaja 100 ms y espera, vivo, a que se tome la segunda muestra.
    let barreras = [Barrier::new(2), Barrier::new(2), Barrier::new(2)];
    let consumo = thread::scope(|s| {
        s.spawn(|| {
            barreras[0].wait();
            ocupar_la_cpu(Duration::from_millis(100));
            barreras[1].wait();
            barreras[2].wait();
        });
        let antes = MuestraRecursos::tomar().expect("/proc debe poder leerse en Linux");
        barreras[0].wait();
        barreras[1].wait();
        let despues = MuestraRecursos::tomar().expect("segunda muestra");
        barreras[2].wait();

        let propio = MuestraRecursos::tid_actual().expect("tid propio");
        assert!(!antes.hilos.contains_key(&propio), "se midió a sí mismo");
        assert!(!despues.hilos.contains_key(&propio), "se midió a sí mismo");
        ConsumoVentana::entre(Some(&antes), Some(&despues), None)
    });

    let cpu_ms = consumo.cpu_ms.expect("cpu medida");
    assert!(
        (80.0..400.0).contains(&cpu_ms),
        "100 ms de trabajo de otro hilo midieron {cpu_ms} ms de CPU"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn r7_el_pico_de_memoria_se_puede_reiniciar() {
    const MEGAS: usize = 64;
    let mut bloque = vec![0u8; MEGAS * 1024 * 1024];
    // Tocar cada página para que cuente como memoria residente.
    for pagina in bloque.chunks_mut(4096) {
        pagina[0] = 1;
    }
    std::hint::black_box(&bloque);
    let con_bloque = MuestraRecursos::pico_rss_kb().expect("pico con el bloque");
    drop(bloque);

    MuestraRecursos::reiniciar_pico_rss();
    let reiniciado = MuestraRecursos::pico_rss_kb().expect("pico reiniciado");

    assert!(con_bloque >= (MEGAS as u64) * 1024);
    // Si el sistema no permite reiniciar, el pico sigue siendo el de antes: solo se exige
    // que nunca crezca.
    assert!(reiniciado <= con_bloque);
}
