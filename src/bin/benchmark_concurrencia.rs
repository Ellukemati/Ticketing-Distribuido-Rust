//! Una corrida del benchmark de concurrencia: imprime una línea de CSV.
//!
//! Uso: `benchmark_concurrencia --variante mutex|mpsc|desacoplado|referencia --escenario e1|e2
//! --hilos N --llamadas N [--semilla N]`, o `benchmark_concurrencia --encabezado` para
//! imprimir los nombres de las columnas. Termina con código distinto de cero si los
//! argumentos son inválidos, si se rompe una invariante de consistencia o si la corrida no
//! es válida (por ejemplo, porque el evento se agotó).

use std::process::ExitCode;
use tp_besteffort::benchmark::concurrencia::{
    ejecutar_con_motor, ejecutar_referencia, ConfiguracionCorrida, ErrorBenchmark, InformeCorrida,
    PlanDeCarga, Variante,
};
use tp_besteffort::concurrencia::{MotorDesacoplado, MotorMpsc, MotorMutex};
use tp_besteffort::dominio::{Evento, MotorReserva};

/// Crea un motor y lo mide, después de calentar con otro motor descartable del mismo tipo.
///
/// El calentamiento no gasta capacidad del motor que se mide.
fn medir<M: MotorReserva>(
    config: &ConfiguracionCorrida,
    crear: fn(Vec<Evento>) -> M,
) -> Result<InformeCorrida, ErrorBenchmark> {
    let calentamiento = config.para_calentamiento();
    let descartable = crear(PlanDeCarga::nuevo(&calentamiento)?.eventos()?);
    ejecutar_con_motor(&calentamiento, &descartable)?;
    drop(descartable);

    let motor = crear(PlanDeCarga::nuevo(config)?.eventos()?);
    ejecutar_con_motor(config, &motor)
}

/// Interpreta los argumentos, mide y devuelve la línea de CSV.
fn ejecutar(args: &[String]) -> Result<String, ErrorBenchmark> {
    let config = ConfiguracionCorrida::desde_argumentos(args)?;
    let informe = match config.variante {
        Variante::Mutex => medir(&config, MotorMutex::nuevo)?,
        Variante::Mpsc => medir(&config, MotorMpsc::nuevo)?,
        Variante::Desacoplado => medir(&config, MotorDesacoplado::nuevo)?,
        Variante::Referencia => {
            ejecutar_referencia(&config.para_calentamiento())?;
            ejecutar_referencia(&config)?
        }
    };
    Ok(informe.a_csv())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--encabezado") {
        println!("{}", InformeCorrida::encabezado_csv());
        return ExitCode::SUCCESS;
    }
    match ejecutar(&args) {
        Ok(linea) => {
            println!("{linea}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.codigo_salida())
        }
    }
}
