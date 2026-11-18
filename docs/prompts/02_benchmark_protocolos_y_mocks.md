# Registro de Interacción con IA #02 - Benchmarking de Protocolos y Mocks Externos

- **Fecha**: 2026-11-02
- **Autor / Equipo**: Matias Ezequiel Dundic
- **Componente / Decisión**: Benchmarking comparativo NDJSON vs Protobuf / gRPC, arquitectura modular del runner de métricas, mocks de Pagos y Mail con idempotencia, y definición desacoplada del trait `MotorReserva`.
- **Modelo / Herramienta utilizada**: Antigravity (Gemini 3.8 Flash)

---

## 1. Contexto y Objetivo de la Consulta

En la cursada se debatió sobre la ineficiencia de adoptar ciegamente JSON en entornos de alta concurrencia debido al costo de parseo de strings y el ancho de banda redundante. La cátedra exige justificar las decisiones de diseño mediante prototipos medibles empíricamente.

Los objetivos planificados para esta etapa fueron:

1. Diseñar un **framework de benchmarking modular, desacoplado y versátil** en `src/benchmark/`, de modo que pueda ser reutilizado tanto para protocolos como para las comparativas de motores de concurrencia y modelos de atención de red.
2. Evaluar empíricamente en Linux el rendimiento de **NDJSON (`serde_json`) frente a Protocol Buffers (`prost`)**, midiendo tamaño de carga útil en bytes, velocidad de serialización/deserialización en memoria y throughput/latencia p95/p99 sobre sockets TCP reales en loopback.
3. Implementar los dos servicios externos simulados (**`mock_pagos`** y **`mock_mail`**) como procesos CLI independientes que escuchen por TCP, impriman en consola resultados o errores, simulen latencia y fallas configurables, garanticen **idempotencia** ante reintentos de cobro y persistan registros en `logs/`.
4. Dejar el esqueleto de dominio y el trait de abstracción **`MotorReserva`** listo para conectar posteriormente los distintos motores concurrentes (`Mutex`, `MPSC`, `Actix`).
5. Cumplir estrictamente con las reglas de la cátedra: **1 tipo de dato (`struct` o `enum`) por archivo `.rs`**, cero bloques `unsafe`, cero warnings de `clippy`, documentación `///` (`cargo doc`) y uso de crates autorizados.

---

## 2. Prompts Utilizados

### Prompt 1: Definición Inicial de Benchmarking, Protocolos y Mocks

```text
Buenas, informate sobre el proyecto leyendo todos los docs, mds y skills del repo. quiero hacer benchmarking de protocolos json y grpc para poder implementar justificadamente el protocolo del programa. el benchmarking quiero modularizarlo y hacerlo independiente, ya que todos vamos a usarlo para distintas cosas, asi que debe ser moldeable o versatil. luego hay que hacer los mocks de mail y pagos sencillos, que impriman en la terminal resultados o errores. tal vez al final dejarle un puntapie y los crates necesarios hechos para que arranque con la implementacion del algoritmo y logica de negocio con sus posibilidades y benchmarks.
documenta lo que hagas bien segun lo especificado en los documentos del proyecto y lo pedido por la catedra. vamos a hacer en este chat un nuevo documento de prompts, que seria el numero 2. cualquier cosa preguntame
```

### Prompt 2: Refactorización a Constantes y Buenas Prácticas

```text
quiero que se usen defaults y constantes en un archivo de constantes. nada de numeros magicos. quiero siempre buenas convenciones de codigo, linting y testing adecuado y con buen coverage sin exagerar. en español todo, como venimos hasta ahora
```

### Prompt 3: Discusión Arquitectónica sobre gRPC y Tonic

```text
por que descartamos grpcs? no vale la pena usar tonic? el aumento en eficiencia no vale la pena? y los bytes desperdiciados por usar json?
```

### Prompt 4: Análisis Teórico de Rendimiento vs Complejidad

```text
aun sacando lo de los crates autorizados, no conviene?
```

### Prompt 5: Viabilidad de Protobuf sobre TCP Nativo

```text
Protobuf binario sobre sockets TCP nativos tiene contras? es todo lo bueno de rpc sin tonic?
```

---

## 3. Resumen de la Respuesta / Propuesta de la IA

1. **Framework de Benchmarking**:
   - Propuso una arquitectura de métricas basada en 4 entidades individuales: `ConfiguracionBenchmark`, `ResultadoBenchmark`, `RunnerBenchmark` y `ReporteComparativo`.
   - Soporte para corridas secuenciales y multihilo en `std::thread`, cálculo automático de percentiles (p50, p95, p99), throughput en ops/seg y MB/seg, y generación automática de tablas en consola y Markdown.
2. **Protocolo y Serialización**:
   - Planteó la comparación de las tramas del sistema (`SugerirRequest`, `SugerirResponse`, `ReservarRequest`, `ReservarResponse`, `IngresoRequest`, `IngresoResponse`).
   - Propuso inicialmente integrar `tonic-build` / `prost-build` con scripts de generación de código `.proto` y sockets TCP loopback.
3. **Mocks de Pagos y Mails**:
   - `mock_pagos`: Servidor TCP con parsing JSON por línea, retardo configurable (`--latencia-ms`), simulación estocástica de fallos (`--tasa-rechazo`, `--tasa-error`), persistencia en `logs/pagos_mes.jsonl` y tabla `HashMap` sincronizada para control de idempotencia de transacciones.
   - `mock_mail`: Servidor TCP con log de despacho en `logs/mails_enviados.log` y confirmación rápida.
4. **Dominio Base**:
   - Trait común `MotorReserva` desacoplado del transporte.
   - Entidades `Evento`, `Asiento`, `EstadoAsiento`, `Ticket` y `ResultadoReserva`, incluyendo el algoritmo de ventana deslizante para "Sugerir N" asientos contiguos con fallback.

---

## 4. Análisis Crítico, Errores y Correcciones

- **Evitar dependencias pesadas de C++:** Se descartó compilar `tonic-build` con el runtime C++ de Protobuf vía CMake (tiempos de compilación excesivos y dependencias de sistema). Se adoptó `prost` con macros en pure Rust (`prost-derive`), permitiendo medir el formato binario sin fricción técnica.
- **Deadlock en cierre de sockets TCP:** Al cerrar la conexión en el benchmark de red, un descriptor duplicado con `try_clone()` mantenía abierto el socket e impedía el EOF al hilo servidor, bloqueando el `join()`. Se corrigió aplicando `stream.shutdown(Shutdown::Both)` antes de esperar al hilo.
- **Latencia por algoritmo de Nagle (`TCP_NODELAY`):** En tramas pequeñas, el delayed ACK elevaba artificialmente los tiempos de respuesta. Se activó `set_nodelay(true)` y se agrupó el length-prefix y el payload en un único buffer de escritura atómico.
- **Testing 100% determinista sin aleatoriedad:** Se eliminó la simulación de fallos por generadores pseudoaleatorios para evitar flakiness. Los rechazos y caídas técnicas en `mock_pagos` se controlan con flags explícitos (`--forzar-rechazo`, `--forzar-error`).
- **Reglas de código de la cátedra:** Se mantuvo estrictamente un único `struct` o `enum` por archivo `.rs`, cero bloques `unsafe`, constantes centralizadas en `src/constantes.rs` y documentación `///` completa para `cargo doc`.

---

## 5. Conclusión y Decisiones Tomadas

1. **Decisión del Protocolo:**
   - Protobuf demostró ser un **83.3% más compacto** en tamaño de paquete (10 bytes vs 60 bytes en `ReservarRequest`) y aproximadamente el doble de rápido en CPU para serialización pura.
   - Sin embargo, en roundtrip TCP real sobre red local, ambos protocolos alcanzan tasas superiores a **55.000 ops/seg** con ~16 µs de latencia.
   - **Elección final adoptada:** Se ratifica el uso de **NDJSON sobre sockets TCP** como el protocolo estándar del sistema. Ofrece un rendimiento ampliamente superior a la capacidad requerida por el estadio, simplifica el desarrollo y permite inspección directa en terminal y archivos de logs. El reporte formal quedó asentado en [`docs/experimentos/01_protocolos/reporte.md`](../experimentos/01_protocolos/reporte.md) y el dataset en [`docs/experimentos/01_protocolos/datos_crudos.csv`](../experimentos/01_protocolos/datos_crudos.csv).
2. **Estado de los Mocks:**
   - Binarios `mock_pagos` y `mock_mail` 100% operativos, probados con reintentos idempotentes y persistencia de logs en `logs/`.
3. **Puntapié para Concurrencia:**
   - El trait `MotorReserva` y las entidades `Evento` y `Asiento` quedaron testeados y listos en `src/dominio/`.
   - El módulo `tp_besteffort::benchmark` quedó listo para evaluar las diferentes variantes de motores concurrentes reutilizando directamente el runner.

### Archivos Involucrados en esta Entrega

- `Cargo.toml`
- `src/lib.rs`
- `src/constantes.rs`
- **Módulo Benchmark:**
  - `src/benchmark/mod.rs`
  - `src/benchmark/configuracion_benchmark.rs`
  - `src/benchmark/resultado_benchmark.rs`
  - `src/benchmark/runner_benchmark.rs`
  - `src/benchmark/reporte_comparativo.rs`
- **Módulo Protocolo:**
  - `src/protocolo/mod.rs`
  - `src/protocolo/formato_protocolo.rs`
  - `src/protocolo/estado_pago.rs`
  - `src/protocolo/sugerir_request_json.rs`, `sugerir_response_json.rs`
  - `src/protocolo/reservar_request_json.rs`, `reservar_response_json.rs`
  - `src/protocolo/ingreso_request_json.rs`, `ingreso_response_json.rs`
  - `src/protocolo/solicitud_pago_json.rs`, `respuesta_pago_json.rs`
  - `src/protocolo/solicitud_mail_json.rs`, `respuesta_mail_json.rs`
  - `src/protocolo/proto/mod.rs` (Submódulo aislado para benchmarks)
  - `src/protocolo/proto/sugerir_request_proto.rs`, `sugerir_response_proto.rs`
  - `src/protocolo/proto/reservar_request_proto.rs`, `reservar_response_proto.rs`
  - `src/protocolo/proto/ingreso_request_proto.rs`, `ingreso_response_proto.rs`
- **Módulo Mocks:**
  - `src/mocks/mod.rs`
  - `src/mocks/configuracion_mock_pagos.rs`, `servidor_mock_pagos.rs`
  - `src/mocks/configuracion_mock_mail.rs`, `servidor_mock_mail.rs`
- **Módulo Dominio (Modelos y Abstracción):**
  - `src/dominio/mod.rs`
  - `src/dominio/estado_asiento.rs`
  - `src/dominio/asiento.rs`
  - `src/dominio/evento.rs`
  - `src/dominio/ticket.rs`
  - `src/dominio/resultado_reserva.rs`
  - `src/dominio/motor_reserva.rs` (Trait común)
  - `src/dominio/motor_reserva_mock.rs` (Implementación de referencia)
- **Binarios CLI:**
  - `src/bin/mock_pagos.rs`
  - `src/bin/mock_mail.rs`
  - `src/bin/benchmark_protocolo.rs` (Runner de benchmark con salida visual detallada)
- **Pruebas de Integración (19 tests):**
  - `tests/test_benchmark_framework.rs`
  - `tests/test_dominio_reserva.rs`
  - `tests/test_mocks_servicios.rs`
  - `tests/test_mocks_y_configuraciones.rs`
  - `tests/test_protocolo_serializacion.rs`
- **Documentación de Experimentos:**
  - `docs/experimentos/01_protocolos/reporte.md` y `datos_crudos.csv`
- **Registro de Prompt:**
  - `docs/prompts/02_benchmark_protocolos_y_mocks.md`
