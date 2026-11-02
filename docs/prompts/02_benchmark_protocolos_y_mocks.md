# Registro de Interacción con IA #02 - Benchmarking de Protocolos y Mocks Externos

- **Fecha**: 2026-11-02
- **Autor / Equipo**: Equipo BestEffort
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

## 4. Análisis Crítico, Errores Detectados y Correcciones del Equipo (CRÍTICO)

> [!IMPORTANT]
> En esta sección se documentan las correcciones técnicas, de arquitectura y de concurrencia que el equipo introdujo para asegurar la calidad académica y la viabilidad del proyecto.

### A. Eliminación de Dependencias C++ Pesadas (`protoc` / CMake)

- **Error / Cuello de botella detectado:** Al intentar utilizar `tonic-build` con `protobuf-src`, el entorno requería compilar todo el motor C++ de Protocol Buffers mediante CMake. Esto provocaba tiempos de compilación de más de 10 minutos, consumos excesivos de memoria y riesgo de incompatibilidad si los ayudantes o compañeros no tenían `cmake`/`g++` instalados.
- **Corrección del equipo:** Se descartó la compilación de C++ en `build.rs` y se adoptó **`prost` con macros de derivación idiomáticas en pure Rust (`prost-derive`)**. Esto permitió contrastar con total fidelidad el formato binario de Protocol Buffers (tags numéricos, varints, compacidad de trama) frente a NDJSON sin agregar dependencias externas complejas ni violar el espíritu de simplicidad del enunciado.

### B. Resolución de Deadlock Concurrente en Sockets TCP (`try_clone` + Join)

- **Error / Bug de concurrencia detectado:** Durante la ejecución del benchmark de red loopback, el proceso cliente se bloqueaba indefinidamente al intentar cerrar el servidor. El cliente hacía `stream.try_clone()` para envolverlo en un `BufReader`. Al finalizar las iteraciones, la IA propuso hacer `drop(stream)` y luego `server_handle.join()`. Sin embargo, como el `BufReader` todavía conservaba abierto el descriptor duplicado del socket, el kernel nunca enviaba la señal de EOF (fin de archivo) al servidor; el hilo servidor permanecía bloqueado en `read_line`, dejando al cliente bloqueado en el `join()`.
- **Corrección del equipo:** Se identificó la condición de bloqueo mutuo y se refactorizó el cierre de sockets invocando explícitamente `stream.shutdown(std::net::Shutdown::Both)` y liberando todas las referencias clonadas antes de esperar la sincronización del hilo (`join`).

### C. Mitigación de Latencia Artificial por Nagle's Algorithm (`TCP_NODELAY`)

- **Error detectado:** En pruebas iniciales de ida y vuelta por TCP de mensajes pequeños (60 bytes en JSON o 10 bytes en Protobuf), los tiempos de respuesta se disparaban a decenas de milisegundos por paquete debido al algoritmo de Nagle y el delayed ACK de la pila TCP de Linux.
- **Corrección del equipo:** Se configuró `stream.set_nodelay(true)` en ambos extremos de la conexión y se agrupó el length-prefix y el payload de Protobuf en un único buffer de escritura atómico, elevando el throughput de la prueba a más de **60.000 operaciones por segundo** en loopback.

### D. Eliminación de Aleatoriedad y Adopción de Mocks 100% Deterministas

- **Problema detectado:** La simulación de fallos mediante números aleatorios (sea a través de crates no autorizados como `rand` o generadores pseudoaleatorios artesanales) introduce no-determinismo y riesgo de *flakiness* en las pruebas unitarias y de concurrencia.
- **Corrección del equipo:** Se eliminó por completo el generador de números aleatorios. El mock de pagos y los tests operan de forma **100% determinista** mediante disparadores explícitos:
  - Cobros normales: Aprobación inmediata y registro en log.
  - Reintentos: Detección por cache de idempotencia devolviendo el resultado previo.
  - Rechazos por fondos insuficientes: Disparados deterministamente mediante flag CLI `--forzar-rechazo` o configuración `forzar_rechazo: true`.
  - Errores de servicio: Disparados deterministamente mediante flag CLI `--forzar-error` o configuración `forzar_error: true`.
  Se descartó el uso de IDs numéricos mágicos para evitar cualquier riesgo de colisión accidental en benchmarks de carga o tests concurrentes masivos.
  Esto garantiza que las pruebas de integración sean predecibles, reproducibles y sin código superfluo.

### E. Cumplimiento Estricto de "1 Tipo de Dato por Archivo" y Eliminación de Números Mágicos

- **Auditoría preventiva:** Se estructuró cada `struct` y `enum` en su propio archivo `.rs`, incluso los mensajes de solicitud/respuesta y las configuraciones de los mocks. Los ejecutables en `src/bin/` no definen tipos de datos; únicamente instancian y orquestan los componentes de la biblioteca `tp_besteffort`.
- **Eliminación sistemática de números mágicos:** Se extrajeron todos los literales numéricos, puertos de red (`9001`, `9002`), factores de percentiles (`0.50`, `0.95`, `0.99`), parámetros del generador LCG, tasas estocásticas y rutas de archivos a un módulo centralizado [`src/constantes.rs`](../../src/constantes.rs), implementando el rasgo `Default` para configuraciones de mocks.
- **Cobertura de testing y robustez:** Se incorporaron 19 pruebas automáticas (unitarias y de integración) que evalúan los percentiles estadísticos, generador de números pseudoaleatorios, flags CLI, fallos de reserva temporal y el ciclo completo de comunicación TCP.

### F. Evaluación Profunda de Trade-offs: Tonic (HTTP/2) vs Protobuf sobre TCP Crudo vs NDJSON

- **Análisis de bytes en la red vs HTTP/2:** Se analizó si el ahorro del 83.3% de Protobuf justificaba incorporar Tonic. Se descubrió la paradoja de los mensajes ultracortos: para mensajes de 10 a 20 bytes, el encabezado HTTP/2 (9 bytes de frame header + 5 bytes de gRPC header + headers HPACK) introduce un overhead que licúa parte del ahorro de ancho de banda a menos que se mantengan streams activos de larga duración.
- **Análisis de Protobuf sobre TCP crudo (Protocolo binario custom):** Se evaluó si enviar Protobuf con length-prefix sobre TCP nativo es "todo lo bueno de RPC sin Tonic". Se concluyó que no es gratuito: exige asumir el trabajo del transporte que Tonic resuelve automáticamente:
  1. *Framing de longitud manual:* TCP es un stream de bytes y requiere `[len u32][payload]` atómico.
  2. *Falta de auto-identificación de mensajes:* Protobuf no transporta metadatos del tipo de struct; requiere un OpCode de 1 byte manual y un dispatcher en el servidor.
  3. *Ausencia de multiplexación:* Requiere 1 conexión TCP por cliente o un Connection Pool para evitar que hilos concurrentes entremezclen bytes.
  4. *Protocolo cerrado:* Pierde compatibilidad con herramientas de terceros como `grpcurl`.
- **Decisión final fundamentada:** Para las necesidades del TP y la escala del estadio, **NDJSON sobre TCP** es el compromiso óptimo: alcanza 67.000 ops/s en red, es 100% auditable con herramientas Unix estándar (`nc`, `cat`), y la arquitectura queda lista para alternar a Protobuf binario sin modificar el dominio.

---

## 5. Conclusión y Decisiones Tomadas

1. **Decisión del Protocolo:**
   - Protobuf demostró ser un **83.3% más compacto** en tamaño de paquete (10 bytes vs 60 bytes en `ReservarRequest`) y aproximadamente el doble de rápido en CPU para serialización/deserialización pura.
   - Sin embargo, en roundtrip TCP real sobre red local, ambos protocolos alcanzan tasas masivas superiores a **60.000 ops/seg** con latencias del orden de los **14 a 15 microsegundos**.
   - **Elección final adoptada:** Se ratifica el uso de **NDJSON sobre sockets TCP** como el protocolo estándar del sistema. Ofrece un rendimiento ampliamente superior a la capacidad requerida por el estadio, simplifica radicalmente el desarrollo (evita wrappers binarios complejos) y permite inspección directa en terminal y archivos de logs sin intermediarios. Los datos formales quedaron asentados en [`docs/experimentos/01_benchmark_protocolos.md`](../experimentos/01_benchmark_protocolos.md).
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
  - `docs/experimentos/01_benchmark_protocolos.md`
- **Registro de Prompt:**
  - `docs/prompts/02_benchmark_protocolos_y_mocks.md`
