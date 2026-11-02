# Guía de Implementación: Protocolo y Mocks (Integrante 1)

> [!NOTE]
> **Rol / Asignación:** Integrante 1  
> **Objetivo:** Definir el contrato de comunicación (evaluando gRPC/Protobuf
> frente a NDJSON/Serde), desacoplar la interfaz del motor de reservas
> mediante un trait de Rust, e implementar los dos servicios mock
> (`mock_pagos` y `mock_mail`) listos para simular fallas, latencia e
> idempotencia.

---

## 1. Contexto y Justificación

Durante el diseño inicial se remarcó la importancia de optimizar memoria, CPU y
ancho de banda, cuestionando la adopción indiscriminada de JSON en escenarios de
alta concurrencia.

Para evaluar esto con datos concretos:

1. **gRPC con Protocol Buffers (`tonic` + `prost`)**:
   - **Ventajas:** Serialización binaria compacta (tags numéricos en lugar de
     claves de texto repetidas), tipado estricto en tiempo de compilación y
     multiplexación HTTP/2 sobre una única conexión TCP.
   - **Tonic:** Es el estándar idiomático en Rust, integrado con `tokio`,
     `prost` y `tower`.
2. **Línea base NDJSON (`serde_json` sobre TCP)**:
   - Formato basado en texto delimitado por saltos de línea.
   - Esencial como contraste en los benchmarks para medir bytes transmitidos y
     microsegundos de serialización/parsing frente a Protobuf.

---

## 2. Contrato de Comunicación y Contrato Interno

### A. Especificación Protobuf (`proto/ticketing.proto`)

```protobuf
syntax = "proto3";

package ticketing;

service TicketingService {
  rpc SugerirAsientos (SugerirRequest) returns (SugerirResponse);
  rpc ReservarAsientos (ReservarRequest) returns (ReservarResponse);
  rpc ValidarIngreso (IngresoRequest) returns (IngresoResponse);
}

message SugerirRequest {
  uint32 evento_id = 1;
  uint32 cantidad = 2;
}

message SugerirResponse {
  uint32 evento_id = 1;
  repeated uint32 asientos_sugeridos = 2;
}

message ReservarRequest {
  uint32 evento_id = 1;
  repeated uint32 asientos = 2;
  uint32 cliente_id = 3;
}

message ReservarResponse {
  bool exito = 1;
  string transaccion_id = 2;
  repeated string tickets_ids = 3;
  string mensaje_error = 4;
}

message IngresoRequest {
  uint32 evento_id = 1;
  string ticket_id = 2;
  uint32 molinete_id = 3;
}

message IngresoResponse {
  bool permitido = 1;
  string motivo = 2;
}
```

### B. Trait común de abstracción (`src/dominio/motor_reserva.rs`)

Para que el Integrante 2 pueda conectar cualquiera de los motores de
concurrencia sin tocar el transporte de red, definimos la interfaz desacoplada:

```rust
use crate::dominio::resultado_reserva::ResultadoReserva;
use async_trait::async_trait;

/// Contrato agnóstico del motor de concurrencia.
///
/// Permite intercambiar la implementación subyacente (Mutex, Canales o Actores)
/// sin alterar los handlers de Tonic ni la lógica de sockets.
#[async_trait]
pub trait MotorReserva: Send + Sync {
    /// Intenta sugerir `cantidad` asientos libres contiguos para un evento.
    async fn sugerir_asientos(
        &self,
        evento_id: u32,
        cantidad: usize,
    ) -> Result<Vec<u32>, String>;

    /// Ejecuta la reserva atómica de los asientos especificados.
    async fn reservar_asientos(
        &self,
        evento_id: u32,
        asientos: &[u32],
        cliente_id: u32,
    ) -> Result<ResultadoReserva, String>;

    /// Valida un ticket en molinete y lo consume atómicamente.
    async fn validar_ingreso(
        &self,
        evento_id: u32,
        ticket_id: &str,
        molinete_id: u32,
    ) -> Result<bool, String>;
}
```

---

## 3. Implementación de los Mocks (`mock_pagos` y `mock_mail`)

Los mocks son binarios autónomos simples pero rigurosos en comportamiento.

### A. `mock_pagos` (`src/bin/mock_pagos.rs`)

**Responsabilidades:**

1. Escuchar por TCP o gRPC solicitudes de cobro con `transaccion_id`, `monto` y
   `cliente_id`.
2. Simular latencia de red (`tokio::time::sleep`).
3. Simular tasas configurables de éxito, rechazo y caída/timeout.
4. **Garantizar idempotencia:** Si recibe dos veces el mismo `transaccion_id`
   (por caída del nodo y reintento del nuevo líder), debe devolver el mismo
   resultado previo sin duplicar cobros.
5. Persistir cada operación en `logs/pagos_mes.jsonl` para el proceso batch
   mensual.

```text
[MOCK PAGOS] Escuchando en :9001
[MOCK PAGOS] Tx #1001 | Cliente 42 | $12000 -> APROBADO (45ms)
[MOCK PAGOS] Tx #1002 | Cliente 19 | $24000 -> RECHAZADO: Fondos insuficientes (50ms)
[MOCK PAGOS] Tx #1001 | REINTENTO (Idempotente) -> APROBADO previo confirmado
```

### B. `mock_mail` (`src/bin/mock_mail.rs`)

**Responsabilidades:**

1. Recibir `email_destino`, `evento_id` y `tickets_ids`.
2. Imprimir en consola la confirmación del envío.
3. Escribir registro en `logs/mails_enviados.log`.
4. Contestar inmediatamente con confirmación `{"enviado": true}`.

---

## 4. Regla Crítica de Arquitectura (La trampa de los Mocks)

> [!CAUTION]
> **Prohibido invocar I/O de red dentro de la sección crítica.**
>
> El motor de reservas solo debe marcar los asientos como `ReservadoTemporal`
> (duración: nanosegundos) y soltar la exclusión mutua. El llamado a `mock_pagos`
> y `mock_mail` debe ejecutarse de forma asíncrona fuera de cualquier
> `MutexGuard` o buzón bloqueante. Si se bloquea el hilo/actor esperando el mock
> de pagos, los tres motores concurrentes tendrán idéntico rendimiento
> deficiente.

---

## 5. Entregables Concretados para el Check-in

1. **Protocolo Oficial NDJSON**: Contratos JSON completos y tipados en `src/protocolo/` sobre sockets TCP delimitados por nueva línea (`\n`).
2. **Submódulo Protobuf Aislado para Benchmarks**: Contratos en `src/protocolo/proto/` (`prost`) y runner ejecutable `cargo run --bin benchmark_protocolo`, con reporte formal justificado en `docs/experimentos/01_benchmark_protocolos.md`.
3. **Estructura Estricta**: Cada `struct` y `enum` en su propia unidad de compilación (`.rs`) con 0 warnings del compilador y Clippy.
4. **Binarios de Mocks Operativos**: `mock_pagos` (puerto 9001, idempotencia y log JSONL) y `mock_mail` (puerto 9002, log de mails).
5. **Dominio Base y Abstracción**: Trait `MotorReserva` testeado con `MotorReservaMock` y entidades `Evento`, `Asiento` y `Ticket`.
6. **Centralización de Constantes**: Cero números mágicos en `src/constantes.rs`.
