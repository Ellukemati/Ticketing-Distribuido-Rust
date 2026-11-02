//! Formato o variante de serialización del protocolo.

/// Enumeración de los formatos de serialización analizados en el sistema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FormatoProtocolo {
    /// Formato texto basado en JSON delimitado por salto de línea (\n).
    NdJson,
    /// Formato binario compacto basado en Protocol Buffers / gRPC.
    Protobuf,
}
