//! Gestor de pagos que aprueba todo sin cobrar nada.

use crate::compra::gestor_pagos::GestorPagos;
use crate::compra::resultado_cobro::ResultadoCobro;
use crate::protocolo::solicitud_pago_json::SolicitudPagoJson;

/// Gestor que da por aprobado cualquier cobro, sin contactar a ningún procesador.
///
/// Es lo que usa una sesión cuando no se configura un gestor de pagos real: la compra
/// se confirma en el acto, como si el pago siempre saliera bien.
#[derive(Debug, Clone, Copy, Default)]
pub struct GestorPagosSinCobro;

impl GestorPagos for GestorPagosSinCobro {
    fn cobrar(&self, _solicitud: &SolicitudPagoJson) -> ResultadoCobro {
        ResultadoCobro::Aprobado
    }
}
