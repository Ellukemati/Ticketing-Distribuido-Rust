//! Servicios y configuraciones de mocking para dependencias externas (Pagos y Mail).

pub mod configuracion_mock_mail;
pub mod configuracion_mock_pagos;
pub mod servidor_mock_mail;
pub mod servidor_mock_pagos;

pub use configuracion_mock_mail::ConfiguracionMockMail;
pub use configuracion_mock_pagos::ConfiguracionMockPagos;
pub use servidor_mock_mail::ServidorMockMail;
pub use servidor_mock_pagos::ServidorMockPagos;
