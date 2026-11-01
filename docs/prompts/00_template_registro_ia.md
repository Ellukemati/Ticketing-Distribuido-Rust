# Registro de Interacción con IA #NN - [Título del Tema / Componente]

- **Fecha**: YYYY-MM-DD
- **Integrante(s)**: [Nombre(s)]
- **Componente / Decisión**: [Ej: Reserva de Asientos / Elección de Líder]
- **Modelo / Herramienta utilizada**: Antigravity

---

## 1. Contexto y Objetivo de la Consulta

*Explicar brevemente qué problema de concurrencia, distribución o diseño se
buscaba analizar o prototipar.*

---

## 2. Prompts Utilizados

### Prompt 1

```text
[Pegar acá el prompt exacto enviado a la IA]
```

### Prompt 2 (si hubo repreguntas)

```text
[Pegar acá la repregunta o ajuste pedido]
```

---

## 3. Resumen de la Respuesta / Propuesta de la IA

*Describir qué alternativas o código base propuso la IA inicialmente.*

---

## 4. Análisis Crítico, Errores y Correcciones de los Alumnos

> [!IMPORTANT]
> En esta sección se documenta la supervisión activa del equipo sobre la IA.

- **¿Qué problemas o limitaciones tenía la propuesta inicial de la IA?**
  - *Ej: La propuesta inicial agrupaba varios structs en un mismo archivo
    violando la regla de la cátedra, o mantenía un lock adquirido durante la
    llamada de red al Mock de Pagos.*
- **¿Qué modificaciones o mejoras aplicó el grupo?**
  - *Ej: Separamos cada tipo de dato en su propia unidad de compilación,
    implementamos reserva en 2 fases con expiración para liberar el lock antes
    de hacer I/O por socket, y agregamos los tests de concurrencia.*

---

## 5. Conclusión y Archivos Relacionados

- **Decisión tomada**: [Qué enfoque se adoptó o qué experimento se corrió]
- **Archivos creados/modificados**:
  - `src/...`
