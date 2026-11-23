# Resumen del benchmark de analytics

Corridas totales: 100. Cada celda es la mediana de las repeticiones de una combinación. "Caída" compara el throughput de ventas contra la misma variante sin lectores. Con pausa 0 cada lector consulta sin parar (el peor caso); con pausa mayor consulta una vez por esa cantidad de microsegundos. "Núcleos medios" es la CPU de todos los hilos dividida por la duración de la ventana.

## Evento de 200 asientos

| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 0 | 0 | 3297118 | base | 9.77 | 0 | 0.00 | 0.00 | 3.6 |
| mutex | 1 | 0 | 2452000 | -25.6 % | 11.34 | 574688 | 0.41 | 11.77 | 4.3 |
| mutex | 4 | 0 | 1166379 | -64.6 % | 20.82 | 1164153 | 1.34 | 20.60 | 6.5 |
| mutex | 4 | 1000 | 3224332 | -2.2 % | 9.82 | 3779 | 0.71 | 14.26 | 3.6 |
| mutex | 8 | 0 | 685629 | -79.2 % | 30.72 | 1382410 | 2.94 | 30.75 | 9.4 |
| mpsc | 0 | 0 | 483389 | base | 13.87 | 0 | 0.00 | 0.00 | 3.1 |
| mpsc | 1 | 0 | 471640 | -2.4 % | 15.03 | 117849 | 8.18 | 14.90 | 3.7 |
| mpsc | 4 | 0 | 292659 | -39.5 % | 18.41 | 293031 | 14.02 | 18.26 | 3.8 |
| mpsc | 4 | 1000 | 489578 | +1.3 % | 14.10 | 3749 | 10.08 | 18.93 | 3.2 |
| mpsc | 8 | 0 | 188649 | -61.0 % | 26.27 | 377268 | 20.80 | 26.25 | 3.6 |

## Evento de 50000 asientos

| Variante | Lectores | Pausa (µs) | Ventas/s | Caída | Ventas p99 (µs) | Consultas/s | Consulta p50 (µs) | Consulta p99 (µs) | Núcleos medios |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 0 | 0 | 3320603 | base | 9.75 | 0 | 0.00 | 0.00 | 3.6 |
| mutex | 1 | 0 | 72 | -100.0 % | 779660.73 | 37546 | 26.34 | 32.70 | 1.2 |
| mutex | 4 | 0 | 22 | -100.0 % | 1000181.16 | 36594 | 26.45 | 32.91 | 1.2 |
| mutex | 4 | 1000 | 2508508 | -24.5 % | 11.65 | 3670 | 30.85 | 75.20 | 3.3 |
| mutex | 8 | 0 | 10 | -100.0 % | 1000196.39 | 36678 | 26.40 | 33.16 | 1.2 |
| mpsc | 0 | 0 | 493715 | base | 13.59 | 0 | 0.00 | 0.00 | 3.1 |
| mpsc | 1 | 0 | 103194 | -79.1 % | 49.98 | 25775 | 36.08 | 49.85 | 1.6 |
| mpsc | 4 | 0 | 28753 | -94.2 % | 155.05 | 28732 | 136.67 | 155.16 | 1.3 |
| mpsc | 4 | 1000 | 406664 | -17.6 % | 40.33 | 3638 | 41.81 | 72.38 | 2.9 |
| mpsc | 8 | 0 | 14078 | -97.1 % | 297.77 | 28144 | 284.62 | 297.49 | 1.2 |

