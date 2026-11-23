# Resumen del benchmark de concurrencia

Corridas totales: 270. Repeticiones por combinación: 5.

Cada celda resume las repeticiones de una combinación. La desviación es la desviación estándar muestral. La CPU, los cambios de contexto y la memoria pico corresponden solo a la ventana medida (la preparación y la verificación quedan afuera); "Memoria proceso" es el pico del proceso completo según `/usr/bin/time -v`, como contraste. "Núcleos medios" es la CPU consumida dividida por la duración de la ventana. `n/d` indica que el dato no se pudo medir.

## E1: evento caliente, 100 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 2540856 | 2574847 | 2411405 | 2686099 | 111406 | 0.120 | 1.096 | 1.143 |
| mpsc | 1 | 5 | 102125 | 104300 | 89681 | 106529 | 7044 | 9.309 | 17.096 | 13.295 |
| referencia | 1 | 5 | 2659495 | 2663432 | 2406228 | 2877001 | 183403 | 0.114 | 1.136 | 1.182 |
| mutex | 4 | 5 | 2087040 | 2099717 | 1926117 | 2298551 | 142387 | 0.298 | 14.403 | 14.196 |
| mpsc | 4 | 5 | 402285 | 428431 | 260415 | 472221 | 81853 | 7.793 | 19.024 | 18.224 |
| mutex | 16 | 5 | 1171177 | 1159288 | 1110904 | 1247296 | 57319 | 0.347 | 18.260 | 17.793 |
| mpsc | 16 | 5 | 360338 | 378838 | 284953 | 400502 | 45208 | 29.517 | 52.484 | 37.360 |
| mutex | 64 | 5 | 653093 | 636184 | 579316 | 743990 | 60402 | 0.258 | 29.583 | 20.238 |
| mpsc | 64 | 5 | 294658 | 328219 | 118558 | 399251 | 109703 | 66.040 | 180.586 | 82.485 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 0.0 | 0.0 | 0.84 | 2.7 | 2.7 | 1 | 0 | 2.6 |
| mpsc | 1 | 1.0 | 1.0 | 1.06 | 2.7 | 2.7 | 203 | 0 | 2.5 |
| referencia | 1 | 0.0 | 0.0 | 0.84 | 2.7 | 2.7 | 1 | 0 | 2.6 |
| mutex | 4 | 0.1 | 0.2 | 2.91 | 2.7 | 2.7 | 12 | 0 | 2.7 |
| mpsc | 4 | 0.8 | 0.8 | 2.93 | 2.7 | 2.7 | 123 | 0 | 2.5 |
| mutex | 16 | 0.5 | 0.5 | 4.68 | 2.9 | 2.9 | 60 | 0 | 2.6 |
| mpsc | 16 | 1.4 | 1.4 | 4.06 | 2.9 | 2.9 | 179 | 1 | 2.5 |
| mutex | 64 | 1.6 | 1.7 | 4.45 | 3.5 | 3.5 | 253 | 0 | 2.9 |
| mpsc | 64 | 3.9 | 3.9 | 4.62 | 3.8 | 3.8 | 487 | 17 | 3.1 |

## E1: evento caliente, 1000 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 4315294 | 4421495 | 3520570 | 4753425 | 467150 | 0.102 | 0.904 | 0.861 |
| mpsc | 1 | 5 | 103249 | 102567 | 102493 | 104879 | 1062 | 9.025 | 15.529 | 15.118 |
| referencia | 1 | 5 | 4517539 | 4439959 | 4408155 | 4750267 | 143508 | 0.091 | 0.802 | 0.852 |
| mutex | 4 | 5 | 3104956 | 3166058 | 2864438 | 3339929 | 186100 | 0.287 | 13.796 | 15.599 |
| mpsc | 4 | 5 | 458826 | 489457 | 363408 | 505418 | 61602 | 7.506 | 20.621 | 18.635 |
| mutex | 16 | 5 | 1948694 | 2006922 | 1620710 | 2087539 | 187595 | 0.561 | 86.853 | 74.709 |
| mpsc | 16 | 5 | 494113 | 490270 | 474329 | 515744 | 15424 | 28.662 | 55.965 | 52.909 |
| mutex | 64 | 5 | 1828402 | 1802914 | 1639694 | 2000680 | 133710 | 0.691 | 64.431 | 53.931 |
| mpsc | 64 | 5 | 429272 | 434930 | 408015 | 441812 | 14039 | 126.188 | 182.235 | 176.370 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 0.2 | 0.2 | 0.97 | 2.7 | 2.7 | 1 | 0 | 2.7 |
| mpsc | 1 | 10.3 | 10.4 | 1.06 | 2.7 | 2.7 | 2002 | 3 | 2.5 |
| referencia | 1 | 0.2 | 0.2 | 0.97 | 2.7 | 2.7 | 1 | 0 | 2.6 |
| mutex | 4 | 1.0 | 1.0 | 3.05 | 2.7 | 2.7 | 49 | 0 | 2.6 |
| mpsc | 4 | 6.7 | 6.4 | 3.05 | 2.9 | 2.9 | 1079 | 1 | 2.5 |
| mutex | 16 | 3.7 | 3.6 | 6.94 | 2.9 | 2.9 | 285 | 16 | 2.7 |
| mpsc | 16 | 8.1 | 8.1 | 3.90 | 3.1 | 3.1 | 1149 | 1 | 2.6 |
| mutex | 64 | 4.7 | 4.5 | 7.55 | 3.6 | 3.6 | 450 | 14 | 3.0 |
| mpsc | 64 | 10.8 | 10.6 | 4.13 | 4.1 | 4.1 | 1487 | 5 | 3.4 |

## E1: evento caliente, 100000 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 4648764 | 4680228 | 4521719 | 4706196 | 74180 | 0.120 | 0.820 | 0.832 |
| mpsc | 1 | 5 | 104463 | 105404 | 99704 | 107251 | 3231 | 8.963 | 14.106 | 14.047 |
| referencia | 1 | 5 | 4748089 | 4834543 | 4500258 | 4948816 | 219403 | 0.112 | 0.810 | 0.782 |
| mutex | 4 | 5 | 3330217 | 3337074 | 3202325 | 3433187 | 88603 | 0.309 | 12.419 | 12.483 |
| mpsc | 4 | 5 | 406215 | 385489 | 376551 | 466045 | 39219 | 9.576 | 18.783 | 18.775 |
| mutex | 16 | 5 | 2222243 | 2223767 | 2162732 | 2289332 | 45637 | 1.621 | 57.997 | 58.349 |
| mpsc | 16 | 5 | 547483 | 546692 | 543056 | 553452 | 4466 | 27.916 | 47.024 | 45.495 |
| mutex | 64 | 5 | 2149608 | 2160405 | 2046787 | 2227518 | 65345 | 2.715 | 264.325 | 265.668 |
| mpsc | 64 | 5 | 535993 | 537687 | 527018 | 540822 | 5537 | 114.272 | 180.815 | 178.795 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 21.5 | 21.3 | 1.00 | 12.6 | 12.5 | 1 | 2 | 20.8 |
| mpsc | 1 | 1036.7 | 1024.9 | 1.08 | 12.7 | 12.7 | 199966 | 68 | 20.9 |
| referencia | 1 | 20.8 | 20.7 | 0.99 | 12.7 | 12.8 | 1 | 2 | 20.9 |
| mutex | 4 | 94.5 | 95.0 | 3.14 | 12.5 | 12.5 | 4212 | 10 | 20.7 |
| mpsc | 4 | 733.1 | 761.0 | 2.96 | 12.9 | 12.9 | 112332 | 23 | 21.1 |
| mutex | 16 | 399.3 | 395.8 | 8.87 | 12.8 | 12.8 | 28329 | 2643 | 20.8 |
| mpsc | 16 | 691.6 | 691.9 | 3.79 | 13.5 | 13.5 | 101080 | 66 | 21.4 |
| mutex | 64 | 513.2 | 511.7 | 11.01 | 13.8 | 13.8 | 36188 | 2911 | 21.6 |
| mpsc | 64 | 711.3 | 709.8 | 3.81 | 15.3 | 15.3 | 101852 | 105 | 23.1 |

## E2: eventos repartidos, 100 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 2426283 | 2378234 | 2158615 | 2693374 | 228832 | 0.136 | 3.098 | 2.174 |
| mpsc | 1 | 5 | 84685 | 85857 | 76440 | 88966 | 4900 | 10.828 | 41.247 | 19.787 |
| referencia | 1 | 5 | 2537761 | 2363563 | 2352997 | 2884669 | 250537 | 0.126 | 3.210 | 2.284 |
| mutex | 4 | 5 | 3750232 | 4053906 | 2787803 | 4636721 | 746080 | 0.193 | 2.739 | 2.214 |
| mpsc | 4 | 5 | 273521 | 272619 | 262900 | 287332 | 9059 | 12.810 | 25.325 | 27.622 |
| mutex | 16 | 5 | 1347963 | 1139084 | 1050481 | 2119416 | 441539 | 0.244 | 3.873 | 1.824 |
| mpsc | 16 | 5 | 383173 | 402790 | 266489 | 444255 | 68345 | 21.829 | 65.669 | 54.372 |
| mutex | 64 | 5 | 777128 | 675874 | 645504 | 991929 | 163059 | 0.219 | 5.558 | 6.872 |
| mpsc | 64 | 5 | 350721 | 346336 | 311113 | 403526 | 36076 | 20.058 | 79.242 | 58.389 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 0.0 | 0.0 | 0.84 | 3.7 | 3.7 | 1 | 0 | 3.6 |
| mpsc | 1 | 1.2 | 1.2 | 0.98 | 4.7 | 4.7 | 202 | 0 | 4.1 |
| referencia | 1 | 0.0 | 0.0 | 0.85 | 3.7 | 3.7 | 1 | 0 | 3.6 |
| mutex | 4 | 0.1 | 0.1 | 2.91 | 3.7 | 3.7 | 7 | 0 | 3.6 |
| mpsc | 4 | 1.6 | 1.6 | 3.87 | 4.8 | 4.8 | 228 | 3 | 4.1 |
| mutex | 16 | 0.4 | 0.4 | 4.39 | 3.9 | 3.9 | 52 | 1 | 3.7 |
| mpsc | 16 | 2.6 | 2.5 | 7.70 | 5.0 | 5.0 | 281 | 26 | 4.3 |
| mutex | 64 | 1.5 | 1.5 | 4.61 | 4.5 | 4.5 | 236 | 0 | 4.1 |
| mpsc | 64 | 6.0 | 6.0 | 8.20 | 5.6 | 5.6 | 700 | 53 | 4.7 |

## E2: eventos repartidos, 1000 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 4253524 | 4287461 | 3925513 | 4708942 | 332583 | 0.120 | 1.158 | 1.102 |
| mpsc | 1 | 5 | 90787 | 90743 | 87943 | 93406 | 1964 | 10.239 | 17.234 | 16.922 |
| referencia | 1 | 5 | 4333764 | 4448549 | 3880017 | 4849698 | 396656 | 0.112 | 1.240 | 1.152 |
| mutex | 4 | 5 | 10558470 | 10946324 | 9334238 | 11118479 | 731249 | 0.150 | 2.122 | 2.064 |
| mpsc | 4 | 5 | 309018 | 312794 | 298935 | 316523 | 7667 | 12.082 | 21.350 | 21.631 |
| mutex | 16 | 5 | 8098632 | 7241858 | 7218864 | 11078326 | 1679852 | 0.182 | 2.028 | 2.104 |
| mpsc | 16 | 5 | 508882 | 527011 | 416649 | 540321 | 52125 | 22.015 | 123.948 | 77.686 |
| mutex | 64 | 5 | 2445927 | 2553246 | 1855057 | 2866741 | 404810 | 0.182 | 4.248 | 3.807 |
| mpsc | 64 | 5 | 524070 | 536150 | 471341 | 572710 | 38332 | 34.548 | 422.625 | 248.395 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 0.2 | 0.2 | 0.94 | 3.7 | 3.7 | 1 | 0 | 3.6 |
| mpsc | 1 | 11.0 | 11.0 | 1.00 | 4.8 | 4.8 | 2004 | 4 | 4.0 |
| referencia | 1 | 0.2 | 0.2 | 0.97 | 3.7 | 3.7 | 1 | 0 | 3.7 |
| mutex | 4 | 0.3 | 0.3 | 3.43 | 3.8 | 3.8 | 8 | 0 | 3.6 |
| mpsc | 4 | 13.0 | 12.9 | 4.00 | 4.8 | 4.8 | 1980 | 6 | 4.1 |
| mutex | 16 | 0.7 | 0.7 | 5.82 | 4.0 | 3.9 | 53 | 1 | 3.6 |
| mpsc | 16 | 17.1 | 17.1 | 8.51 | 5.0 | 5.0 | 1885 | 237 | 4.2 |
| mutex | 64 | 1.9 | 1.9 | 4.45 | 4.6 | 4.6 | 239 | 2 | 3.9 |
| mpsc | 64 | 18.6 | 18.5 | 9.41 | 5.7 | 5.7 | 2023 | 184 | 4.8 |

## E2: eventos repartidos, 100000 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 4433536 | 4416664 | 4342926 | 4548979 | 78959 | 0.121 | 0.832 | 0.831 |
| mpsc | 1 | 5 | 89420 | 90185 | 87426 | 90526 | 1309 | 10.678 | 16.757 | 16.661 |
| referencia | 1 | 5 | 4487480 | 4436642 | 4371489 | 4666866 | 119265 | 0.120 | 0.851 | 0.851 |
| mutex | 4 | 5 | 12279842 | 12750625 | 10865412 | 12913079 | 849726 | 0.146 | 1.044 | 1.032 |
| mpsc | 4 | 5 | 313587 | 313383 | 310947 | 316959 | 2199 | 12.111 | 21.296 | 21.000 |
| mutex | 16 | 5 | 19627955 | 19515978 | 18449061 | 20783618 | 850647 | 0.202 | 4.162 | 3.887 |
| mpsc | 16 | 5 | 591575 | 591358 | 585636 | 601188 | 6033 | 23.097 | 78.926 | 78.266 |
| mutex | 64 | 5 | 20595127 | 20726782 | 19528249 | 21580668 | 752084 | 0.212 | 7.082 | 7.655 |
| mpsc | 64 | 5 | 724273 | 722800 | 719567 | 733046 | 5197 | 69.496 | 312.738 | 316.653 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 22.4 | 22.3 | 0.99 | 13.2 | 13.1 | 1 | 7 | 18.2 |
| mpsc | 1 | 1121.1 | 1119.2 | 1.00 | 13.4 | 13.4 | 199970 | 104 | 19.6 |
| referencia | 1 | 22.3 | 22.5 | 1.00 | 13.2 | 13.2 | 1 | 2 | 18.2 |
| mutex | 4 | 27.4 | 26.9 | 3.36 | 13.3 | 13.3 | 186 | 10 | 18.0 |
| mpsc | 4 | 1292.5 | 1292.5 | 4.05 | 13.9 | 13.8 | 196579 | 460 | 19.9 |
| mutex | 16 | 43.0 | 42.6 | 8.44 | 13.7 | 13.7 | 705 | 35 | 18.2 |
| mpsc | 16 | 1620.2 | 1618.7 | 9.58 | 14.8 | 14.8 | 176597 | 27847 | 20.8 |
| mutex | 64 | 48.0 | 48.0 | 9.87 | 14.7 | 14.7 | 1004 | 74 | 19.0 |
| mpsc | 64 | 1516.1 | 1514.8 | 10.97 | 16.7 | 16.8 | 154253 | 12694 | 22.2 |
