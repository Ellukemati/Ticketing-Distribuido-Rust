# Resumen del benchmark de concurrencia

Corridas totales: 270. Repeticiones por combinación: 5.

Cada celda resume las repeticiones de una combinación. La desviación es la desviación estándar muestral. La CPU, los cambios de contexto y la memoria pico corresponden solo a la ventana medida (la preparación y la verificación quedan afuera); "Memoria proceso" es el pico del proceso completo según `/usr/bin/time -v`, como contraste. "Núcleos medios" es la CPU consumida dividida por la duración de la ventana. `n/d` indica que el dato no se pudo medir.

## E1: evento caliente, 100 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 2427650 | 2366920 | 2113855 | 2714932 | 240331 | 0.130 | 1.234 | 1.402 |
| mpsc | 1 | 5 | 74388 | 90926 | 33261 | 102599 | 33210 | 10.157 | 65.912 | 17.433 |
| referencia | 1 | 5 | 2603900 | 2484163 | 2437392 | 2854236 | 205941 | 0.112 | 1.114 | 1.112 |
| mutex | 4 | 5 | 2016957 | 1966204 | 1822903 | 2299860 | 208155 | 0.351 | 15.247 | 13.555 |
| mpsc | 4 | 5 | 324497 | 329682 | 275984 | 357970 | 29795 | 10.293 | 24.812 | 23.434 |
| mutex | 16 | 5 | 1152539 | 1144495 | 941122 | 1360107 | 150421 | 0.521 | 26.378 | 27.301 |
| mpsc | 16 | 5 | 396399 | 398485 | 359472 | 427501 | 24261 | 27.716 | 44.433 | 37.079 |
| mutex | 64 | 5 | 588928 | 577161 | 527362 | 646012 | 52136 | 0.268 | 22.672 | 21.049 |
| mpsc | 64 | 5 | 379906 | 374964 | 341497 | 425029 | 31716 | 52.583 | 85.556 | 79.519 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 0.0 | 0.0 | 0.84 | 2.6 | 2.6 | 1 | 0 | 2.5 |
| mpsc | 1 | 1.2 | 1.1 | 0.83 | 2.7 | 2.6 | 203 | 0 | 2.5 |
| referencia | 1 | 0.0 | 0.0 | 0.85 | 2.6 | 2.6 | 1 | 0 | 2.6 |
| mutex | 4 | 0.2 | 0.1 | 2.83 | 2.6 | 2.6 | 12 | 0 | 2.5 |
| mpsc | 4 | 0.9 | 0.9 | 2.76 | 2.7 | 2.7 | 130 | 0 | 2.5 |
| mutex | 16 | 0.6 | 0.5 | 5.24 | 2.8 | 2.8 | 65 | 0 | 2.6 |
| mpsc | 16 | 1.4 | 1.4 | 4.40 | 2.9 | 2.9 | 179 | 2 | 2.5 |
| mutex | 64 | 1.7 | 1.7 | 4.08 | 3.5 | 3.5 | 250 | 0 | 2.9 |
| mpsc | 64 | 3.6 | 3.7 | 5.75 | 3.8 | 3.8 | 483 | 7 | 3.1 |

## E1: evento caliente, 1000 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 4552066 | 4528523 | 4422767 | 4705982 | 124917 | 0.096 | 0.804 | 0.771 |
| mpsc | 1 | 5 | 100515 | 103817 | 88756 | 107279 | 7260 | 9.588 | 14.960 | 15.078 |
| referencia | 1 | 5 | 4641302 | 4709746 | 4327471 | 4742390 | 176508 | 0.090 | 0.779 | 0.762 |
| mutex | 4 | 5 | 2692969 | 2566289 | 2371333 | 3051811 | 300346 | 0.284 | 19.739 | 20.619 |
| mpsc | 4 | 5 | 423886 | 425627 | 375768 | 485208 | 44163 | 7.935 | 20.723 | 20.889 |
| mutex | 16 | 5 | 1781412 | 1980731 | 910488 | 2159054 | 497776 | 0.581 | 70.722 | 76.884 |
| mpsc | 16 | 5 | 452981 | 456704 | 422098 | 470457 | 20056 | 30.126 | 61.605 | 62.457 |
| mutex | 64 | 5 | 1525720 | 1618340 | 1123590 | 1728801 | 247899 | 0.745 | 116.705 | 114.665 |
| mpsc | 64 | 5 | 410415 | 421125 | 352990 | 452542 | 36857 | 128.499 | 182.033 | 166.181 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 0.2 | 0.2 | 0.98 | 2.6 | 2.6 | 1 | 0 | 2.6 |
| mpsc | 1 | 10.6 | 10.3 | 1.06 | 2.7 | 2.7 | 2004 | 2 | 2.4 |
| referencia | 1 | 0.2 | 0.2 | 0.96 | 2.7 | 2.7 | 1 | 0 | 2.6 |
| mutex | 4 | 1.1 | 1.1 | 2.87 | 2.7 | 2.7 | 55 | 1 | 2.5 |
| mpsc | 4 | 7.0 | 7.0 | 2.95 | 2.8 | 2.8 | 1086 | 0 | 2.5 |
| mutex | 16 | 3.6 | 3.6 | 6.29 | 2.9 | 2.9 | 264 | 15 | 2.5 |
| mpsc | 16 | 8.6 | 8.7 | 3.80 | 3.1 | 3.1 | 1159 | 3 | 2.5 |
| mutex | 64 | 5.5 | 5.0 | 7.54 | 3.5 | 3.5 | 493 | 22 | 2.9 |
| mpsc | 64 | 11.3 | 11.3 | 4.09 | 4.1 | 4.1 | 1482 | 4 | 3.4 |

## E1: evento caliente, 100000 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 4522926 | 4636725 | 4081872 | 4731129 | 268606 | 0.124 | 0.862 | 0.822 |
| mpsc | 1 | 5 | 99506 | 100619 | 96660 | 102627 | 2607 | 9.389 | 14.840 | 14.578 |
| referencia | 1 | 5 | 4540387 | 4539558 | 4337651 | 4668415 | 130586 | 0.118 | 0.900 | 0.902 |
| mutex | 4 | 5 | 3323196 | 3307656 | 3166418 | 3463648 | 111831 | 0.311 | 12.269 | 12.213 |
| mpsc | 4 | 5 | 415249 | 409340 | 375320 | 460107 | 32897 | 9.215 | 18.631 | 18.595 |
| mutex | 16 | 5 | 2146807 | 2129633 | 2091250 | 2215465 | 57359 | 1.928 | 57.077 | 57.357 |
| mpsc | 16 | 5 | 548717 | 561817 | 478572 | 584974 | 42532 | 27.910 | 46.226 | 43.451 |
| mutex | 64 | 5 | 2151630 | 2158515 | 2087244 | 2185130 | 37649 | 2.831 | 257.597 | 253.235 |
| mpsc | 64 | 5 | 567852 | 574718 | 541301 | 581166 | 15791 | 109.599 | 143.290 | 142.547 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 22.2 | 21.6 | 1.00 | 12.5 | 12.6 | 1 | 1 | 20.7 |
| mpsc | 1 | 1077.8 | 1071.2 | 1.07 | 12.7 | 12.6 | 199963 | 79 | 21.0 |
| referencia | 1 | 22.0 | 22.0 | 1.00 | 12.6 | 12.6 | 1 | 1 | 20.8 |
| mutex | 4 | 95.0 | 96.9 | 3.15 | 12.5 | 12.5 | 4224 | 7 | 20.6 |
| mpsc | 4 | 716.0 | 725.7 | 2.96 | 12.9 | 12.9 | 110655 | 24 | 21.1 |
| mutex | 16 | 430.9 | 435.7 | 9.24 | 12.7 | 12.7 | 30378 | 2473 | 20.7 |
| mpsc | 16 | 707.7 | 689.6 | 3.86 | 13.5 | 13.5 | 101140 | 31 | 21.5 |
| mutex | 64 | 522.1 | 520.3 | 11.22 | 13.8 | 13.8 | 34738 | 2545 | 21.6 |
| mpsc | 64 | 691.3 | 684.8 | 3.92 | 15.3 | 15.3 | 101874 | 49 | 23.0 |

## E2: eventos repartidos, 100 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 2407950 | 2434512 | 1791986 | 2777778 | 376990 | 0.136 | 2.863 | 1.683 |
| mpsc | 1 | 5 | 83390 | 86885 | 63555 | 90857 | 11325 | 10.656 | 46.950 | 25.257 |
| referencia | 1 | 5 | 2321074 | 2379310 | 1467847 | 2718324 | 502520 | 0.130 | 3.018 | 2.244 |
| mutex | 4 | 5 | 3322706 | 3487386 | 2331876 | 4137269 | 724968 | 0.202 | 3.892 | 2.434 |
| mpsc | 4 | 5 | 250751 | 249145 | 233023 | 280802 | 18847 | 13.522 | 30.343 | 32.220 |
| mutex | 16 | 5 | 1429815 | 1449850 | 1004691 | 1944314 | 390159 | 0.249 | 2.806 | 1.744 |
| mpsc | 16 | 5 | 353715 | 347398 | 312763 | 404587 | 33211 | 21.332 | 64.719 | 62.497 |
| mutex | 64 | 5 | 685293 | 648052 | 605848 | 877807 | 109988 | 0.234 | 4.949 | 4.598 |
| mpsc | 64 | 5 | 274985 | 272294 | 191458 | 323088 | 52495 | 18.565 | 63.867 | 71.854 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 0.0 | 0.0 | 0.83 | 3.7 | 3.7 | 1 | 0 | 3.5 |
| mpsc | 1 | 1.2 | 1.1 | 0.96 | 4.7 | 4.7 | 202 | 2 | 4.0 |
| referencia | 1 | 0.0 | 0.0 | 0.79 | 3.7 | 3.7 | 1 | 0 | 3.6 |
| mutex | 4 | 0.1 | 0.1 | 2.80 | 3.7 | 3.7 | 7 | 0 | 3.5 |
| mpsc | 4 | 1.7 | 1.7 | 3.75 | 4.7 | 4.7 | 228 | 1 | 4.1 |
| mutex | 16 | 0.4 | 0.4 | 4.80 | 3.9 | 3.9 | 51 | 0 | 3.5 |
| mpsc | 16 | 2.6 | 2.6 | 7.29 | 4.9 | 4.9 | 279 | 37 | 4.2 |
| mutex | 64 | 1.6 | 1.6 | 4.33 | 4.5 | 4.5 | 241 | 2 | 3.9 |
| mpsc | 64 | 6.2 | 6.1 | 6.69 | 5.6 | 5.6 | 714 | 57 | 4.7 |

## E2: eventos repartidos, 1000 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 4172674 | 4268962 | 3440398 | 4653990 | 465424 | 0.122 | 1.385 | 1.192 |
| mpsc | 1 | 5 | 92316 | 92410 | 91000 | 93669 | 999 | 10.195 | 16.553 | 15.990 |
| referencia | 1 | 5 | 4348390 | 4359217 | 3626070 | 4828174 | 454281 | 0.114 | 1.393 | 1.152 |
| mutex | 4 | 5 | 9606667 | 9474169 | 8346124 | 10927059 | 941319 | 0.155 | 2.344 | 2.444 |
| mpsc | 4 | 5 | 306517 | 305962 | 301892 | 313648 | 4491 | 12.075 | 23.979 | 23.915 |
| mutex | 16 | 5 | 6930165 | 7050123 | 5183108 | 8109370 | 1152388 | 0.192 | 2.246 | 2.234 |
| mpsc | 16 | 5 | 547781 | 550559 | 519098 | 573569 | 23721 | 22.350 | 77.782 | 65.553 |
| mutex | 64 | 5 | 2351521 | 2372170 | 2203281 | 2429050 | 87760 | 0.186 | 4.266 | 4.168 |
| mpsc | 64 | 5 | 565398 | 571236 | 542197 | 581413 | 14978 | 32.529 | 146.502 | 139.552 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 0.2 | 0.2 | 0.97 | 3.7 | 3.7 | 1 | 0 | 3.6 |
| mpsc | 1 | 10.8 | 10.8 | 1.00 | 4.7 | 4.7 | 2004 | 5 | 4.2 |
| referencia | 1 | 0.2 | 0.2 | 0.97 | 3.7 | 3.7 | 1 | 0 | 3.5 |
| mutex | 4 | 0.4 | 0.3 | 3.36 | 3.8 | 3.8 | 8 | 0 | 3.6 |
| mpsc | 4 | 13.0 | 12.9 | 3.96 | 4.8 | 4.8 | 1983 | 13 | 4.1 |
| mutex | 16 | 0.8 | 0.8 | 5.35 | 3.9 | 3.9 | 54 | 1 | 3.6 |
| mpsc | 16 | 17.1 | 17.1 | 9.18 | 5.0 | 5.0 | 1876 | 255 | 4.2 |
| mutex | 64 | 1.9 | 1.9 | 4.31 | 4.5 | 4.5 | 244 | 3 | 4.0 |
| mpsc | 64 | 18.7 | 18.7 | 10.19 | 5.7 | 5.7 | 2040 | 197 | 4.8 |

## E2: eventos repartidos, 100000 llamadas

### Rendimiento

| Variante | Hilos | Corridas | Throughput media (ops/s) | Throughput mediana | Throughput mín | Throughput máx | Desv. | p50 media (µs) | p99 media (µs) | p99 mediana (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 5 | 4332274 | 4311202 | 4188224 | 4495071 | 148936 | 0.126 | 0.864 | 0.842 |
| mpsc | 1 | 5 | 90847 | 91670 | 85637 | 94098 | 3141 | 10.496 | 15.994 | 15.549 |
| referencia | 1 | 5 | 4417244 | 4373865 | 4199049 | 4695517 | 190544 | 0.126 | 0.886 | 0.901 |
| mutex | 4 | 5 | 12531571 | 12539425 | 12272594 | 12765131 | 195619 | 0.152 | 1.116 | 1.112 |
| mpsc | 4 | 5 | 322949 | 323946 | 319287 | 325289 | 2317 | 11.948 | 19.607 | 19.546 |
| mutex | 16 | 5 | 19382605 | 19220714 | 18633126 | 20133407 | 573279 | 0.210 | 4.761 | 4.388 |
| mpsc | 16 | 5 | 583445 | 585666 | 565301 | 600696 | 16782 | 23.316 | 77.972 | 74.841 |
| mutex | 64 | 5 | 21621052 | 21949601 | 20869488 | 22316317 | 666250 | 0.216 | 8.504 | 8.506 |
| mpsc | 64 | 5 | 732657 | 723465 | 711075 | 756389 | 21080 | 69.981 | 301.451 | 308.408 |

### Recursos durante la ventana

| Variante | Hilos | CPU media (ms) | CPU mediana (ms) | Núcleos medios | Memoria pico media (MB) | Memoria pico mediana (MB) | Ctx voluntarios media | Ctx involuntarios media | Memoria proceso media (MB) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| mutex | 1 | 23.1 | 23.2 | 1.00 | 13.1 | 13.1 | 1 | 2 | 18.1 |
| mpsc | 1 | 1100.4 | 1092.2 | 1.00 | 13.3 | 13.3 | 199976 | 97 | 19.4 |
| referencia | 1 | 22.6 | 22.8 | 1.00 | 13.1 | 13.1 | 1 | 2 | 18.1 |
| mutex | 4 | 28.6 | 28.4 | 3.58 | 13.3 | 13.2 | 192 | 4 | 18.0 |
| mpsc | 4 | 1260.9 | 1258.7 | 4.07 | 13.7 | 13.8 | 196596 | 570 | 19.6 |
| mutex | 16 | 44.8 | 44.6 | 8.67 | 13.6 | 13.6 | 713 | 35 | 18.1 |
| mpsc | 16 | 1641.2 | 1639.6 | 9.57 | 14.8 | 14.8 | 176881 | 27324 | 20.6 |
| mutex | 64 | 48.8 | 48.9 | 10.53 | 14.6 | 14.6 | 1054 | 82 | 18.8 |
| mpsc | 64 | 1549.1 | 1550.0 | 11.34 | 16.7 | 16.7 | 153652 | 12753 | 22.2 |
