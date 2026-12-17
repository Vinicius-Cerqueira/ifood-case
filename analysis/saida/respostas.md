# Respostas: corridas Yellow Taxi NYC, janeiro a maio de 2023

Saída do job `analises` (`analysis/executar_analises.py` com `analysis/respostas.sql` e `analysis/relatorio.py`).

- **Fonte:** `workspace.ifood_case.gold_corridas VERSION AS OF 1`, a versão do último evento `publicada` do registro (registrado em 2026-12-17 15:51:34, fuso da sessão Etc/UTC).
- **Versão atual da Gold:** 1 (igual à publicada).
- **Código:** identidade sha256 `185c72c075950fe011aca0f613e3da6c657c04990534a897c76f2fd2b393af4a` (31 arquivos); Spark 4.2.0.
- **Execução:** 215950511507871, gerada em 2026-12-17 21:40 UTC.
- **Tempo:** `tpep_pickup_datetime` é `timestamp_ntz`, o relógio local gravado na origem; mês e hora de embarque não dependem do fuso da sessão.
- **Frota:** só Yellow, o único tipo carregado.

## 1. Média de `total_amount` recebido por mês

**Resposta: US$ 90.120.269,65 por mês** (média dos 5 totais mensais; valor exato 90.120.269,646).

Premissas: cada corrida conta no mês de embarque, não no mês do arquivo; a soma é em `DECIMAL(38,6)`; valores negativos e altos ficam: são valores registrados na origem, e excluí-los exigiria uma regra de negócio que o case não define.

| Mês de embarque | Corridas | Total (US$) | Corridas com total negativo | Soma dos negativos (US$) | Maior total (US$) |
|---|---:|---:|---:|---:|---:|
| 2023-01 | 3.066.726 | 82.863.594,11 | 25.204 | -604.996,84 | 1.169,40 |
| 2023-02 | 2.914.003 | 78.381.600,43 | 24.903 | -593.324,65 | 2.208,10 |
| 2023-03 | 3.403.660 | 94.634.027,66 | 29.760 | -729.063,73 | 2.100,00 |
| 2023-04 | 3.288.248 | 92.956.843,11 | 29.763 | -752.790,49 | 2.451,00 |
| 2023-05 | 3.513.645 | 101.765.282,92 | 31.777 | -808.129,06 | 6.304,90 |
| **Soma** | 16.186.282 | 450.601.348,23 | 141.407 | -3.488.304,77 | |
| **Média dos 5 meses** | | 90.120.269,646 | | | |

Sensibilidade, leitura por corrida: a soma do período dividida pelas corridas daria US$ 27,84 por corrida (450.601.348,23 / 16.186.282). Esse número responde a outra pergunta, o valor médio de uma corrida. A pergunta pede o valor recebido em um mês, por isso a resposta adotada é a média dos totais mensais.

## 2. Média de passageiros por hora do dia, maio de 2023

**Resposta:** a média por hora está na tabela. No mês, 1,3830 passageiro por corrida (média ponderada pelas corridas consideradas).

Premissas: média por corrida, por hora de embarque; `passenger_count` zero ou nulo fica fora da média e entra na cobertura; valores de 7 a 9 ficam; todas as corridas com embarque em maio, de qualquer arquivo.

| Hora | Corridas | Nulos | Zeros | Consideradas | Cobertura | Passageiros | Média |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 00 | 94.074 | 3.275 | 1.017 | 89.782 | 95,44% | 128.112 | 1,4269 |
| 01 | 61.343 | 2.306 | 647 | 58.390 | 95,19% | 83.857 | 1,4362 |
| 02 | 39.692 | 1.620 | 458 | 37.614 | 94,76% | 54.693 | 1,4541 |
| 03 | 26.083 | 1.250 | 262 | 24.571 | 94,20% | 35.650 | 1,4509 |
| 04 | 18.024 | 1.717 | 176 | 16.131 | 89,50% | 22.646 | 1,4039 |
| 05 | 20.303 | 1.549 | 273 | 18.481 | 91,03% | 23.719 | 1,2834 |
| 06 | 49.490 | 2.624 | 979 | 45.887 | 92,72% | 57.865 | 1,2610 |
| 07 | 99.582 | 5.109 | 2.148 | 92.325 | 92,71% | 118.318 | 1,2815 |
| 08 | 135.525 | 6.367 | 2.950 | 126.208 | 93,13% | 163.493 | 1,2954 |
| 09 | 150.172 | 5.207 | 3.158 | 141.807 | 94,43% | 186.022 | 1,3118 |
| 10 | 162.487 | 4.383 | 3.355 | 154.749 | 95,24% | 208.480 | 1,3472 |
| 11 | 176.555 | 4.359 | 3.576 | 168.620 | 95,51% | 229.629 | 1,3618 |
| 12 | 190.263 | 4.639 | 3.701 | 181.923 | 95,62% | 250.255 | 1,3756 |
| 13 | 194.824 | 4.669 | 3.958 | 186.197 | 95,57% | 257.838 | 1,3848 |
| 14 | 211.942 | 5.175 | 4.251 | 202.516 | 95,55% | 281.460 | 1,3898 |
| 15 | 216.567 | 5.383 | 4.257 | 206.927 | 95,55% | 290.038 | 1,4016 |
| 16 | 216.398 | 5.364 | 3.985 | 207.049 | 95,68% | 289.587 | 1,3986 |
| 17 | 236.207 | 5.986 | 4.110 | 226.111 | 95,73% | 314.258 | 1,3898 |
| 18 | 250.490 | 6.137 | 4.128 | 240.225 | 95,90% | 332.393 | 1,3837 |
| 19 | 224.290 | 5.002 | 3.489 | 215.799 | 96,21% | 300.485 | 1,3924 |
| 20 | 198.821 | 4.257 | 2.723 | 191.841 | 96,49% | 268.770 | 1,4010 |
| 21 | 203.316 | 4.868 | 2.458 | 195.990 | 96,40% | 278.204 | 1,4195 |
| 22 | 189.027 | 5.595 | 2.100 | 181.332 | 95,93% | 258.812 | 1,4273 |
| 23 | 148.170 | 4.955 | 1.566 | 141.649 | 95,60% | 201.439 | 1,4221 |
| **Maio** | 3.513.645 | 101.796 | 59.725 | 3.352.124 | 95,40% | 4.636.023 | 1,3830 |

Cobertura por hora: menor às 04h (89,50%) e maior às 20h (96,49%). A diferença de cobertura, sozinha, não demonstra viés, mas limita a generalização das médias por hora: não se sabe quantos passageiros havia nas corridas com zero ou nulo.

Sensibilidade aos zeros: contando os zeros como zero passageiro e deixando os nulos fora, a média de maio seria 1,3588 (3.411.849 corridas com `passenger_count` preenchido), contra 1,3830 na regra adotada.

Distribuição de `passenger_count` em maio (todas as corridas):

| passenger_count | Corridas |
|---:|---:|
| nulo | 101.796 |
| 0 | 59.725 |
| 1 | 2.568.165 |
| 2 | 521.903 |
| 3 | 125.505 |
| 4 | 63.671 |
| 5 | 44.480 |
| 6 | 28.370 |
| 7 | 10 |
| 8 | 17 |
| 9 | 3 |

Efeito da regra "7 a 9 ficam": 30 corridas com 7 ou mais passageiros em maio (7: 10, 8: 17, 9: 3). Média do mês com elas: 1,383011; só com 1 a 6 passageiros: 1,382953 (diferença de 0,000057).

## Conferência interna

- [OK] totais mensais: SQL = batch.metricas.totais_mensais
- [OK] média dos totais: SQL = soma dos totais / meses
- [OK] média por corrida: SQL = soma dos totais / corridas da Gold no período (diferença < 0,000001)
- [OK] maio por hora: SQL = batch.metricas.passageiros_por_hora (contagens iguais; médias e cobertura com diferença < 1e-12 ou nulas nos dois lados)
- [OK] maio com os zeros como zero: SQL = média de passenger_count pela API de DataFrame (diferença < 1e-12 ou nulas nos dois lados)

As âncoras externas (média dos totais, corridas, consideradas e cobertura de maio) são conferidas pelo job `conferencia_aceite` (`validacao/conferir_aceite.py`).
