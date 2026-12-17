-- Respostas às duas perguntas do case, sobre a Gold do lote (workspace.ifood_case.gold_corridas).
--
-- {gold} é trocado por analysis/executar_analises.py pela Gold na versão do último evento
-- 'publicada' do registro, por exemplo: workspace.ifood_case.gold_corridas VERSION AS OF 1.
-- Cada bloco começa com "-- nome: <nome>" e é executado separadamente.
--
-- tpep_pickup_datetime é TIMESTAMP_NTZ, o relógio local gravado na origem: o mês e a hora de
-- embarque não dependem do fuso da sessão Spark.

-- nome: m1_totais_mensais
-- Pergunta 1. Total de total_amount por mês de embarque (não pelo mês do arquivo), somado em
-- DECIMAL(38,6): resultado exato e independente da ordem da soma. Valores negativos e altos ficam;
-- as três últimas colunas são o contexto dessa premissa.
SELECT date_format(tpep_pickup_datetime, 'yyyy-MM')                        AS mes,
       count(*)                                                            AS corridas,
       sum(CAST(total_amount AS DECIMAL(38,6)))                            AS total_amount,
       count_if(total_amount < 0)                                          AS corridas_negativas,
       coalesce(sum(CASE WHEN total_amount < 0
                         THEN CAST(total_amount AS DECIMAL(38,6)) END), 0) AS soma_negativas,
       max(CAST(total_amount AS DECIMAL(38,6)))                            AS maior_total
FROM {gold}
WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-01-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00'
GROUP BY 1
ORDER BY 1;

-- nome: m1_media
-- Resposta 1: média dos cinco totais mensais (soma do período dividida pelo número de meses).
-- Sensibilidade: media_por_corrida (soma do período dividida pelas corridas) responde a outra
-- pergunta, o valor médio de uma corrida; fica na saída para mostrar a diferença de leitura.
WITH totais AS (
  SELECT date_format(tpep_pickup_datetime, 'yyyy-MM') AS mes,
         count(*)                                     AS corridas,
         sum(CAST(total_amount AS DECIMAL(38,6)))     AS total
  FROM {gold}
  WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-01-01 00:00:00'
    AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00'
  GROUP BY 1
)
SELECT count(*) AS meses, sum(total) AS soma, avg(total) AS media,
       sum(corridas) AS corridas, sum(total) / sum(corridas) AS media_por_corrida
FROM totais;

-- nome: m2_por_hora
-- Pergunta 2. Maio de 2023, por hora de embarque: média de passenger_count por corrida, sem zero
-- e sem nulo. Valores de 7 a 9 ficam. Cobertura = corridas consideradas / todas as corridas da hora.
SELECT hour(tpep_pickup_datetime)                                   AS hora,
       count(*)                                                     AS corridas,
       count_if(passenger_count IS NULL)                            AS nulos,
       count_if(passenger_count = 0)                                AS zeros,
       count_if(passenger_count <> 0)                               AS consideradas,
       sum(CASE WHEN passenger_count <> 0 THEN passenger_count END) AS passageiros,
       avg(CASE WHEN passenger_count <> 0 THEN passenger_count END) AS media_passageiros,
       count_if(passenger_count <> 0) / count(*)                    AS cobertura
FROM {gold}
WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-05-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00'
GROUP BY 1
ORDER BY 1;

-- nome: m2_maio
-- Maio inteiro: contagens, média geral por corrida e duas sensibilidades: a média só com 1 a 6
-- passageiros (efeito da regra "7 a 9 ficam") e a média com os zeros contando como zero
-- passageiro e os nulos fora (efeito da regra "zero fica fora").
SELECT count(*)                                                       AS corridas,
       count_if(passenger_count IS NULL)                              AS nulos,
       count_if(passenger_count = 0)                                  AS zeros,
       count_if(passenger_count <> 0)                                 AS consideradas,
       sum(CASE WHEN passenger_count <> 0 THEN passenger_count END)   AS passageiros,
       avg(CASE WHEN passenger_count <> 0 THEN passenger_count END)   AS media_passageiros,
       avg(CASE WHEN passenger_count BETWEEN 1 AND 6 THEN passenger_count END) AS media_so_1_a_6,
       avg(passenger_count)                                           AS media_zeros_como_zero
FROM {gold}
WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-05-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00';

-- nome: m2_distribuicao
-- Distribuição de passenger_count em maio, todas as corridas: mostra quantas linhas cada premissa
-- afeta (nulos e zeros saem da média; 7 ou mais ficam).
SELECT passenger_count, count(*) AS corridas
FROM {gold}
WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-05-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00'
GROUP BY 1
ORDER BY 1 NULLS FIRST;
