"""Métricas sobre a camada de consumo (Gold).

1. Média mensal de total_amount: soma por mês de embarque e média desses totais. Valores
   negativos e altos são mantidos. Mês sem dados na janela bloqueia a média.
2. Passageiros por hora de embarque em um mês: média por corrida, excluindo zero e nulo,
   com cobertura e contagens de zeros e nulos por hora.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from batch.config import Config, PublicacaoBloqueada
from batch.silver import filtro_janela

SOMA = "DECIMAL(38,6)"


def totais_mensais(gold: DataFrame, cfg: Config) -> dict[str, Decimal]:
    linhas = (
        gold.where(filtro_janela(cfg))
        .groupBy(F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("mes"))
        .agg(F.sum(F.col("total_amount").cast(SOMA)).alias("total"))
        .collect()
    )
    totais = {r["mes"]: r["total"] for r in linhas}
    faltantes = [m for m in cfg.meses() if m not in totais]
    if faltantes:
        raise PublicacaoBloqueada([f"mês sem dados na camada de consumo: {m}" for m in faltantes])
    return {m: totais[m] for m in cfg.meses()}


def media_mensal(gold: DataFrame, cfg: Config) -> Decimal:
    totais = totais_mensais(gold, cfg)
    return sum(totais.values(), Decimal(0)) / len(totais)


def passageiros_por_hora(gold: DataFrame, inicio: date, fim: date) -> DataFrame:
    pickup = F.col("tpep_pickup_datetime")
    pax = F.col("passenger_count")
    considerada = pax.isNotNull() & (pax != 0)
    return (
        gold.where((pickup >= F.lit(f"{inicio} 00:00:00").cast("timestamp_ntz"))
                   & (pickup < F.lit(f"{fim} 00:00:00").cast("timestamp_ntz")))
        .groupBy(F.hour(pickup).alias("hora"))
        .agg(
            F.count(F.lit(1)).alias("corridas"),
            F.sum(F.when(pax.isNull(), 1).otherwise(0)).alias("nulos"),
            F.sum(F.when(pax == 0, 1).otherwise(0)).alias("zeros"),
            F.sum(F.when(considerada, 1).otherwise(0)).alias("consideradas"),
            F.avg(F.when(considerada, pax)).alias("media_passageiros"),
        )
        .withColumn("cobertura", F.col("consideradas") / F.col("corridas"))
        .orderBy("hora")
    )
