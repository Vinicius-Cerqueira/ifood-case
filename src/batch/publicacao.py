"""Validação antes de publicar, registro da versão validada e Gold.

A validação agrupa por (arquivo_origem, sha256): agrupar só por arquivo deixaria uma
versão antiga e a corrigida passarem juntas. Bronze e Silver são comparadas com o mesmo
filtro de janela, em contagem de linhas e soma exata (DECIMAL) de total_amount.

A Gold lê a Silver na versão Delta registrada como validada, nunca a mais recente.
"""

from __future__ import annotations

import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.config import Config, PublicacaoBloqueada
from batch.silver import bronze_aprovada, filtro_janela

COLUNAS_GOLD = [
    "VendorID", "passenger_count", "total_amount", "tpep_pickup_datetime", "tpep_dropoff_datetime",
]
SOMA = "DECIMAL(38,6)"


def _agregar(df: DataFrame, cfg: Config) -> dict[tuple[str, str], dict]:
    na_janela = filtro_janela(cfg)
    linhas = (
        df.groupBy("arquivo_origem", "sha256")
        .agg(
            F.count(F.lit(1)).alias("linhas_total"),
            F.sum(F.when(na_janela, 1).otherwise(0)).alias("linhas"),
            F.sum(F.when(na_janela, F.col("total_amount").cast(SOMA))).alias("soma_total_amount"),
        )
        .collect()
    )
    return {(r["arquivo_origem"], r["sha256"]): r.asDict() for r in linhas}


def validar_publicacao(spark: SparkSession, cfg: Config, aprovadas: list[tuple[str, str]],
                       versao_silver: int) -> list[dict]:
    """Compara Bronze aprovada e Silver (na versão informada) por lote. Bloqueia em divergência."""
    bronze = _agregar(bronze_aprovada(spark, cfg, aprovadas), cfg)
    silver = _agregar(spark.sql(f"SELECT * FROM {cfg.silver} VERSION AS OF {versao_silver}"), cfg)

    motivos, lotes = [], []
    esperados = set(aprovadas)
    for chave in sorted(set(silver) - esperados):
        motivos.append(f"lote na Silver sem versão aprovada: {chave[0]} ({chave[1]})")
    for arq, sha in sorted(esperados):
        b, s = bronze.get((arq, sha)), silver.get((arq, sha))
        if b is None:
            motivos.append(f"lote ausente na Bronze: {arq} ({sha})")
            continue
        s_linhas = s["linhas"] if s else 0
        s_soma = s["soma_total_amount"] if s else None
        if b["linhas"] != s_linhas or b["soma_total_amount"] != s_soma:
            motivos.append(
                f"divergência no lote {arq} ({sha}): Bronze {b['linhas']} linhas / {b['soma_total_amount']}, "
                f"Silver {s_linhas} linhas / {s_soma}"
            )
        lotes.append({"arquivo_origem": arq, "sha256": sha, "linhas": b["linhas"],
                      "soma_total_amount": str(b["soma_total_amount"])})
    if motivos:
        raise PublicacaoBloqueada(motivos)
    return lotes


def registrar_publicacao(spark: SparkSession, cfg: Config, versao_silver: int, lotes: list[dict],
                         id_execucao: str) -> None:
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {cfg.publicacoes} "
        "(id_execucao STRING, versao_silver BIGINT, registrado_em TIMESTAMP, lotes STRING) "
        "USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')"
    )
    registro = spark.range(1).select(
        F.lit(id_execucao).alias("id_execucao"),
        F.lit(versao_silver).cast("bigint").alias("versao_silver"),
        F.current_timestamp().alias("registrado_em"),
        F.lit(json.dumps(lotes, sort_keys=True)).alias("lotes"),
    )
    registro.write.mode("append").saveAsTable(cfg.publicacoes)


def versao_silver_publicada(spark: SparkSession, cfg: Config) -> int:
    linha = (
        spark.table(cfg.publicacoes)
        .orderBy(F.col("registrado_em").desc(), F.col("versao_silver").desc())
        .select("versao_silver").first()
    )
    if linha is None:
        raise PublicacaoBloqueada(["nenhuma versão da Silver registrada como validada"])
    return int(linha["versao_silver"])


def publicar_gold(spark: SparkSession, cfg: Config) -> int:
    """Reescreve a Gold a partir da versão validada registrada. Devolve essa versão da Silver."""
    versao = versao_silver_publicada(spark, cfg)
    colunas = ", ".join(COLUNAS_GOLD)
    (spark.sql(f"SELECT {colunas} FROM {cfg.silver} VERSION AS OF {versao}")
     .write.mode("overwrite").saveAsTable(cfg.gold))
    return versao
