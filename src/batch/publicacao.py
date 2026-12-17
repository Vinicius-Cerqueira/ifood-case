"""Validação antes de publicar, registro da versão validada e Gold.

A validação agrupa por (arquivo_origem, sha256): agrupar só por arquivo deixaria uma
versão antiga e a corrigida passarem juntas. Por lote, confere:
- Silver inteira na janela: toda linha com embarque não nulo e dentro de [inicio, fim). Sem
  isso, reaplicar o filtro nos dois lados esconderia uma linha a mais fora da janela, e a Gold
  publicaria a Silver inteira;
- Bronze na janela x Silver: contagem e soma exata (DECIMAL) de total_amount;
- Bronze x arquivo pousado: contagem total igual ao num_rows dos metadados do Parquet;
- Bronze com uma única carga (um só ingerido_em) por lote.
O SDP (sdp.transformacoes.validacao_por_lote) também compara o total da Silver com a contagem
na janela da própria Silver, mesmo quando a soma e a contagem da Bronze coincidem.

Registro em `publicacoes` (só inserções), em dois eventos:
- `validada`: intenção de publicar a versão da Silver que passou na validação;
- `publicada`: confirmação gravada depois que a Gold foi escrita, com a versão da Gold.
A Gold lê a Silver na versão do último evento `validada`, nunca a mais recente.
"""

from __future__ import annotations

import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.config import Config, PublicacaoBloqueada
from batch.silver import bronze_aprovada, filtro_janela, versao_atual

COLUNAS_GOLD = [
    "VendorID", "passenger_count", "total_amount", "tpep_pickup_datetime", "tpep_dropoff_datetime",
]
SOMA = "DECIMAL(38,6)"


def _agregar(df: DataFrame, cfg: Config) -> dict[tuple[str, str], dict]:
    """Por lote: linhas_total; linhas e soma só na janela (embarque nulo fica fora dela)."""
    na_janela = filtro_janela(cfg)
    linhas = (
        df.groupBy("arquivo_origem", "sha256")
        .agg(
            F.count(F.lit(1)).alias("linhas_total"),
            F.countDistinct("ingerido_em").alias("cargas"),
            F.sum(F.when(na_janela, 1).otherwise(0)).alias("linhas"),
            F.sum(F.when(na_janela, F.col("total_amount").cast(SOMA))).alias("soma_total_amount"),
        )
        .collect()
    )
    return {(r["arquivo_origem"], r["sha256"]): r.asDict() for r in linhas}


def validar_publicacao(spark: SparkSession, cfg: Config, aprovadas: list[tuple[str, str]],
                       versao_silver: int, linhas_origem: dict[tuple[str, str], int]) -> list[dict]:
    """Confere Bronze, Silver (na versão informada) e arquivos pousados por lote. Bloqueia em divergência."""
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
        if b["cargas"] != 1:
            motivos.append(f"lote {arq} ({sha}) com {b['cargas']} cargas na Bronze; esperado 1")
        no_arquivo = linhas_origem.get((arq, sha))
        if b["linhas_total"] != no_arquivo:
            motivos.append(f"lote {arq} ({sha}): Bronze tem {b['linhas_total']} linhas, "
                           f"arquivo pousado tem {no_arquivo} (metadados do Parquet)")
        if s and s["linhas_total"] != s["linhas"]:
            motivos.append(f"lote {arq} ({sha}): Silver tem {s['linhas_total'] - s['linhas']} linhas "
                           "fora da janela ou sem embarque")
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


def registrar_evento(spark: SparkSession, cfg: Config, evento: str, id_execucao: str,
                     versao_silver: int, versao_gold: int | None = None, lotes: list[dict] | None = None) -> None:
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {cfg.publicacoes} "
        "(id_execucao STRING, evento STRING, versao_silver BIGINT, versao_gold BIGINT, "
        "registrado_em TIMESTAMP, lotes STRING) "
        "USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')"
    )
    spark.range(1).select(
        F.lit(id_execucao).alias("id_execucao"),
        F.lit(evento).alias("evento"),
        F.lit(versao_silver).cast("bigint").alias("versao_silver"),
        F.lit(versao_gold).cast("bigint").alias("versao_gold"),
        F.current_timestamp().alias("registrado_em"),
        F.lit(json.dumps(lotes, sort_keys=True) if lotes is not None else None).cast("string").alias("lotes"),
    ).write.mode("append").saveAsTable(cfg.publicacoes)


def versao_silver_validada(spark: SparkSession, cfg: Config) -> int:
    linha = (
        spark.table(cfg.publicacoes).where(F.col("evento") == "validada")
        .orderBy(F.col("registrado_em").desc(), F.col("versao_silver").desc())
        .select("versao_silver").first()
    )
    if linha is None:
        raise PublicacaoBloqueada(["nenhuma versão da Silver registrada como validada"])
    return int(linha["versao_silver"])


def publicar_gold(spark: SparkSession, cfg: Config) -> tuple[int, int]:
    """Reescreve a Gold a partir da última versão validada da Silver. Devolve (versão Silver, versão Gold)."""
    versao = versao_silver_validada(spark, cfg)
    colunas = ", ".join(COLUNAS_GOLD)
    (spark.sql(f"SELECT {colunas} FROM {cfg.silver} VERSION AS OF {versao}")
     .write.mode("overwrite").saveAsTable(cfg.gold))
    return versao, versao_atual(spark, cfg.gold)
