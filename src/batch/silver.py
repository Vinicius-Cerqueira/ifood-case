"""Silver: reconstrução integral a partir das versões aprovadas na Bronze.

- tipos normalizados (inteiros como BIGINT, airport_fee com nome único);
- DOUBLE -> BIGINT só quando todos os valores são inteiros; caso contrário bloqueia;
- janela [inicio, fim) pelo embarque, no relógio local gravado na origem (TIMESTAMP_NTZ);
- sem deduplicação e sem particionamento físico.
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.config import Config, PublicacaoBloqueada
from batch.ingestao import COLUNAS_BRONZE, COLUNAS_LINHAGEM

COLUNAS_SILVER: dict[str, str] = {
    **COLUNAS_BRONZE,
    "passenger_count": "BIGINT",
    "RatecodeID": "BIGINT",
}
LIMITE_BIGINT = 9.223372036854775807e18


def filtro_janela(cfg: Config) -> Column:
    inicio = F.lit(f"{cfg.inicio.isoformat()} 00:00:00").cast("timestamp_ntz")
    fim = F.lit(f"{cfg.fim.isoformat()} 00:00:00").cast("timestamp_ntz")
    pickup = F.col("tpep_pickup_datetime")
    return (pickup >= inicio) & (pickup < fim)


def filtro_versoes(aprovadas: list[tuple[str, str]]) -> Column:
    if not aprovadas:
        raise PublicacaoBloqueada(["nenhuma versão aprovada para reconstruir a Silver"])
    return reduce(
        lambda a, b: a | b,
        [(F.col("arquivo_origem") == arq) & (F.col("sha256") == sha) for arq, sha in aprovadas],
    )


def bronze_aprovada(spark: SparkSession, cfg: Config, aprovadas: list[tuple[str, str]]) -> DataFrame:
    return spark.table(cfg.bronze).where(filtro_versoes(aprovadas))


def conferir_inteiros(df: DataFrame) -> None:
    """Bloqueia se alguma coluna DOUBLE destinada a BIGINT tem valor não inteiro, NaN ou fora da faixa."""
    colunas = [c for c, t in COLUNAS_SILVER.items() if t == "BIGINT" and COLUNAS_BRONZE[c] == "DOUBLE"]
    contagens = df.agg(*[
        F.sum(
            F.when(
                F.col(c).isNotNull()
                & (F.isnan(c) | (F.abs(c) >= LIMITE_BIGINT) | ((F.col(c) % 1) != 0)),
                1,
            ).otherwise(0)
        ).alias(c)
        for c in colunas
    ]).first().asDict()
    problemas = [f"{c}: {n} valores não inteiros; conversão para BIGINT perderia informação"
                 for c, n in contagens.items() if n]
    if problemas:
        raise PublicacaoBloqueada(problemas)


def versao_atual(spark: SparkSession, tabela: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {tabela} LIMIT 1").first()["version"])


def reconstruir_silver(spark: SparkSession, cfg: Config, aprovadas: list[tuple[str, str]]) -> int:
    """Reescreve a Silver por inteiro e devolve a versão Delta gerada (ainda não validada)."""
    origem = bronze_aprovada(spark, cfg, aprovadas).where(filtro_janela(cfg))
    conferir_inteiros(origem)
    colunas = [F.col(c).cast(t).alias(c) for c, t in COLUNAS_SILVER.items()] + list(COLUNAS_LINHAGEM)
    origem.select(*colunas).write.mode("overwrite").saveAsTable(cfg.silver)
    return versao_atual(spark, cfg.silver)
