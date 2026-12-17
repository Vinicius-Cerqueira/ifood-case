"""Transformações da versão SDP, como funções puras de DataFrame.

Não dependem do módulo de pipelines: a definição do pipeline (definicao_pipeline.py) só as
chama, e os testes as exercitam em DataFrames pequenos sem atualizar um pipeline.

As regras são as mesmas do lote (src/batch). O que muda é a forma de bloquear: dentro de um
pipeline declarativo não há passo imperativo entre uma tabela e outra, então cada bloqueio é
uma expressão que falha a própria consulta (raise_error) quando a regra é violada. Consulta que
falha não grava: a tabela continua com o conteúdo anterior.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from batch.config import Config, EntradaManifesto
from batch.ingestao import (
    COLUNAS_BRONZE, COLUNAS_LINHAGEM, MAIOR_INTEIRO_EXATO_EM_DOUBLE, caminho_versao, planejar_conformacao,
)
from batch.publicacao import COLUNAS_GOLD, SOMA
from batch.silver import COLUNAS_SILVER, LIMITE_BIGINT, filtro_janela, filtro_versoes

COLUNA_RESGATE = "_rescued_data"  # coluna que o Auto Loader acrescenta ao inferir o esquema

# Regras por lote (arquivo_origem, sha256), avaliadas sobre o resultado de validacao_por_lote.
# Cada expressão é estritamente booleana (sem NULL).
REGRAS = {
    "versao_aprovada_no_manifesto": "coalesce(aprovado, false)",
    "lote_presente_na_bronze": "coalesce(linhas_bronze, 0) > 0",
    "uma_carga_por_lote": "coalesce(cargas, 0) = 1",
    "bronze_igual_ao_parquet": "coalesce(linhas_bronze = linhas_parquet, false)",
    "contagem_bronze_silver": "coalesce(linhas_bronze_janela, 0) = coalesce(linhas_silver, 0)",
    "soma_bronze_silver": "soma_bronze_janela <=> soma_silver",
    "silver_na_janela": "coalesce(linhas_silver_janela, 0) = coalesce(linhas_silver, 0)",
}


@dataclass(frozen=True)
class LoteEsperado:
    arquivo: str
    sha256: str | None  # None: sem versão aprovada no manifesto
    caminho: str | None  # arquivo pousado da versão aprovada
    linhas_parquet: int | None  # num_rows do Parquet pousado; None se o arquivo não existe

    @property
    def diretorio(self) -> str | None:
        return os.path.dirname(self.caminho) if self.caminho else None


def lotes_esperados(cfg: Config, manifesto: list[EntradaManifesto]) -> list[LoteEsperado]:
    """Um lote por arquivo da janela: a versão aprovada no manifesto e o que está pousado."""
    import pyarrow.parquet as pq

    por_arquivo = {e.arquivo: e for e in manifesto}
    lotes = []
    for arquivo in cfg.arquivos_esperados():
        entrada = por_arquivo.get(arquivo)
        if entrada is None or not entrada.aprovado:
            lotes.append(LoteEsperado(arquivo, None, None, None))
            continue
        caminho = caminho_versao(cfg.landing, arquivo, entrada.sha256)
        linhas = pq.ParquetFile(caminho).metadata.num_rows if os.path.exists(caminho) else None
        lotes.append(LoteEsperado(arquivo, entrada.sha256, caminho, linhas))
    return lotes


def versoes_pousadas(cfg: Config) -> list[LoteEsperado]:
    """Cada versão pousada de um arquivo da janela (landing/<arquivo>/sha256_<hash>/<arquivo>).

    O pouso só grava a versão cujo hash conferiu com o aprovado no momento do pouso; versões
    substituídas depois continuam no landing, como continuam na Bronze do lote.
    """
    versoes = []
    for arquivo in cfg.arquivos_esperados():
        pasta = os.path.dirname(os.path.dirname(caminho_versao(cfg.landing, arquivo, "")))
        if not os.path.isdir(pasta):
            continue
        for nome in sorted(os.listdir(pasta)):
            sha = nome.removeprefix("sha256_")
            caminho = caminho_versao(cfg.landing, arquivo, sha)
            if nome.startswith("sha256_") and os.path.exists(caminho):
                versoes.append(LoteEsperado(arquivo, sha, caminho, None))
    return versoes


def nome_fluxo(lote: LoteEsperado) -> str:
    """Nome estável do fluxo de ingestão de uma versão: mês, início do hash e o diretório lido."""
    mes = lote.arquivo.removesuffix(".parquet").rsplit("_", 1)[-1].replace("-", "_")
    diretorio = hashlib.sha256(lote.diretorio.encode("utf-8")).hexdigest()[:8]
    return f"bronze_{mes}_{lote.sha256[:12]}_{diretorio}"


# ---------------------------------------------------------------- guardas


def _guarda(falhas: list[tuple[Column, Column]]) -> Column:
    """Condição de filtro: verdadeira quando nenhuma falha ocorre; do contrário, interrompe a
    consulta com a mensagem da primeira falha. As condições são tornadas estritamente booleanas
    (NULL vira falso) porque o otimizador pode reescrever o CASE como OR e avaliar o raise_error
    quando a condição é NULL."""
    if not falhas:
        return F.lit(True)
    expressao = None
    for condicao, mensagem in falhas:
        condicao = F.coalesce(condicao, F.lit(False))
        expressao = (F.when(condicao, F.raise_error(mensagem)) if expressao is None
                     else expressao.when(condicao, F.raise_error(mensagem)))
    return expressao.otherwise(F.lit(True))


# ---------------------------------------------------------------- Bronze


def conformar_fluxo(df: DataFrame, arquivo: str, sha256: str) -> DataFrame:
    """Bronze a partir de uma versão aprovada lida pelo Auto Loader (ou por spark.read).

    Mesmas conversões sem perda do lote (planejar_conformacao). O que no lote é uma contagem
    antes de inserir vira guarda por linha: inteiro fora da faixa exata do DOUBLE ou dado
    resgatado pelo Auto Loader (coluna que não coube no esquema) interrompem o fluxo.
    """
    plano = planejar_conformacao(df.schema, ignorar=(COLUNA_RESGATE,))
    falhas = []
    if COLUNA_RESGATE in df.columns:
        falhas.append((F.col(COLUNA_RESGATE).isNotNull(),
                       F.concat(F.lit(f"{arquivo}: dado fora do esquema inferido: "), F.col(COLUNA_RESGATE))))
    for c in plano:
        if c.conferir_exatidao:
            origem = F.col(f"`{c.origem}`")
            falhas.append((F.abs(origem) > MAIOR_INTEIRO_EXATO_EM_DOUBLE,
                           F.concat(F.lit(f"{arquivo}: {c.origem} sem representação exata em DOUBLE: "),
                                    origem.cast("string"))))
    selecao = [
        (F.lit(None) if c.origem is None else F.col(f"`{c.origem}`")).cast(c.tipo).alias(c.destino)
        for c in plano
    ]
    return (
        df.where(_guarda(falhas))
        .select(
            *selecao,
            F.lit(arquivo).alias("arquivo_origem"),
            F.lit(sha256).alias("sha256"),
            F.current_timestamp().alias("ingerido_em"),
        )
    )


def esquema_bronze_ddl() -> str:
    colunas = {**COLUNAS_BRONZE, **COLUNAS_LINHAGEM}
    return ", ".join(f"`{c}` {t}" for c, t in colunas.items())


# ---------------------------------------------------------------- Silver


def silver_de(bronze: DataFrame, aprovadas: list[tuple[str, str]], cfg: Config) -> DataFrame:
    """Silver: versões aprovadas, janela pelo embarque, tipos normalizados, sem deduplicação.

    DOUBLE destinado a BIGINT com valor não inteiro, NaN ou fora da faixa interrompe a consulta
    (no lote: conferir_inteiros antes de escrever).
    """
    origem = bronze.where(filtro_versoes(aprovadas) & filtro_janela(cfg))
    falhas = []
    for c, t in COLUNAS_SILVER.items():
        if t == "BIGINT" and COLUNAS_BRONZE[c] == "DOUBLE":
            col = F.col(c)
            invalido = col.isNotNull() & (F.isnan(col) | (F.abs(col) >= LIMITE_BIGINT) | ((col % 1) != 0))
            falhas.append((invalido, F.concat(
                F.lit(f"{c}: valor não inteiro; conversão para BIGINT perderia informação: "),
                col.cast("string"), F.lit(" em "), F.col("arquivo_origem"))))
    colunas = [F.col(c).cast(t).alias(c) for c, t in COLUNAS_SILVER.items()] + list(COLUNAS_LINHAGEM)
    return origem.where(_guarda(falhas)).select(*colunas)


# ---------------------------------------------------------------- validação e Gold

_ESQUEMA_ESPERADOS = T.StructType([
    T.StructField("arquivo_origem", T.StringType()),
    T.StructField("sha256", T.StringType()),
    T.StructField("linhas_parquet", T.LongType()),
])


def esperados_df(spark: SparkSession, lotes: list[LoteEsperado]) -> DataFrame:
    return spark.createDataFrame([(l.arquivo, l.sha256, l.linhas_parquet) for l in lotes], _ESQUEMA_ESPERADOS)


def validacao_por_lote(bronze: DataFrame, silver: DataFrame, esperados: DataFrame, cfg: Config) -> DataFrame:
    """Uma linha por lote esperado e por lote presente na Silver, com os números da validação.

    Mesmas regras do lote (batch.publicacao.validar_publicacao): contagem e soma DECIMAL de
    total_amount da Bronze na janela x Silver inteira, contagem da Bronze = num_rows do Parquet
    pousado, uma carga por lote e só versões aprovadas na Silver. Conferimos a janela na própria
    Silver porque trocar só o horário de uma corrida pode preservar tanto a contagem como a soma.
    """
    na_janela = filtro_janela(cfg)
    chave = ["arquivo_origem", "sha256"]
    agg_bronze = bronze.groupBy(*chave).agg(
        F.count(F.lit(1)).alias("linhas_bronze"),
        F.countDistinct("ingerido_em").alias("cargas"),
        F.sum(F.when(na_janela, 1).otherwise(0)).cast("bigint").alias("linhas_bronze_janela"),
        F.sum(F.when(na_janela, F.col("total_amount").cast(SOMA))).alias("soma_bronze_janela"),
    )
    agg_silver = silver.groupBy(*chave).agg(
        F.count(F.lit(1)).alias("linhas_silver"),
        F.count(F.when(na_janela, 1)).alias("linhas_silver_janela"),
        F.sum(F.col("total_amount").cast(SOMA)).alias("soma_silver"),
    )
    previstos = esperados.withColumn("aprovado", F.col("sha256").isNotNull())
    # Lote esperado sem versão aprovada: chave (arquivo, NULL), sem par na Bronze ou na Silver.
    lotes = (
        previstos.join(agg_silver, chave, "full_outer")
        .join(agg_bronze, chave, "left")
        .select(
            "arquivo_origem", "sha256", "aprovado", "linhas_parquet", "linhas_bronze", "cargas",
            "linhas_bronze_janela", "soma_bronze_janela", "linhas_silver", "soma_silver",
            "linhas_silver_janela",
        )
    )
    motivos = F.filter(
        F.array(*[F.when(~F.expr(regra), F.lit(nome)) for nome, regra in REGRAS.items()]),
        lambda m: m.isNotNull(),
    )
    # A contagem auxiliar não faz parte do contrato de validacao_lotes.
    return (lotes.withColumn("motivos", motivos).drop("linhas_silver_janela")
            .withColumn("ok", F.size("motivos") == 0))


def liberacao(validacao: DataFrame) -> DataFrame:
    """Uma linha com liberada = true quando há lotes e todos passam; senão a avaliação falha.

    Agregação global: produz exatamente uma linha mesmo com a entrada vazia.
    """
    resumo = validacao.agg(
        F.count(F.lit(1)).alias("lotes"),
        F.sum(F.when(F.col("ok"), 0).otherwise(1)).alias("reprovados"),
        F.concat_ws("; ", F.sort_array(F.collect_list(F.when(
            ~F.col("ok"),
            F.concat_ws(" ", F.col("arquivo_origem"), F.coalesce(F.col("sha256"), F.lit("(sem versão aprovada)")),
                        F.concat_ws(",", F.col("motivos"))),
        )))).alias("detalhe"),
    )
    passou = F.coalesce((F.col("lotes") > 0) & (F.col("reprovados") == 0), F.lit(False))
    return resumo.select(
        F.when(passou, F.lit(True))
        .otherwise(F.raise_error(F.concat(F.lit("publicação bloqueada pela validação: "), F.col("detalhe"))))
        .cast("boolean").alias("liberada")
    )


def gold_de(silver: DataFrame, liberada: DataFrame) -> DataFrame:
    """Gold: as cinco colunas da Silver, só se a validação liberou (senão a consulta falha).

    A trava entra por UNION ALL, e não por junção com a Silver: uma junção com um lado vazio pode
    ser eliminada pelo otimizador (também em tempo de execução), e a validação reprovada passaria
    sem erro, publicando uma Gold vazia. Numa união os dois ramos são sempre avaliados. Liberada,
    a trava não contribui com linhas.
    """
    trava = liberada.where(~F.col("liberada")).select(
        *[F.lit(None).cast(COLUNAS_SILVER[c]).alias(c) for c in COLUNAS_GOLD]
    )
    return silver.select(*COLUNAS_GOLD).unionByName(trava)


def aprovadas_de(lotes: list[LoteEsperado]) -> list[tuple[str, str]]:
    return [(l.arquivo, l.sha256) for l in lotes if l.sha256]
