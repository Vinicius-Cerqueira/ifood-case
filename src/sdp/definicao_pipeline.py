"""Definição do pipeline declarativo (Lakeflow Spark Declarative Pipelines).

Chaves de `configuration` do pipeline (databricks.yml):
  ifood.raiz    pasta do repositório no workspace (para importar src/)
  ifood.config  configuração JSON, no mesmo formato de config/pipeline.json

Grafo (tabelas no schema do pipeline):
  landing: versões aprovadas, pousadas pela tarefa anterior do job (src/sdp/pouso.py)
    └─ um fluxo Auto Loader por versão pousada ──► bronze_corridas (streaming table)
  bronze_corridas ──► silver_corridas (materialized view)
  bronze_corridas + silver_corridas ──► validacao_lotes (materialized view; expectativas que falham)
  bronze_corridas + silver_corridas ──► gold_corridas (materialized view)

Por que a Gold refaz a validação na própria consulta: numa atualização disparada, a falha de uma
expectativa desfaz só o fluxo daquela tabela, e quem lê uma tabela de validação não espera pelo
resultado dela. Se a Gold apenas lesse validacao_lotes, poderia ler o conteúdo anterior (aprovado)
dessa tabela e publicar uma Silver reprovada. Com a validação dentro da consulta da Gold, um lote
reprovado faz a própria atualização da Gold falhar, e ela mantém o conteúdo anterior.
validacao_lotes existe para expor os números por lote e marcar a atualização como falha.
"""

import os
import sys

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
_RAIZ = spark.conf.get("ifood.raiz")
if os.path.join(_RAIZ, "src") not in sys.path:
    sys.path.insert(0, os.path.join(_RAIZ, "src"))

from batch.config import carregar_config, carregar_manifesto  # noqa: E402
from sdp import transformacoes as tr  # noqa: E402

CFG = carregar_config(spark.conf.get("ifood.config"), raiz=_RAIZ)
LOTES = tr.lotes_esperados(CFG, carregar_manifesto(CFG.manifesto))
APROVADAS = tr.aprovadas_de(LOTES)
POUSADAS = tr.versoes_pousadas(CFG)
# Nomes vindos da configuração (sem catálogo e schema: o pipeline publica no schema dele).
BRONZE, SILVER, GOLD = (t.rsplit(".", 1)[-1] for t in (CFG.bronze, CFG.silver, CFG.gold))
# Colunas TIMESTAMP_NTZ: numa tabela do pipeline o recurso Delta precisa ser habilitado na criação
# (sem isso a atualização falha com DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT).
NTZ = {"delta.feature.timestampNtz": "supported"}

# ---------------------------------------------------------------- Bronze

dp.create_streaming_table(
    name=BRONZE,
    comment="Versões aprovadas, conformadas sem perda; só inserção (um fluxo Auto Loader por versão).",
    schema=tr.esquema_bronze_ddl(),
    # appendOnly recusa DELETE/UPDATE e o truncamento de uma atualização completa;
    # reset.allowed = false faz a atualização completa preservar a Bronze e os checkpoints.
    table_properties={"delta.appendOnly": "true", "pipelines.reset.allowed": "false", **NTZ},
)


def _registrar_fluxo(lote: tr.LoteEsperado) -> None:
    @dp.append_flow(target=BRONZE, name=tr.nome_fluxo(lote))
    def _fluxo():
        leitura = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("pathGlobFilter", lote.arquivo)
            .load(lote.diretorio)
        )
        return tr.conformar_fluxo(leitura, lote.arquivo, lote.sha256)


# O Auto Loader só enxerga diretórios de versões pousadas, e o pouso só grava versão que conferiu
# com o hash aprovado. O fluxo de uma versão substituída continua no grafo, sem arquivo novo: o
# checkpoint dele impede reler a versão se ela voltar a ser aprovada (no lote: reenvio idêntico
# não insere). Versão aprovada sem arquivo pousado não tem fluxo; a validação a acusa como ausente.
for _versao in POUSADAS:
    _registrar_fluxo(_versao)

# ---------------------------------------------------------------- Silver, validação, Gold


@dp.materialized_view(
    name=SILVER,
    comment="Reconstrução das versões aprovadas; janela pelo embarque; tipos normalizados; sem deduplicação.",
    table_properties=NTZ,
)
def silver_corridas():
    return tr.silver_de(spark.read.table(BRONZE), APROVADAS, CFG)


def _validacao():
    return tr.validacao_por_lote(
        spark.read.table(BRONZE), spark.read.table(SILVER), tr.esperados_df(spark, LOTES), CFG,
    )


@dp.materialized_view(
    name="validacao_lotes",
    comment="Números da validação por lote (arquivo_origem, sha256); expectativas que falham a atualização.",
)
@dp.expect_all_or_fail({nome: f"NOT array_contains(motivos, '{nome}')" for nome in tr.REGRAS})
def validacao_lotes():
    return _validacao()


@dp.materialized_view(
    name=GOLD,
    comment="Camada de consumo: cinco colunas; só é atualizada quando todos os lotes passam na validação.",
    table_properties=NTZ,
)
def gold_corridas():
    return tr.gold_de(spark.read.table(SILVER), tr.liberacao(_validacao()))
