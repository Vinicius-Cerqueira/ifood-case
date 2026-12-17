"""Conferência dos critérios de aceite sobre as tabelas publicadas.

Não altera tabelas. Grava um JSON de resultado (--saida) e, se algum critério divergir,
termina com erro depois de gravá-lo (src/conferencia.py), nos dois motores.

Tarefa spark_python_task. Parâmetros:
  --raiz      pasta do repositório no workspace
  --motor     lote (padrão) ou sdp
  --config    configuração relativa à raiz (padrão: config/pipeline.json; config/sdp.json no sdp)
  --saida     arquivo JSON com o resultado completo (opcional, ex.: no Volume)

Lote: lê a Silver e a Gold nas versões do último evento 'publicada' do registro.
SDP: o registro é o log de eventos do pipeline. As materialized views não têm viagem no tempo,
então a conferência lê o conteúdo atual e exige que a última atualização terminada tenha sido
concluída com a Silver, a validação e a Gold concluídas (o equivalente a "versão atual = versão
do último 'publicada'").

Versões: a Bronze guarda também versões substituídas por uma correção aprovada. As comparações
por arquivo (linhas, matriz arquivo x mês, horário) usam só as versões aprovadas no manifesto.
A idempotência compara apenas execuções com o mesmo conjunto de entradas.

Procedência dos valores de REFERENCIA: foram fornecidos de fora do repositório, calculados em
DuckDB sobre os arquivos de origem nas versões de REFERENCIA_VERSOES. A consulta que os produziu
não faz parte do repositório, então este script confere o pipeline contra esses números, mas não
reproduz o cálculo deles. Se o manifesto aprovar outra versão, o critério de versões diverge: as
referências precisam ser recalculadas para a nova versão.
"""

import argparse
import json
import os
import sys
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--raiz", required=True)
parser.add_argument("--motor", choices=["lote", "sdp"], default="lote")
parser.add_argument("--config", default=None)
parser.add_argument("--saida", default=None)
args = parser.parse_args()
args.config = args.config or ("config/sdp.json" if args.motor == "sdp" else "config/pipeline.json")
sys.path.insert(0, os.path.join(args.raiz, "src"))

from identidade import imprimir_identidade  # noqa: E402

identidade = imprimir_identidade(args.raiz)

import pyarrow.parquet as pq  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from batch.config import carregar_config, carregar_manifesto  # noqa: E402
from batch.ingestao import caminho_versao  # noqa: E402
from batch.metricas import passageiros_por_hora, totais_mensais  # noqa: E402
from batch.silver import filtro_versoes, versao_atual  # noqa: E402
from conferencia import (  # noqa: E402
    Conferencia, comparar_histogramas, diferenca_versoes, entradas_do_lote, entradas_do_sdp,
    fora_da_janela, histograma_pyarrow, histograma_spark, par_idempotencia,
)

REFERENCIA = {
    "linhas_arquivos": 16_186_386,
    "linhas_periodo": 16_186_282,
    "marco_no_arquivo_de_abril": 41,
    "periodo_em_arquivo_de_outro_mes": 333,
    "media_totais_mensais": Decimal("90120269.65"),
    "maio_corridas": 3_513_645,
    "maio_consideradas": 3_352_124,
    "maio_cobertura_pct": Decimal("95.40"),
}
REFERENCIA_VERSOES = {
    "yellow_tripdata_2023-01.parquet": "32df6f67578fa86c484a6b5ef23a5281992ff085521082340b0f9e5889e9a572",
    "yellow_tripdata_2023-02.parquet": "4809e6aaac64f05a62d16a25d55713be1537ad64fc261e895eaf2d2120fe750a",
    "yellow_tripdata_2023-03.parquet": "e7d44943111b007bf0e7084863511886e0db29f862f9a96239383a1f86c6c26e",
    "yellow_tripdata_2023-04.parquet": "95c01c53c865e06489179bdecce3a59603697a1557c4d5d183c20ae13a144dc6",
    "yellow_tripdata_2023-05.parquet": "9bd7d1c557bb9d0413619ba296b4828b884852a70bd07f2230b83f080d9a8591",
}
CONTRATO_GOLD = {
    "VendorID": "bigint", "passenger_count": "bigint", "total_amount": "double",
    "tpep_pickup_datetime": "timestamp_ntz", "tpep_dropoff_datetime": "timestamp_ntz",
}
MES_DO_ARQUIVO = F.regexp_extract("arquivo_origem", r"(\d{4}-\d{2})", 1)
MES_EMBARQUE = F.date_format("tpep_pickup_datetime", "yyyy-MM")

spark = SparkSession.builder.getOrCreate()
cfg = carregar_config(os.path.join(args.raiz, args.config))
conferencia = Conferencia(identidade_codigo=identidade, spark_version=spark.version, motor=args.motor)
criterio, detalhe = conferencia.criterio, conferencia.detalhe
TERMINAIS = ("COMPLETED", "FAILED", "CANCELED")


def _curto(nome):
    return (nome or "").replace("`", "").rsplit(".", 1)[-1]


def atualizacoes_sdp():
    """Atualizações do pipeline em ordem, com o último status de cada fluxo, as linhas escritas
    pelos fluxos e as expectativas reportadas (lidas do log de eventos)."""
    estados = spark.sql(f"""
        SELECT origin.update_id AS id, min(timestamp) AS inicio, max(timestamp) AS fim,
               max_by(details:update_progress.state, timestamp) AS estado
        FROM {cfg.publicacoes} WHERE event_type = 'update_progress'
        GROUP BY origin.update_id ORDER BY inicio""").collect()
    por_id = {r["id"]: {"id": r["id"], "inicio": str(r["inicio"]), "fim": r["fim"], "estado": r["estado"],
                        "fluxos": {}, "linhas_saida": {}, "expectativas": []} for r in estados}
    for r in spark.sql(f"""
            SELECT origin.update_id AS id, origin.flow_name AS fluxo,
                   details:flow_progress.status AS status,
                   CAST(details:flow_progress.metrics.num_output_rows AS BIGINT) AS linhas,
                   details:flow_progress.data_quality.expectations AS expectativas
            FROM {cfg.publicacoes} WHERE event_type = 'flow_progress' ORDER BY timestamp""").collect():
        if r["id"] not in por_id:
            continue
        a, fluxo = por_id[r["id"]], _curto(r["fluxo"])
        if r["status"]:  # eventos só de métricas não trazem status
            a["fluxos"][fluxo] = r["status"]
        a["linhas_saida"][fluxo] = a["linhas_saida"].get(fluxo, 0) + (r["linhas"] or 0)
        if r["expectativas"]:
            a["expectativas"] += [dict(e, fluxo=fluxo) for e in json.loads(r["expectativas"])]
    return list(por_id.values())


if args.motor == "lote":
    # -------------------------------------------------------- versões publicadas
    eventos = spark.table(cfg.publicacoes).orderBy("registrado_em").collect()
    detalhe("registro_publicacoes", [
        {"evento": e["evento"], "versao_silver": e["versao_silver"], "versao_gold": e["versao_gold"],
         "registrado_em": str(e["registrado_em"]), "id_execucao": e["id_execucao"]} for e in eventos])
    publicadas = [e for e in eventos if e["evento"] == "publicada"]
    ultima = publicadas[-1]
    silver = spark.sql(f"SELECT * FROM {cfg.silver} VERSION AS OF {ultima['versao_silver']}")
    gold = spark.sql(f"SELECT * FROM {cfg.gold} VERSION AS OF {ultima['versao_gold']}")

    # A versão atual das tabelas deve ser a do último 'publicada': uma escrita fora do pipeline,
    # ou uma Silver reescrita depois de uma validação que falhou, aparece aqui.
    atuais = {"silver": versao_atual(spark, cfg.silver), "gold": versao_atual(spark, cfg.gold)}
    detalhe("versoes_atuais", atuais)
    criterio("versão atual da Silver e da Gold = versões do último 'publicada'",
             {"silver": ultima["versao_silver"], "gold": ultima["versao_gold"]}, atuais)
else:
    # -------------------------------------------------------- atualizações do pipeline
    atualizacoes = atualizacoes_sdp()
    detalhe("registro_atualizacoes", [dict(a, fim=str(a["fim"])) for a in atualizacoes])
    terminadas = [a for a in atualizacoes if a["estado"] in TERMINAIS]
    concluidas = [a for a in terminadas if a["estado"] == "COMPLETED"]
    ultima = terminadas[-1]
    publicacao = [_curto(cfg.silver), "validacao_lotes", _curto(cfg.gold)]
    falhas_expectativas = [e for e in ultima["expectativas"] if e.get("failed_records")]
    criterio("última atualização terminada: concluída, com Silver, validação e Gold concluídas e "
             "nenhuma expectativa reprovada",
             {"estado": "COMPLETED", **{f: "COMPLETED" for f in publicacao}, "expectativas_reprovadas": 0},
             {"estado": ultima["estado"], **{f: ultima["fluxos"].get(f) for f in publicacao},
              "expectativas_reprovadas": len(falhas_expectativas)})
    silver = spark.table(cfg.silver)
    gold = spark.table(cfg.gold)
    validacao = spark.table(cfg.silver.rsplit(".", 1)[0] + ".validacao_lotes")
    detalhe("validacao_lotes", [r.asDict() for r in validacao.orderBy("arquivo_origem", "sha256").collect()])

# ------------------------------------------------------------ versões aprovadas e linhas por arquivo
aprovadas = [(e.arquivo, e.sha256) for e in carregar_manifesto(cfg.manifesto)
             if e.aprovado and e.arquivo in cfg.arquivos_esperados()]
criterio("versões aprovadas no manifesto = versões em que as referências foram calculadas",
         REFERENCIA_VERSOES, dict(aprovadas))
bronze = spark.table(cfg.bronze)
bronze_aprovada = bronze.where(filtro_versoes(aprovadas))
por_lote = {
    (r["arquivo_origem"], r["sha256"]): r
    for r in bronze.groupBy("arquivo_origem", "sha256")
    .agg(F.count(F.lit(1)).alias("linhas"), F.countDistinct("ingerido_em").alias("cargas")).collect()
}
linhas_lote, soma_bronze, soma_parquet = [], 0, 0
for arq, sha in aprovadas:
    num_rows = pq.ParquetFile(caminho_versao(cfg.landing, arq, sha)).metadata.num_rows
    lote = por_lote.get((arq, sha))
    linhas_bronze = lote["linhas"] if lote else 0
    linhas_lote.append({"arquivo": arq, "bronze": linhas_bronze, "num_rows_parquet": num_rows,
                        "cargas": lote["cargas"] if lote else 0, "bate": linhas_bronze == num_rows})
    soma_bronze += linhas_bronze
    soma_parquet += num_rows
detalhe("linhas_por_arquivo", linhas_lote)
detalhe("lotes_na_bronze", sorted(f"{a} {s}" for a, s in por_lote))
criterio("linhas nos cinco arquivos (Bronze)", REFERENCIA["linhas_arquivos"], soma_bronze)
criterio("linhas nos cinco arquivos (num_rows do Parquet)", REFERENCIA["linhas_arquivos"], soma_parquet)
criterio("Bronze = num_rows por arquivo e uma carga por lote", True,
         all(l["bate"] and l["cargas"] == 1 for l in linhas_lote))
criterio("linhas no período (Silver publicada)", REFERENCIA["linhas_periodo"], silver.count())
criterio("linhas no período (Gold publicada)", REFERENCIA["linhas_periodo"], gold.count())
criterio("Silver e Gold publicadas: nenhuma linha fora da janela ou sem embarque", {"silver": 0, "gold": 0},
         {"silver": fora_da_janela(silver, cfg), "gold": fora_da_janela(gold, cfg)})

# ------------------------------------------------------------ matriz arquivo x mês de embarque
matriz = (bronze_aprovada.groupBy(MES_DO_ARQUIVO.alias("arquivo"), MES_EMBARQUE.alias("embarque"))
          .count().orderBy("arquivo", "embarque").collect())
detalhe("matriz_arquivo_x_mes_embarque (Bronze, versões aprovadas, todas as linhas)",
        [{"arquivo": r["arquivo"], "embarque": r["embarque"], "linhas": r["count"]} for r in matriz])
cruzados = silver.where(MES_DO_ARQUIVO != MES_EMBARQUE)
criterio("embarques de março no arquivo de abril", REFERENCIA["marco_no_arquivo_de_abril"],
         cruzados.where((MES_DO_ARQUIVO == "2023-04") & (MES_EMBARQUE == "2023-03")).count())
criterio("embarques do período em arquivo de outro mês", REFERENCIA["periodo_em_arquivo_de_outro_mes"],
         cruzados.count())

# ------------------------------------------------------------ média dos totais mensais
totais = totais_mensais(gold, cfg)
detalhe("totais_mensais", [{"mes": m, "total_amount": str(v)} for m, v in totais.items()])
media = sum(totais.values(), Decimal(0)) / len(totais)
detalhe("media_sem_arredondar", str(media))
criterio("média dos cinco totais mensais (US$, 2 casas)", REFERENCIA["media_totais_mensais"],
         media.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))

# ------------------------------------------------------------ passageiros por hora em maio
horas = [r.asDict() for r in passageiros_por_hora(gold, date(2023, 5, 1), date(2023, 6, 1)).collect()]
detalhe("maio_por_hora", horas)
corridas = sum(h["corridas"] for h in horas)
consideradas = sum(h["consideradas"] for h in horas)
criterio("maio: corridas", REFERENCIA["maio_corridas"], corridas)
criterio("maio: corridas consideradas na média", REFERENCIA["maio_consideradas"], consideradas)
criterio("maio: cobertura (%)", REFERENCIA["maio_cobertura_pct"],
         (Decimal(consideradas) * 100 / Decimal(corridas)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
detalhe("maio_por_arquivo", [
    {"arquivo": r["arquivo"], "linhas": r["count"]}
    for r in silver.where(MES_EMBARQUE == "2023-05").groupBy(MES_DO_ARQUIVO.alias("arquivo")).count()
    .orderBy("arquivo").collect()])

# ------------------------------------------------------------ fuso: Spark x pyarrow por data e hora
# Só as versões aprovadas: com uma correção aprovada, a Bronze tem a versão antiga e a nova do
# mesmo arquivo, e o arquivo pousado da versão aprovada tem só a nova.
fuso_original = spark.conf.get("spark.sql.session.timeZone")
referencias_hora = {arq: histograma_pyarrow(caminho_versao(cfg.landing, arq, sha)) for arq, sha in aprovadas}
spark_por_fuso = {f: histograma_spark(spark, bronze_aprovada, f) for f in ("America/New_York", "UTC")}
comparacao_fuso = comparar_histogramas(referencias_hora, spark_por_fuso)
detalhe("fuso_original_da_sessao", fuso_original)
detalhe("fuso_spark_x_pyarrow (versões aprovadas, todas as linhas, por data e hora)", comparacao_fuso)
criterio("hora de embarque no Spark = pyarrow em todos os arquivos e fusos de sessão", True,
         all(c["baldes_diferentes"] == 0 for c in comparacao_fuso))

# ------------------------------------------------------------ contrato da Gold
tipos = dict(gold.dtypes)
detalhe("gold_tipos", tipos)
criterio("contrato da Gold (cinco colunas e tipos)", CONTRATO_GOLD, tipos)

# ------------------------------------------------------------ idempotência
# Só entre execuções com o mesmo conjunto de entradas: o trecho final de execuções com as
# entradas da última. Uma correção aprovada no meio muda a Silver e a Gold de propósito.
if args.motor == "sdp":
    # Sem viagem no tempo nas materialized views: a Silver e a Gold de cada execução são comparadas
    # com a mesma versão publicada do lote (validacao/comparar_motores.py). Aqui: a Bronze.
    detalhe("idempotencia_entradas", [{"id": a["id"], "inicio": a["inicio"], "fluxos_bronze": sorted(entradas_do_sdp(a) or ())}
                                      for a in concluidas])
    par = par_idempotencia(concluidas, entradas_do_sdp)
    if par:
        primeira, ultima_ok = par
        detalhe("idempotencia_par_comparado", {"primeira": primeira["id"], "ultima": ultima_ok["id"]})
        inseridas = {f: n for f, n in ultima_ok["linhas_saida"].items() if f.startswith("bronze_")}
        detalhe("linhas_escritas_pelos_fluxos_da_bronze_na_ultima_atualizacao", inseridas)
        criterio("idempotência: fluxos da Bronze sem linhas na última atualização", 0, sum(inseridas.values()))
        try:
            historico = [
                {"versao": h["version"], "quando": h["timestamp"], "operacao": h["operation"],
                 "linhas_escritas": int((h["operationMetrics"] or {}).get("numOutputRows") or 0)}
                for h in spark.sql(f"DESCRIBE HISTORY {cfg.bronze}").collect()]
            detalhe("bronze_historico", [dict(h, quando=str(h["quando"])) for h in historico])
            versao_antes = max(h["versao"] for h in historico if h["quando"] <= primeira["fim"])
            escritas_depois = [h for h in historico if h["quando"] > primeira["fim"] and h["linhas_escritas"]]
            linhas_antes = spark.sql(f"SELECT count(*) FROM {cfg.bronze} VERSION AS OF {versao_antes}").first()[0]
            detalhe("bronze_versao_ao_fim_da_primeira_atualizacao", versao_antes)
            criterio("idempotência: Bronze sem linhas novas", linhas_antes, bronze.count())
            criterio("idempotência: Bronze sem escrita de linhas depois da primeira atualização", 0,
                     len(escritas_depois))
        except Exception as erro:  # histórico de streaming table indisponível: registrado, não inventado
            detalhe("bronze_historico", f"não disponível: {str(erro)[:300]}")
    else:
        detalhe("idempotencia_par_comparado", "não aplicável: menos de duas atualizações concluídas "
                                              "seguidas com as mesmas entradas da última")
else:
    entradas = entradas_do_lote(eventos)
    detalhe("idempotencia_entradas", [
        {"id_execucao": p["id_execucao"], "registrado_em": str(p["registrado_em"]),
         "lotes": None if entradas.get(p["id_execucao"]) is None
         else sorted(f"{a} {s}" for a, s in entradas[p["id_execucao"]])} for p in publicadas])
    par = par_idempotencia(publicadas, lambda p: entradas.get(p["id_execucao"]))
    if par:
        p1, p2 = par
        detalhe("idempotencia_par_comparado", {"primeira": p1["id_execucao"], "ultima": p2["id_execucao"]})
        historico = spark.sql(f"DESCRIBE HISTORY {cfg.bronze}").select("version", "timestamp", "operation").collect()
        detalhe("bronze_historico", [{"versao": h["version"], "quando": str(h["timestamp"]), "operacao": h["operation"]}
                                     for h in historico])
        escritas_depois = [h for h in historico
                           if h["operation"] in ("WRITE", "MERGE", "UPDATE", "DELETE", "STREAMING UPDATE")
                           and h["timestamp"] > p1["registrado_em"]]
        versao_antes = max(h["version"] for h in historico if h["timestamp"] <= p1["registrado_em"])
        linhas_antes = spark.sql(f"SELECT count(*) FROM {cfg.bronze} VERSION AS OF {versao_antes}").first()[0]
        detalhe("bronze_versao_na_primeira_publicacao", versao_antes)
        criterio("idempotência: Bronze sem linhas novas", linhas_antes, bronze.count())
        criterio("idempotência: Bronze sem escritas depois da primeira publicação", 0, len(escritas_depois))
        criterio("idempotência: Silver EXCEPT ALL (1->2, 2->1)", (0, 0),
                 diferenca_versoes(spark, cfg.silver, p1["versao_silver"], p2["versao_silver"]))
        criterio("idempotência: Gold EXCEPT ALL (1->2, 2->1)", (0, 0),
                 diferenca_versoes(spark, cfg.gold, p1["versao_gold"], p2["versao_gold"]))
    else:
        detalhe("idempotencia_par_comparado", "não aplicável: menos de duas publicações seguidas "
                                              "com as mesmas entradas da última")

# ------------------------------------------------------------ saída: grava e depois falha se divergiu
conferencia.finalizar(args.saida)
