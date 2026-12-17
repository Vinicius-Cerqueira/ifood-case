"""Conferência dos critérios de aceite sobre as tabelas publicadas (somente leitura).

Tarefa spark_python_task. Parâmetros:
  --raiz      pasta do repositório no workspace
  --config    configuração relativa à raiz (padrão: config/pipeline.json)
  --saida     arquivo JSON com o resultado completo (opcional, ex.: no Volume)

Lê a Silver e a Gold nas versões do último evento 'publicada' do registro. Nenhuma tabela
é alterada.

Procedência dos valores de REFERENCIA: foram fornecidos de fora do repositório, calculados em
DuckDB sobre os arquivos de origem. A consulta que os produziu não faz parte do repositório,
então este script confere o pipeline contra esses números, mas não reproduz o cálculo deles.
"""

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--raiz", required=True)
parser.add_argument("--config", default="config/pipeline.json")
parser.add_argument("--saida", default=None)
args = parser.parse_args()
sys.path.insert(0, os.path.join(args.raiz, "src"))

import numpy as np  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from batch.config import carregar_config, carregar_manifesto  # noqa: E402
from batch.ingestao import caminho_versao  # noqa: E402
from batch.metricas import passageiros_por_hora, totais_mensais  # noqa: E402
from batch.silver import versao_atual  # noqa: E402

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
CONTRATO_GOLD = {
    "VendorID": "bigint", "passenger_count": "bigint", "total_amount": "double",
    "tpep_pickup_datetime": "timestamp_ntz", "tpep_dropoff_datetime": "timestamp_ntz",
}
MES_DO_ARQUIVO = F.regexp_extract("arquivo_origem", r"(\d{4}-\d{2})", 1)
MES_EMBARQUE = F.date_format("tpep_pickup_datetime", "yyyy-MM")

spark = SparkSession.builder.getOrCreate()
cfg = carregar_config(os.path.join(args.raiz, args.config))
resultado = {"spark_version": spark.version, "criterios": [], "detalhes": {}}


def criterio(nome, referencia, observado, bate=None):
    bate = (referencia == observado) if bate is None else bate
    item = {"criterio": nome, "referencia": str(referencia), "observado": str(observado), "bate": bool(bate)}
    resultado["criterios"].append(item)
    print(f"[{'OK' if bate else 'DIVERGE'}] {nome}: referência {referencia} | observado {observado}")


def detalhe(nome, valor):
    resultado["detalhes"][nome] = valor
    print(f"--- {nome}")
    if isinstance(valor, list):
        for linha in valor:
            print("   ", linha)
    else:
        print("   ", valor)


# ------------------------------------------------------------ versões publicadas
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

# ------------------------------------------------------------ linhas por arquivo
aprovadas = [(e.arquivo, e.sha256) for e in carregar_manifesto(cfg.manifesto)
             if e.aprovado and e.arquivo in cfg.arquivos_esperados()]
bronze = spark.table(cfg.bronze)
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

# ------------------------------------------------------------ matriz arquivo x mês de embarque
matriz = (bronze.groupBy(MES_DO_ARQUIVO.alias("arquivo"), MES_EMBARQUE.alias("embarque"))
          .count().orderBy("arquivo", "embarque").collect())
detalhe("matriz_arquivo_x_mes_embarque (Bronze, todas as linhas)",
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
def histograma_pyarrow(caminho):
    """Contagem por 'AAAA-MM-DD HH' do relógio gravado no Parquet, sem conversão de fuso."""
    coluna = pq.read_table(caminho, columns=["tpep_pickup_datetime"]).column(0)
    assert coluna.type.tz is None, f"timestamp com fuso em {caminho}"
    por_hora = {"s": 3_600, "ms": 3_600_000, "us": 3_600_000_000, "ns": 3_600_000_000_000}[coluna.type.unit]
    valores = coluna.cast("int64").to_numpy(zero_copy_only=False)
    baldes, contagens = np.unique(np.floor_divide(valores, por_hora), return_counts=True)
    epoca = datetime(1970, 1, 1)
    return {(epoca + timedelta(hours=int(b))).strftime("%Y-%m-%d %H"): int(c) for b, c in zip(baldes, contagens)}


def histograma_spark(fuso):
    spark.conf.set("spark.sql.session.timeZone", fuso)
    linhas = (bronze.groupBy("arquivo_origem", F.date_format("tpep_pickup_datetime", "yyyy-MM-dd HH").alias("h"))
              .count().collect())
    por_arquivo = {}
    for r in linhas:
        por_arquivo.setdefault(r["arquivo_origem"], {})[r["h"]] = r["count"]
    return por_arquivo


fuso_original = spark.conf.get("spark.sql.session.timeZone")
spark_por_fuso = {f: histograma_spark(f) for f in ("America/New_York", "UTC")}
spark.conf.set("spark.sql.session.timeZone", fuso_original)
comparacao_fuso = []
for arq, sha in aprovadas:
    referencia = histograma_pyarrow(caminho_versao(cfg.landing, arq, sha))
    for fuso, hist in spark_por_fuso.items():
        observado = hist.get(arq, {})
        diferentes = sorted(k for k in set(referencia) | set(observado) if referencia.get(k) != observado.get(k))
        comparacao_fuso.append({"arquivo": arq, "fuso_sessao": fuso, "baldes_data_hora": len(referencia),
                                "linhas": sum(referencia.values()), "baldes_diferentes": len(diferentes),
                                "exemplos_diferentes": diferentes[:5]})
detalhe("fuso_original_da_sessao", fuso_original)
detalhe("fuso_spark_x_pyarrow (todas as linhas, por data e hora)", comparacao_fuso)
criterio("hora de embarque no Spark = pyarrow em todos os arquivos e fusos de sessão", True,
         all(c["baldes_diferentes"] == 0 for c in comparacao_fuso))

# ------------------------------------------------------------ contrato da Gold
tipos = dict(gold.dtypes)
detalhe("gold_tipos", tipos)
criterio("contrato da Gold (cinco colunas e tipos)", CONTRATO_GOLD, tipos)

# ------------------------------------------------------------ idempotência
if len(publicadas) >= 2:
    p1, p2 = publicadas[0], publicadas[-1]

    def diferenca(tabela, v1, v2):
        a = spark.sql(f"SELECT * FROM {tabela} VERSION AS OF {v1}")
        b = spark.sql(f"SELECT * FROM {tabela} VERSION AS OF {v2}")
        return a.exceptAll(b).count(), b.exceptAll(a).count()

    historico = spark.sql(f"DESCRIBE HISTORY {cfg.bronze}").select("version", "timestamp", "operation").collect()
    detalhe("bronze_historico", [{"versao": h["version"], "quando": str(h["timestamp"]), "operacao": h["operation"]}
                                 for h in historico])
    escritas_depois = [h for h in historico if h["operation"] in ("WRITE", "MERGE", "UPDATE", "DELETE", "STREAMING UPDATE")
                       and h["timestamp"] > p1["registrado_em"]]
    versao_antes = max(h["version"] for h in historico if h["timestamp"] <= p1["registrado_em"])
    linhas_antes = spark.sql(f"SELECT count(*) FROM {cfg.bronze} VERSION AS OF {versao_antes}").first()[0]
    detalhe("bronze_versao_na_primeira_publicacao", versao_antes)
    criterio("idempotência: Bronze sem linhas novas", linhas_antes, bronze.count())
    criterio("idempotência: Bronze sem escritas depois da primeira publicação", 0, len(escritas_depois))
    criterio("idempotência: Silver EXCEPT ALL (1->2, 2->1)", (0, 0),
             diferenca(cfg.silver, p1["versao_silver"], p2["versao_silver"]))
    criterio("idempotência: Gold EXCEPT ALL (1->2, 2->1)", (0, 0),
             diferenca(cfg.gold, p1["versao_gold"], p2["versao_gold"]))
else:
    print("idempotência: uma única publicação registrada; comparação não aplicável")

# ------------------------------------------------------------ saída
divergentes = [c["criterio"] for c in resultado["criterios"] if not c["bate"]]
resultado["divergentes"] = divergentes
print(f"critérios: {len(resultado['criterios'])}; divergentes: {len(divergentes)}")
if args.saida:
    os.makedirs(os.path.dirname(args.saida), exist_ok=True)
    with open(args.saida, "w", encoding="utf-8") as fh:
        json.dump(resultado, fh, ensure_ascii=False, indent=2, default=str)
    print(f"resultado gravado em {args.saida}")
