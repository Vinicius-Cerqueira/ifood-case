"""Respostas às perguntas do case: executa analysis/respostas.sql e imprime o resultado em Markdown.

Tarefa spark_python_task do job `analises`. Parâmetros:
  --raiz       pasta do repositório no workspace
  --config     configuração do lote, relativa à raiz (padrão: config/pipeline.json)
  --execucao   identificador da execução, só para o cabeçalho (opcional)

Só leitura: não altera tabelas nem grava arquivos. A saída fica no log da tarefa; a cópia
versionada está em analysis/saida/respostas.md.

Lê a Gold do lote na versão do último evento 'publicada' do registro (VERSION AS OF), não a
versão mais recente. Confere os números do SQL com as funções de src/batch/metricas.py, as mesmas
do aceite, e com a API de DataFrame; uma diferença faz a tarefa falhar depois de imprimir a saída.
A formatação e as conferências ficam em analysis/relatorio.py.
"""

import argparse
import os
import sys
from datetime import date, datetime, timezone

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--raiz", required=True)
parser.add_argument("--config", default="config/pipeline.json")
parser.add_argument("--execucao", default="")
args = parser.parse_args()
sys.path.insert(0, os.path.join(args.raiz, "src"))
sys.path.insert(0, os.path.join(args.raiz, "analysis"))

from identidade import imprimir_identidade  # noqa: E402

identidade = imprimir_identidade(args.raiz)

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from batch.config import carregar_config  # noqa: E402
from batch.metricas import passageiros_por_hora, totais_mensais  # noqa: E402
from batch.silver import filtro_janela, versao_atual  # noqa: E402
from relatorio import conferir, consultas, montar  # noqa: E402

MAIO = (date(2023, 5, 1), date(2023, 6, 1))

spark = SparkSession.builder.getOrCreate()
cfg = carregar_config(os.path.join(args.raiz, args.config))

# ------------------------------------------------------------ versão publicada da Gold
publicadas = (spark.table(cfg.publicacoes).where("evento = 'publicada'")
              .orderBy("registrado_em").collect())
if not publicadas:
    raise SystemExit("nenhum evento 'publicada' no registro: não há Gold publicada para analisar")
ultima = publicadas[-1]
versao_gold = int(ultima["versao_gold"])
fonte = f"{cfg.gold} VERSION AS OF {versao_gold}"
versao_corrente = versao_atual(spark, cfg.gold)
gold = spark.sql(f"SELECT * FROM {fonte}")
tipo_embarque = dict(gold.dtypes)["tpep_pickup_datetime"]

sql = consultas(os.path.join(args.raiz, "analysis", "respostas.sql"))
r = {nome: [linha.asDict() for linha in spark.sql(texto.replace("{gold}", fonte)).collect()]
     for nome, texto in sql.items()}

# ------------------------------------------------------------ conferência com o código
embarque = F.col("tpep_pickup_datetime")
em_maio = ((embarque >= F.lit(f"{MAIO[0]} 00:00:00").cast("timestamp_ntz"))
           & (embarque < F.lit(f"{MAIO[1]} 00:00:00").cast("timestamp_ntz")))
conferencias = conferir(
    r,
    totais_codigo=totais_mensais(gold, cfg),
    horas_codigo={x["hora"]: x.asDict() for x in passageiros_por_hora(gold, *MAIO).collect()},
    corridas_periodo=gold.where(filtro_janela(cfg)).count(),
    media_zeros_como_zero_codigo=gold.where(em_maio).agg(F.avg("passenger_count")).first()[0],
)

# ------------------------------------------------------------ Markdown
gerado_em = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
md = [
    "# Respostas: corridas Yellow Taxi NYC, janeiro a maio de 2023",
    "",
    "Saída do job `analises` (`analysis/executar_analises.py` com `analysis/respostas.sql` e "
    "`analysis/relatorio.py`).",
    "",
    f"- **Fonte:** `{fonte}`, a versão do último evento `publicada` do registro (registrado em "
    f"{ultima['registrado_em']:%Y-%m-%d %H:%M:%S}, fuso da sessão {spark.conf.get('spark.sql.session.timeZone')}).",
    f"- **Versão atual da Gold:** {versao_corrente} "
    f"({'igual à publicada' if versao_corrente == versao_gold else 'DIFERENTE da publicada'}).",
    f"- **Código:** identidade sha256 `{identidade['sha256']}` ({identidade['arquivos']} arquivos); "
    f"Spark {spark.version}.",
    f"- **Execução:** {args.execucao or 'sem identificador'}, gerada em {gerado_em}.",
    f"- **Tempo:** `tpep_pickup_datetime` é `{tipo_embarque}`, o relógio local gravado na origem; "
    "mês e hora de embarque não dependem do fuso da sessão.",
    "- **Frota:** só Yellow, o único tipo carregado.",
    "",
] + montar(r, conferencias)

print("----- início de respostas.md -----")
print("\n".join(md))
print("----- fim de respostas.md -----")
if not all(conferencias.values()):
    raise SystemExit("o SQL diverge do cálculo pelo código: ver 'Conferência interna'")
