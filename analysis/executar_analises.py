"""Respostas às perguntas do case: executa analysis/respostas.sql e imprime o resultado em Markdown.

Tarefa spark_python_task do job `analises`. Parâmetros:
  --raiz       pasta do repositório no workspace
  --config     configuração do lote, relativa à raiz (padrão: config/pipeline.json)
  --execucao   identificador da execução, só para o cabeçalho (opcional)

Só leitura: não altera tabelas nem grava arquivos. A saída fica no log da tarefa; a cópia
versionada está em analysis/saida/respostas.md.

Lê a Gold do lote na versão do último evento 'publicada' do registro (VERSION AS OF), não a
versão mais recente. Confere os números do SQL com as funções de src/batch/metricas.py, as mesmas
do aceite; uma diferença faz a tarefa falhar depois de imprimir a saída.
"""

import argparse
import os
import re
import sys
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_UP, Decimal

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--raiz", required=True)
parser.add_argument("--config", default="config/pipeline.json")
parser.add_argument("--execucao", default="")
args = parser.parse_args()
sys.path.insert(0, os.path.join(args.raiz, "src"))

from identidade import imprimir_identidade  # noqa: E402

identidade = imprimir_identidade(args.raiz)

from pyspark.sql import SparkSession  # noqa: E402

from batch.config import carregar_config  # noqa: E402
from batch.metricas import passageiros_por_hora, totais_mensais  # noqa: E402
from batch.silver import versao_atual  # noqa: E402

MAIO = (date(2023, 5, 1), date(2023, 6, 1))


def consultas(caminho: str) -> dict[str, str]:
    """Blocos '-- nome: <nome>' do arquivo SQL, na ordem do arquivo."""
    with open(caminho, encoding="utf-8") as fh:
        partes = re.split(r"^-- nome: (\w+)[ \t]*$", fh.read(), flags=re.M)
    return {nome: corpo.strip().rstrip(";") for nome, corpo in zip(partes[1::2], partes[2::2])}


def inteiro(n) -> str:
    return f"{int(n):,}".replace(",", ".")


def decimal_br(valor, casas: int = 2) -> str:
    texto = f"{Decimal(valor):,.{casas}f}"
    return texto.replace(",", "_").replace(".", ",").replace("_", ".")


def meio_para_cima(valor: Decimal, casas: int = 2) -> Decimal:
    return valor.quantize(Decimal(1).scaleb(-casas), rounding=ROUND_HALF_UP)


def percentual(parte: int, todo: int) -> str:
    return decimal_br(meio_para_cima(Decimal(parte) * 100 / Decimal(todo))) + "%"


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

# ------------------------------------------------------------ conferência com src/batch/metricas.py
totais_sql = {x["mes"]: x["total_amount"] for x in r["m1_totais_mensais"]}
totais_codigo = totais_mensais(gold, cfg)
horas_sql = {x["hora"]: x for x in r["m2_por_hora"]}
horas_codigo = {x["hora"]: x.asDict() for x in passageiros_por_hora(gold, *MAIO).collect()}
conferencias = {
    "totais mensais: SQL = batch.metricas.totais_mensais": totais_sql == totais_codigo,
    "média dos totais: SQL = soma dos totais / meses":
        r["m1_media"][0]["media"] == sum(totais_codigo.values(), Decimal(0)) / len(totais_codigo),
    "maio por hora: SQL = batch.metricas.passageiros_por_hora (contagens iguais, médias e cobertura "
    "com diferença < 1e-12)": set(horas_sql) == set(horas_codigo) and all(
        all(horas_sql[h][c] == horas_codigo[h][c] for c in ("corridas", "nulos", "zeros", "consideradas"))
        and abs(horas_sql[h]["media_passageiros"] - horas_codigo[h]["media_passageiros"]) < 1e-12
        and abs(horas_sql[h]["cobertura"] - horas_codigo[h]["cobertura"]) < 1e-12
        for h in horas_codigo),
}

# ------------------------------------------------------------ Markdown
m1, media, maio = r["m1_totais_mensais"], r["m1_media"][0], r["m2_maio"][0]
distribuicao = r["m2_distribuicao"]
sete_ou_mais = [x for x in distribuicao if x["passenger_count"] is not None and x["passenger_count"] >= 7]
gerado_em = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

md = [
    "# Respostas: corridas Yellow Taxi NYC, janeiro a maio de 2023",
    "",
    "Saída do job `analises` (`analysis/executar_analises.py` com `analysis/respostas.sql`).",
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
    "## 1. Média de `total_amount` recebido por mês",
    "",
    f"**Resposta: US$ {decimal_br(meio_para_cima(media['media']))} por mês** "
    f"(média dos {media['meses']} totais mensais; valor exato {decimal_br(media['media'], 3)}).",
    "",
    "Premissas: cada corrida conta no mês de embarque, não no mês do arquivo; a soma é em "
    "`DECIMAL(38,6)`; valores negativos e altos ficam: são valores registrados na origem, e "
    "excluí-los exigiria uma regra de negócio que o case não define.",
    "",
    "| Mês de embarque | Corridas | Total (US$) | Corridas com total negativo | Soma dos negativos (US$) | Maior total (US$) |",
    "|---|---:|---:|---:|---:|---:|",
]
for x in m1:
    md.append(f"| {x['mes']} | {inteiro(x['corridas'])} | {decimal_br(x['total_amount'])} | "
              f"{inteiro(x['corridas_negativas'])} | {decimal_br(x['soma_negativas'])} | "
              f"{decimal_br(x['maior_total'])} |")
md += [
    f"| **Soma** | {inteiro(sum(x['corridas'] for x in m1))} | {decimal_br(media['soma'])} | "
    f"{inteiro(sum(x['corridas_negativas'] for x in m1))} | "
    f"{decimal_br(sum((x['soma_negativas'] for x in m1), Decimal(0)))} | |",
    f"| **Média dos {media['meses']} meses** | | {decimal_br(media['media'], 3)} | | | |",
    "",
    "## 2. Média de passageiros por hora do dia, maio de 2023",
    "",
    f"**Resposta:** a média por hora está na tabela. No mês, {decimal_br(maio['media_passageiros'], 4)} "
    "passageiro por corrida (média ponderada pelas corridas consideradas).",
    "",
    "Premissas: média por corrida, por hora de embarque; `passenger_count` zero ou nulo fica fora da "
    "média e entra na cobertura; valores de 7 a 9 ficam; todas as corridas com embarque em maio, "
    "de qualquer arquivo.",
    "",
    "| Hora | Corridas | Nulos | Zeros | Consideradas | Cobertura | Passageiros | Média |",
    "|---:|---:|---:|---:|---:|---:|---:|---:|",
]
for x in r["m2_por_hora"]:
    md.append(f"| {x['hora']:02d} | {inteiro(x['corridas'])} | {inteiro(x['nulos'])} | {inteiro(x['zeros'])} | "
              f"{inteiro(x['consideradas'])} | {percentual(x['consideradas'], x['corridas'])} | "
              f"{inteiro(x['passageiros'])} | {decimal_br(x['media_passageiros'], 4)} |")
md += [
    f"| **Maio** | {inteiro(maio['corridas'])} | {inteiro(maio['nulos'])} | {inteiro(maio['zeros'])} | "
    f"{inteiro(maio['consideradas'])} | {percentual(maio['consideradas'], maio['corridas'])} | "
    f"{inteiro(maio['passageiros'])} | {decimal_br(maio['media_passageiros'], 4)} |",
    "",
    "Distribuição de `passenger_count` em maio (todas as corridas):",
    "",
    "| passenger_count | Corridas |",
    "|---:|---:|",
]
for x in distribuicao:
    valor = "nulo" if x["passenger_count"] is None else str(x["passenger_count"])
    md.append(f"| {valor} | {inteiro(x['corridas'])} |")
por_valor = ", ".join(f"{x['passenger_count']}: {inteiro(x['corridas'])}" for x in sete_ou_mais)
md += [
    "",
    f"Efeito da regra \"7 a 9 ficam\": {inteiro(sum(x['corridas'] for x in sete_ou_mais))} corridas com "
    f"7 ou mais passageiros em maio ({por_valor or 'nenhuma'}). A média do mês é "
    f"{decimal_br(maio['media_passageiros'], 6)} com elas e seria "
    f"{decimal_br(maio['media_so_1_a_6'], 6)} só com 1 a 6 passageiros (diferença de "
    f"{decimal_br(Decimal(maio['media_passageiros']) - Decimal(maio['media_so_1_a_6']), 6)}).",
    "",
    "## Conferência interna",
    "",
]
md += [f"- [{'OK' if ok else 'DIVERGE'}] {nome}" for nome, ok in conferencias.items()]
md += [
    "",
    "As âncoras externas (média dos totais, corridas, consideradas e cobertura de maio) são "
    "conferidas pelo job `conferencia_aceite` (`validacao/conferir_aceite.py`).",
]

print("----- início de respostas.md -----")
print("\n".join(md))
print("----- fim de respostas.md -----")
if not all(conferencias.values()):
    raise SystemExit("o SQL diverge de src/batch/metricas.py: ver 'Conferência interna'")
