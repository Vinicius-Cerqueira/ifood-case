"""Comparação linha a linha entre a versão em lote e a versão SDP.

Não altera tabelas; grava um JSON de resultado (--saida).

Tarefa spark_python_task. Parâmetros:
  --raiz         pasta do repositório no workspace
  --config-lote  configuração do lote, relativa à raiz (padrão: config/pipeline.json)
  --config-sdp   configuração do SDP, relativa à raiz (padrão: config/sdp.json)
  --saida        arquivo JSON com o resultado (opcional, ex.: no Volume)

Para cada tabela: tipos iguais (nome, tipo e ordem das colunas) e EXCEPT ALL nos dois sentidos,
que compara multiconjuntos (linhas repetidas contam). O lado do lote é lido nas versões do último
evento 'publicada' do registro; o lado SDP é o conteúdo atual das tabelas do pipeline.

Coluna técnica excluída: ingerido_em (Bronze e Silver), o instante da carga, que difere entre
os motores por construção. arquivo_origem e sha256 entram na comparação. A Gold não tem colunas
técnicas. Termina com erro se alguma tabela divergir, depois de gravar a saída.
"""

import argparse
import json
import os
import sys

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--raiz", required=True)
parser.add_argument("--config-lote", default="config/pipeline.json")
parser.add_argument("--config-sdp", default="config/sdp.json")
parser.add_argument("--saida", default=None)
args = parser.parse_args()
sys.path.insert(0, os.path.join(args.raiz, "src"))

from identidade import imprimir_identidade  # noqa: E402

identidade = imprimir_identidade(args.raiz)

from pyspark.sql import SparkSession  # noqa: E402

from batch.config import carregar_config  # noqa: E402

TECNICAS = {"bronze": ["ingerido_em"], "silver": ["ingerido_em"], "gold": []}

spark = SparkSession.builder.getOrCreate()
lote = carregar_config(os.path.join(args.raiz, args.config_lote))
sdp = carregar_config(os.path.join(args.raiz, args.config_sdp))

publicadas = (spark.table(lote.publicacoes).where("evento = 'publicada'")
              .orderBy("registrado_em").collect())
ultima = publicadas[-1]
lado_lote = {
    "bronze": (lote.bronze, spark.table(lote.bronze)),
    "silver": (f"{lote.silver} VERSION AS OF {ultima['versao_silver']}",
               spark.sql(f"SELECT * FROM {lote.silver} VERSION AS OF {ultima['versao_silver']}")),
    "gold": (f"{lote.gold} VERSION AS OF {ultima['versao_gold']}",
             spark.sql(f"SELECT * FROM {lote.gold} VERSION AS OF {ultima['versao_gold']}")),
}
lado_sdp = {"bronze": sdp.bronze, "silver": sdp.silver, "gold": sdp.gold}

resultado = {"identidade_codigo": identidade, "spark_version": spark.version, "publicacao_lote": {
    "registrado_em": str(ultima["registrado_em"]), "versao_silver": ultima["versao_silver"],
    "versao_gold": ultima["versao_gold"], "id_execucao": ultima["id_execucao"]}, "tabelas": []}

for camada in ("silver", "gold", "bronze"):
    origem_lote, df_lote = lado_lote[camada]
    df_sdp = spark.table(lado_sdp[camada])
    excluidas = TECNICAS[camada]
    a, b = df_sdp.drop(*excluidas), df_lote.drop(*excluidas)
    so_sdp, so_lote = a.exceptAll(b), b.exceptAll(a)
    item = {
        "camada": camada,
        "sdp": lado_sdp[camada],
        "lote": origem_lote,
        "colunas_excluidas": excluidas,
        "tipos_iguais": a.dtypes == b.dtypes,
        "linhas_sdp": a.count(),
        "linhas_lote": b.count(),
        "sdp_except_all_lote": so_sdp.count(),
        "lote_except_all_sdp": so_lote.count(),
    }
    if not item["tipos_iguais"]:
        item["tipos_sdp"], item["tipos_lote"] = a.dtypes, b.dtypes
    item["exemplos_so_sdp"] = [str(r) for r in so_sdp.limit(5).collect()] if item["sdp_except_all_lote"] else []
    item["exemplos_so_lote"] = [str(r) for r in so_lote.limit(5).collect()] if item["lote_except_all_sdp"] else []
    item["igual"] = item["tipos_iguais"] and item["sdp_except_all_lote"] == 0 and item["lote_except_all_sdp"] == 0
    resultado["tabelas"].append(item)
    print(f"[{'IGUAL' if item['igual'] else 'DIVERGE'}] {camada}: SDP {item['linhas_sdp']} linhas, "
          f"lote {item['linhas_lote']} linhas; SDP EXCEPT ALL lote = {item['sdp_except_all_lote']}; "
          f"lote EXCEPT ALL SDP = {item['lote_except_all_sdp']}; tipos iguais = {item['tipos_iguais']}; "
          f"excluídas: {excluidas or 'nenhuma'}")

divergentes = [t["camada"] for t in resultado["tabelas"] if not t["igual"]]
resultado["divergentes"] = divergentes
if args.saida:
    os.makedirs(os.path.dirname(args.saida), exist_ok=True)
    with open(args.saida, "w", encoding="utf-8") as fh:
        json.dump(resultado, fh, ensure_ascii=False, indent=2, default=str)
    print(f"resultado gravado em {args.saida}")
if divergentes:
    raise SystemExit(f"tabelas divergentes entre os motores: {divergentes}")
