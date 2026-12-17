"""Executor do pytest em um job serverless do Databricks (tarefa spark_python_task).

Parâmetros:
  --raiz            pasta do repositório no workspace
  --base            pasta no Volume para os arquivos dos testes
  --schema          schema (catalogo.schema) para as tabelas dos testes
  --junit           caminho do relatório JUnit (no Volume)
  --filtro          expressão -k do pytest (opcional; vazio roda todos)
  --pipeline-teste  id do pipeline SDP de testes (opcional; sem ele os testes ponta a ponta do
                    SDP são pulados)
"""

import argparse
import os
import sys

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--raiz", required=True)
parser.add_argument("--base", required=True)
parser.add_argument("--schema", required=True)
parser.add_argument("--junit", required=True)
parser.add_argument("--filtro", default="")
parser.add_argument("--pipeline-teste", default="")
args = parser.parse_args()

os.environ["IFOOD_TESTE_BASE"] = args.base
os.environ["IFOOD_TESTE_SCHEMA"] = args.schema
if args.pipeline_teste:
    os.environ["IFOOD_SDP_PIPELINE_TESTE"] = args.pipeline_teste
os.chdir(args.raiz)
sys.path.insert(0, os.path.join(args.raiz, "src"))

from identidade import imprimir_identidade  # noqa: E402

imprimir_identidade(args.raiz)

import pyspark  # noqa: E402
import pytest  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

print(f"spark.version={SparkSession.builder.getOrCreate().version}")
print(f"pyspark.__version__={pyspark.__version__}")
print(f"python={sys.version.split()[0]} pytest={pytest.__version__}")
try:
    import databricks.sdk  # noqa: E402

    print(f"databricks-sdk={databricks.sdk.version.__version__}")
except Exception as erro:  # noqa: BLE001
    print(f"databricks-sdk indisponível: {erro}")

opcoes = ["-v", "-rA", "-p", "no:cacheprovider", f"--junitxml={args.junit}"]
if args.filtro.strip():
    opcoes += ["-k", args.filtro.strip()]
codigo = pytest.main([*opcoes, "tests"])
print(f"pytest terminou com código {int(codigo)}")
if codigo != 0:
    raise SystemExit(int(codigo))
