"""Executor do pytest em um job serverless do Databricks (tarefa spark_python_task).

Parâmetros:
  --raiz      pasta do repositório no workspace
  --base      pasta no Volume para os arquivos dos testes
  --schema    schema (catalogo.schema) para as tabelas dos testes
  --junit     caminho do relatório JUnit (no Volume)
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
args = parser.parse_args()

os.environ["IFOOD_TESTE_BASE"] = args.base
os.environ["IFOOD_TESTE_SCHEMA"] = args.schema
os.chdir(args.raiz)
sys.path.insert(0, os.path.join(args.raiz, "src"))

import pyspark  # noqa: E402
import pytest  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

print(f"spark.version={SparkSession.builder.getOrCreate().version}")
print(f"pyspark.__version__={pyspark.__version__}")
print(f"python={sys.version.split()[0]} pytest={pytest.__version__}")

codigo = pytest.main(["-v", "-rA", "-p", "no:cacheprovider", f"--junitxml={args.junit}", "tests"])
print(f"pytest terminou com código {int(codigo)}")
if codigo != 0:
    raise SystemExit(int(codigo))
