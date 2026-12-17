"""Ponto de entrada do job do pipeline em lote (tarefa spark_python_task).

Parâmetros:
  --raiz      pasta do repositório no workspace
  --config    caminho da configuração relativo à raiz (padrão: config/pipeline.json)
"""

import argparse
import os
import sys

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--raiz", required=True)
parser.add_argument("--config", default="config/pipeline.json")
args = parser.parse_args()
sys.path.insert(0, os.path.join(args.raiz, "src"))

from identidade import imprimir_identidade  # noqa: E402

imprimir_identidade(args.raiz)

from batch.pipeline import main  # noqa: E402

main(["--config", os.path.join(args.raiz, args.config)])
