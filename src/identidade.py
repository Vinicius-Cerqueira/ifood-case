r"""Identidade do código implantado, impressa no início de cada job.

Regra, reproduzível fora do Databricks: os arquivos .py, .sql e .json de analysis/, config/, src/,
tests/ e validacao/, mais databricks.yml, em ordem de caminho relativo (bytes, separador /). Para
cada um, uma linha "<SHA-256 do conteúdo>  <caminho>\n", no formato do sha256sum. A identidade é o
SHA-256 da concatenação dessas linhas. Numa cópia do commit (por exemplo, extraída com git archive):

    { ls databricks.yml; find analysis config src tests validacao -type f \
        \( -name '*.py' -o -name '*.sql' -o -name '*.json' \); } \
      | LC_ALL=C sort | xargs sha256sum | sha256sum

Só a biblioteca padrão: o cálculo não depende do Spark.
"""

from __future__ import annotations

import hashlib
import os

DIRETORIOS = ("analysis", "config", "src", "tests", "validacao")
EXTENSOES = (".py", ".sql", ".json")
ARQUIVOS_DA_RAIZ = ("databricks.yml",)


def arquivos_do_codigo(raiz: str) -> list[str]:
    caminhos = [nome for nome in ARQUIVOS_DA_RAIZ if os.path.isfile(os.path.join(raiz, nome))]
    for diretorio in DIRETORIOS:
        for pasta, _, nomes in os.walk(os.path.join(raiz, diretorio)):
            caminhos += [os.path.relpath(os.path.join(pasta, n), raiz).replace(os.sep, "/")
                         for n in nomes if n.endswith(EXTENSOES)]
    return sorted(caminhos, key=lambda c: c.encode("utf-8"))


def identidade_codigo(raiz: str) -> dict:
    linhas = []
    for caminho in arquivos_do_codigo(raiz):
        with open(os.path.join(raiz, caminho), "rb") as fh:
            linhas.append(f"{hashlib.sha256(fh.read()).hexdigest()}  {caminho}\n")
    return {"sha256": hashlib.sha256("".join(linhas).encode("utf-8")).hexdigest(), "arquivos": len(linhas)}


def imprimir_identidade(raiz: str) -> dict:
    identidade = identidade_codigo(raiz)
    print(f"identidade do código: sha256={identidade['sha256']} arquivos={identidade['arquivos']}", flush=True)
    return identidade
