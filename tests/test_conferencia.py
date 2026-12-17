"""Conferência de aceite: código de saída, JSON gravado e escolha do par de idempotência.

Sem Spark: o registro dos critérios e a escolha do par usam só a biblioteca padrão.
"""

from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import conferencia
from conferencia import entradas_do_lote, entradas_do_sdp, par_idempotencia

RAIZ = Path(__file__).resolve().parents[1]
MEDIA = "média dos cinco totais mensais (US$, 2 casas)"

# Um critério correto e outro com a média observada informada na linha de comando.
SCRIPT = """
import sys
from decimal import Decimal
from conferencia import Conferencia
c = Conferencia(motor=sys.argv[2])
c.criterio("linhas no período (Gold publicada)", 16186282, 16186282)
c.criterio(%r, Decimal("90120269.65"), Decimal(sys.argv[3]))
c.finalizar(sys.argv[1])
print("depois de finalizar")
""" % MEDIA


@pytest.mark.parametrize("motor", ["lote", "sdp"])
@pytest.mark.parametrize("observada, codigo, divergentes", [
    ("90120269.65", 0, []),
    ("90120269.66", 1, [MEDIA]),  # um centavo acima
], ids=["tudo_bate", "um_centavo"])
def test_conferencia_grava_json_e_depois_falha(tmp_path, motor, observada, codigo, divergentes):
    saida = tmp_path / "conferencia" / "aceite.json"
    caminhos = [os.path.dirname(conferencia.__file__), os.environ.get("PYTHONPATH", "")]
    ambiente = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONPATH=os.pathsep.join(c for c in caminhos if c))
    processo = subprocess.run([sys.executable, "-B", "-c", SCRIPT, str(saida), motor, observada],
                              env=ambiente, capture_output=True, encoding="utf-8", timeout=300)

    assert processo.returncode == codigo, processo.stderr
    resultado = json.loads(saida.read_text(encoding="utf-8"))  # gravado nos dois casos
    assert resultado["motor"] == motor
    assert [c["bate"] for c in resultado["criterios"]] == [True, codigo == 0]
    assert resultado["divergentes"] == divergentes
    assert ("depois de finalizar" in processo.stdout) == (codigo == 0)
    assert ("critérios divergentes" in processo.stderr) == (codigo != 0)


def test_conferir_aceite_termina_em_finalizar():
    """Os dois usos (conferencia_aceite e conferencia_sdp) rodam o mesmo script: a última instrução
    é Conferencia.finalizar e o script não grava o JSON por conta própria."""
    arvore = ast.parse((RAIZ / "validacao" / "conferir_aceite.py").read_text(encoding="utf-8"))
    ultima = arvore.body[-1]
    assert isinstance(ultima, ast.Expr) and isinstance(ultima.value, ast.Call)
    assert ast.unparse(ultima.value) == "conferencia.finalizar(args.saida)"
    chamadas = {ast.unparse(n.func) for n in ast.walk(arvore) if isinstance(n, ast.Call)}
    assert "json.dump" not in chamadas and "open" not in chamadas


# ---------------------------------------------------------------- par de idempotência

A, B = "bronze_2023_01_aaaaaaaaaaaa_1", "bronze_2023_01_bbbbbbbbbbbb_2"


def _atualizacao(id_, *bronze):
    return {"id": id_, "fluxos": {**{f: "COMPLETED" for f in bronze}, "silver_corridas": "COMPLETED"}}


@pytest.mark.parametrize("sequencia, par", [
    ([(1, A), (2, A, B), (3, A, B)], (2, 3)),     # correção pousada e atualização repetida
    ([(1, A), (2, A)], (1, 2)),
    ([(1, A), (2, A), (3, A)], (1, 3)),
    ([(1, A), (2, A, B)], None),                  # só uma atualização com as entradas novas
    ([(1, A), (2, A, B), (3, A), (4, A)], (3, 4)),  # trecho final, não a primeira com as mesmas entradas
    ([(1, A)], None),
    ([], None),
    ([(1,), (2,)], None),  # duas atualizações sem fluxos registrados não provam entradas iguais
], ids=["a_b_b", "a_a", "a_a_a", "a_b", "a_b_a_a", "uma", "nenhuma", "sem_fluxos"])
def test_par_idempotencia_sdp(sequencia, par):
    atualizacoes = [_atualizacao(i, *fluxos) for i, *fluxos in sequencia]
    escolhido = par_idempotencia(atualizacoes, entradas_do_sdp)
    assert (None if escolhido is None else tuple(a["id"] for a in escolhido)) == par


def _validada(id_, lotes):
    return {"evento": "validada", "id_execucao": id_, "lotes": None if lotes is None else json.dumps(
        [{"arquivo_origem": a, "sha256": s, "linhas": 1, "soma_total_amount": "1"} for a, s in lotes])}


def test_par_idempotencia_lote():
    jan_a, jan_b, fev = ("jan", "a"), ("jan", "b"), ("fev", "f")
    eventos = [_validada("e1", [jan_a, fev]), {"evento": "publicada", "id_execucao": "e1", "lotes": None},
               _validada("e2", [fev, jan_b]), {"evento": "publicada", "id_execucao": "e2", "lotes": None},
               _validada("e3", [jan_b, fev]), {"evento": "publicada", "id_execucao": "e3", "lotes": None}]
    entradas = entradas_do_lote(eventos)
    assert entradas == {"e1": frozenset({jan_a, fev}), "e2": frozenset({jan_b, fev}),
                        "e3": frozenset({jan_b, fev})}  # a ordem dos lotes não importa
    publicadas = [e for e in eventos if e["evento"] == "publicada"]
    inicio, fim = par_idempotencia(publicadas, lambda p: entradas.get(p["id_execucao"]))
    assert (inicio["id_execucao"], fim["id_execucao"]) == ("e2", "e3")

    # Evento sem os lotes: entradas desconhecidas, nenhuma comparação.
    sem_lotes = entradas_do_lote([_validada("e1", [jan_a]), _validada("e2", None)])
    assert sem_lotes["e2"] is None
    assert par_idempotencia([{"id_execucao": "e1"}, {"id_execucao": "e2"}],
                            lambda p: sem_lotes.get(p["id_execucao"])) is None
