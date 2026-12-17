"""Respostas (analysis/respostas.sql e analysis/relatorio.py) com uma Gold sintética pequena.

Caso principal: uma hora de maio com duas corridas, uma com passenger_count zero e outra nulo.
A média dessa hora é nula no SQL e no código; a conferência compara nulo com nulo e a tabela mostra
"sem observações válidas", mantendo as contagens e a cobertura de 0%. Os valores esperados estão
escritos à mão a partir das linhas abaixo.
"""

from __future__ import annotations

import sys
import uuid
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from batch.config import Config
from batch.metricas import passageiros_por_hora, totais_mensais
from batch.silver import filtro_janela

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "analysis"))

import relatorio  # noqa: E402

ESQUEMA_GOLD = ("VendorID BIGINT, passenger_count BIGINT, total_amount DOUBLE, "
                "tpep_pickup_datetime TIMESTAMP_NTZ, tpep_dropoff_datetime TIMESTAMP_NTZ")
JANELA = Config(manifesto="", landing="", bronze="", silver="", gold="", publicacoes="", rejeicoes="",
                inicio=date(2023, 1, 1), fim=date(2023, 6, 1))
MAIO = (date(2023, 5, 1), date(2023, 6, 1))


def _c(pickup: str, passageiros, total: float):
    inicio = datetime.fromisoformat(pickup)
    return (1, passageiros, total, inicio, inicio.replace(minute=inicio.minute + 5))


BASE = [
    _c("2023-01-10 10:00:00", 1, 10.0),
    _c("2023-02-10 10:00:00", 1, 20.0),
    _c("2023-03-10 10:00:00", 2, 30.0),
    _c("2023-04-10 10:00:00", 1, -5.0),
    _c("2023-05-03 08:10:00", 0, 4.0),     # hora 08: zero
    _c("2023-05-03 08:40:00", None, 6.0),  # hora 08: nulo
]
HORA_VALIDA = [_c("2023-05-03 09:15:00", 3, 5.0)]

HORA_08 = {"hora": 8, "corridas": 2, "nulos": 1, "zeros": 1, "consideradas": 0, "passageiros": None,
           "media_passageiros": None, "cobertura": 0.0}
LINHA_08 = "| 08 | 2 | 1 | 1 | 0 | 0,00% | 0 | sem observações válidas |"

CASOS = {
    # linhas, soma, corridas, média dos totais, média por corrida (texto), maio, faixa, linhas da tabela
    "so_hora_sem_observacoes": (
        BASE, Decimal(65), 6, "13,00", "10,83",
        {"corridas": 2, "nulos": 1, "zeros": 1, "consideradas": 0, "passageiros": None,
         "media_passageiros": None, "media_so_1_a_6": None, "media_zeros_como_zero": 0.0},
        "menor às 08h (0,00%) e maior às 08h (0,00%)",
        [LINHA_08],
    ),
    "com_hora_valida": (
        BASE + HORA_VALIDA, Decimal(70), 7, "14,00", "10,00",
        {"corridas": 3, "nulos": 1, "zeros": 1, "consideradas": 1, "passageiros": 3,
         "media_passageiros": 3.0, "media_so_1_a_6": 3.0, "media_zeros_como_zero": 1.5},
        "menor às 08h (0,00%) e maior às 09h (100,00%)",
        [LINHA_08, "| 09 | 1 | 0 | 0 | 1 | 100,00% | 3 | 3,0000 |"],
    ),
}


@pytest.mark.parametrize("caso", CASOS)
def test_hora_so_com_zero_e_nulo(spark, caso):
    linhas, soma, corridas, media_mes, media_corrida, maio_esperado, faixa, tabela = CASOS[caso]
    gold = spark.createDataFrame(linhas, ESQUEMA_GOLD)
    visao = f"gold_analises_{uuid.uuid4().hex[:8]}"
    gold.createOrReplaceTempView(visao)
    try:
        sql = relatorio.consultas(str(RAIZ / "analysis" / "respostas.sql"))
        r = {nome: [x.asDict() for x in spark.sql(texto.replace("{gold}", visao)).collect()]
             for nome, texto in sql.items()}
    finally:
        spark.catalog.dropTempView(visao)

    # SQL: a hora 08 tem contagens, cobertura 0 e média nula
    assert r["m2_por_hora"][0] == HORA_08
    maio = r["m2_maio"][0]
    assert {k: maio[k] for k in maio_esperado} == maio_esperado
    assert r["m1_media"][0]["soma"] == soma and r["m1_media"][0]["corridas"] == corridas

    # código: mesma hora, também com média nula; a conferência aceita nulo com nulo
    horas_codigo = {x["hora"]: x.asDict() for x in passageiros_por_hora(gold, *MAIO).collect()}
    assert horas_codigo[8]["media_passageiros"] is None and horas_codigo[8]["cobertura"] == 0.0
    conferencias = relatorio.conferir(
        r,
        totais_codigo=totais_mensais(gold, JANELA),
        horas_codigo=horas_codigo,
        corridas_periodo=gold.where(filtro_janela(JANELA)).count(),
        media_zeros_como_zero_codigo=gold.where(F.month("tpep_pickup_datetime") == 5)
        .agg(F.avg("passenger_count")).first()[0],
    )
    assert all(conferencias.values()), conferencias

    # texto: a tabela e as sensibilidades saem sem erro, com os valores esperados
    md = relatorio.montar(r, conferencias)
    assert [relatorio.linha_hora(x) for x in r["m2_por_hora"]] == tabela
    assert all(linha in md for linha in tabela)
    texto = "\n".join(md)
    assert f"**Resposta: US$ {media_mes} por mês**" in texto
    assert f"US$ {media_corrida} por corrida ({relatorio.decimal_br(soma)} / {corridas})" in texto
    assert f"Cobertura por hora: {faixa}." in texto
    zeros = relatorio.media_texto(maio_esperado["media_zeros_como_zero"])
    assert f"a média de maio seria {zeros} (" in texto
    if maio_esperado["media_passageiros"] is None:
        assert "No mês, sem observações válidas (nenhuma corrida considerada)." in texto
        assert "contra sem observações válidas na regra adotada" in texto
    assert texto.count("[OK]") == len(conferencias) and "[DIVERGE]" not in texto


def test_conferencia_compara_nulo_explicitamente():
    assert relatorio.proximos(None, None)
    assert not relatorio.proximos(None, 1.0) and not relatorio.proximos(1.0, None)
    assert relatorio.proximos(1.0, 1.0 + 1e-13) and not relatorio.proximos(1.0, 1.1)
    codigo = {8: dict(HORA_08)}
    assert relatorio.horas_conferem({8: dict(HORA_08)}, codigo)
    assert not relatorio.horas_conferem({8: dict(HORA_08, media_passageiros=1.0)}, codigo)
    assert not relatorio.horas_conferem({8: dict(HORA_08, zeros=0)}, codigo)
    assert relatorio.media_texto(None) == relatorio.SEM_OBSERVACOES
    assert relatorio.linha_hora(HORA_08) == LINHA_08


def test_faixa_de_cobertura_mostra_empates():
    horas = [{"hora": 4, "corridas": 10, "consideradas": 8}, {"hora": 5, "corridas": 5, "consideradas": 4},
             {"hora": 20, "corridas": 4, "consideradas": 4}]
    assert relatorio.faixa_cobertura(horas) == "menor às 04h e 05h (80,00%) e maior às 20h (100,00%)"
