"""Testes de cenário com dados pequenos.

Os resultados esperados estão escritos à mão a partir das linhas de cada cenário,
sem reutilizar código do pipeline para calculá-los.
"""

from __future__ import annotations

import hashlib
import io
import os
import re
import urllib.error
from datetime import date, datetime
from decimal import Decimal

import pyarrow.parquet as pq
import pytest

import batch.ingestao
import batch.pipeline
import batch.silver
from batch.config import PublicacaoBloqueada
from batch.ingestao import caminho_versao
from batch.metricas import media_mensal, passageiros_por_hora, totais_mensais
from batch.pipeline import executar
from batch.publicacao import publicar_gold
from batch.silver import filtro_versoes, versao_atual
from conferencia import (comparar_histogramas, diferenca_versoes, entradas_do_lote, fora_da_janela,
                         histograma_pyarrow, histograma_spark, par_idempotencia)
from conftest import corrida
from pyspark.sql import functions as F

JAN = "yellow_tripdata_2023-01.parquet"


def totais(spark, cfg):
    return totais_mensais(spark.table(cfg.gold), cfg)


def sem_diferenca(spark, consulta_a: str, consulta_b: str) -> bool:
    """Igualdade de multiconjuntos: EXCEPT ALL nos dois sentidos."""
    a, b = spark.sql(consulta_a), spark.sql(consulta_b)
    return a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0


# 1. Reenvio idêntico não muda nada --------------------------------------------------------


def test_reenvio_identico_nao_muda_nada(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-03-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-10 08:00:00", 10.0),
                                     corrida("2023-01-10 08:00:00", 10.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-10 09:00:00", 5.0)])
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})

    executar(spark, cfg)
    versao_bronze = versao_atual(spark, cfg.bronze)
    assert spark.table(cfg.bronze).count() == 3

    conteudo = jan.read_bytes()
    jan.unlink()
    jan.write_bytes(conteudo)  # reenvio com os mesmos bytes
    resultado = executar(spark, cfg)

    assert resultado["bronze_inseridas"] == []
    assert versao_atual(spark, cfg.bronze) == versao_bronze
    assert spark.table(cfg.bronze).count() == 3
    assert spark.table(cfg.gold).count() == 3  # as duas ocorrências iguais continuam duas
    assert totais(spark, cfg) == {"2023-01": Decimal("20"), "2023-02": Decimal("5")}
    propriedades = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {cfg.bronze}").collect()}
    assert propriedades.get("delta.appendOnly") == "true"


# 2. Arquivo corrigido bloqueia até a aprovação; depois a soma sobe US$ 2 -------------------


def test_arquivo_corrigido_bloqueia_ate_aprovacao(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-03-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0),
                                     corrida("2023-01-06 11:00:00", 7.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-05 10:00:00", 5.0)])
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})
    executar(spark, cfg)
    assert totais(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}
    versao_gold = versao_atual(spark, cfg.gold)
    conteudo_antigo = jan.read_bytes()
    hash_antigo = hashlib.sha256(conteudo_antigo).hexdigest()

    # A origem publica uma correção: a tarifa de 10 passa a 12. O manifesto não mudou.
    ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 12.0),
                               corrida("2023-01-06 11:00:00", 7.0)], estilo="janeiro")
    conteudo_novo = jan.read_bytes()
    hash_novo = hashlib.sha256(conteudo_novo).hexdigest()
    with pytest.raises(PublicacaoBloqueada, match="yellow_tripdata_2023-01.parquet.*diverge"):
        executar(spark, cfg)
    assert versao_atual(spark, cfg.gold) == versao_gold
    assert totais(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}
    # A versão recusada não entra na Bronze; o evento fica no registro de rejeições.
    jan_na_bronze = spark.table(cfg.bronze).where("arquivo_origem = 'yellow_tripdata_2023-01.parquet'")
    assert [r[0] for r in jan_na_bronze.select("sha256").distinct().collect()] == [hash_antigo]
    rejeicoes = [r.asDict() for r in spark.table(cfg.rejeicoes).collect()]
    assert len(rejeicoes) == 1
    r = rejeicoes[0]
    assert (r["arquivo"], r["sha256_esperado"], r["sha256_recebido"], r["bytes_esperados"],
            r["bytes_recebidos"], r["status_manifesto"]) == (
        "yellow_tripdata_2023-01.parquet", hash_antigo, hash_novo, len(conteudo_antigo),
        len(conteudo_novo), "aprovado")
    assert r["url"].endswith("yellow_tripdata_2023-01.parquet") and r["detectado_em"] is not None

    # Revisão humana aprova a nova versão no manifesto.
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})
    executar(spark, cfg)
    assert totais(spark, cfg) == {"2023-01": Decimal("19"), "2023-02": Decimal("5")}
    versoes_jan = (spark.table(cfg.bronze).where("arquivo_origem = 'yellow_tripdata_2023-01.parquet'")
                   .select("sha256").distinct().count())
    assert versoes_jan == 2  # a versão antiga continua na Bronze
    assert spark.table(cfg.silver).select("sha256").distinct().count() == 2  # uma por mês


# 3. Lote ausente bloqueia a média ----------------------------------------------------------


def test_lote_ausente_bloqueia(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-04-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-10 08:00:00", 10.0)], estilo="janeiro")
    # Fevereiro = 50: média correta 30; a média só dos meses presentes daria 20.
    fev = ambiente.fonte("2023-02", [corrida("2023-02-10 08:00:00", 50.0)])
    mar = ambiente.fonte("2023-03", [corrida("2023-03-10 08:00:00", 30.0)])

    # Primeira execução já sem fevereiro no manifesto: nada é publicado.
    ambiente.manifestar({"2023-01": jan, "2023-03": mar})
    with pytest.raises(PublicacaoBloqueada, match="yellow_tripdata_2023-02.parquet: lote ausente do manifesto"):
        executar(spark, cfg)
    assert not spark.catalog.tableExists(cfg.gold)

    ambiente.manifestar({"2023-01": jan, "2023-02": fev, "2023-03": mar})
    executar(spark, cfg)
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("30")
    versao_gold = versao_atual(spark, cfg.gold)

    # Fevereiro some do manifesto depois de publicado: bloqueia e a Gold não muda.
    ambiente.manifestar({"2023-01": jan, "2023-03": mar})
    with pytest.raises(PublicacaoBloqueada, match="2023-02.parquet: lote ausente"):
        executar(spark, cfg)
    # Fevereiro volta como pendente: continua bloqueado.
    ambiente.manifestar({"2023-01": jan, "2023-03": mar}, pendentes={"2023-02": fev})
    with pytest.raises(PublicacaoBloqueada, match="2023-02.parquet: versão com status 'pendente'"):
        executar(spark, cfg)
    assert versao_atual(spark, cfg.gold) == versao_gold
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("30")
    hash_fev = hashlib.sha256(fev.read_bytes()).hexdigest()
    assert [(r["arquivo"], r["status_manifesto"], r["sha256_esperado"], r["sha256_recebido"])
            for r in spark.table(cfg.rejeicoes).collect()] == [
        ("yellow_tripdata_2023-02.parquet", "pendente", hash_fev, hash_fev)]

    # A métrica também recusa uma camada de consumo sem um dos meses.
    sem_fevereiro = spark.table(cfg.gold).where("month(tpep_pickup_datetime) <> 2")
    with pytest.raises(PublicacaoBloqueada, match="mês sem dados na camada de consumo: 2023-02"):
        media_mensal(sem_fevereiro, cfg)


# 4. Tipos de janeiro convertidos sem perda -------------------------------------------------


def test_tipos_de_janeiro_sem_perda(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-02-01")
    jan = ambiente.fonte("2023-01", [
        corrida("2023-01-01 00:30:00", 10.0, passageiros=1.0, vendor=1, ratecode=1.0),
        corrida("2023-01-02 13:00:00", 11.0, passageiros=0.0, vendor=2, ratecode=99.0),
        corrida("2023-01-03 23:59:59", 12.0, passageiros=None, vendor=1, ratecode=None),
        corrida("2023-01-04 07:15:00", 13.0, passageiros=7.0, vendor=2, ratecode=2.0),
    ], estilo="janeiro")
    ambiente.manifestar({"2023-01": jan})
    executar(spark, cfg)

    tipos_silver = dict(spark.table(cfg.silver).dtypes)
    for coluna in ("VendorID", "passenger_count", "RatecodeID", "PULocationID", "DOLocationID", "payment_type"):
        assert tipos_silver[coluna] == "bigint", coluna
    assert tipos_silver["airport_fee"] == "double"
    assert "Airport_fee" not in spark.table(cfg.silver).columns

    assert dict(spark.table(cfg.gold).dtypes) == {
        "VendorID": "bigint", "passenger_count": "bigint", "total_amount": "double",
        "tpep_pickup_datetime": "timestamp_ntz", "tpep_dropoff_datetime": "timestamp_ntz",
    }
    linhas = spark.sql(
        f"SELECT CAST(tpep_pickup_datetime AS STRING) AS p, hour(tpep_pickup_datetime) AS h, "
        f"passenger_count, VendorID FROM {cfg.gold} ORDER BY p"
    ).collect()
    assert [tuple(r) for r in linhas] == [
        ("2023-01-01 00:30:00", 0, 1, 1),
        ("2023-01-02 13:00:00", 13, 0, 2),
        ("2023-01-03 23:59:59", 23, None, 1),
        ("2023-01-04 07:15:00", 7, 7, 2),
    ]
    ratecodes = sorted((r[0] for r in spark.table(cfg.silver).select("RatecodeID").collect()),
                       key=lambda v: (v is not None, v))
    assert ratecodes == [None, 1, 2, 99]


def test_valor_nao_inteiro_bloqueia_em_vez_de_truncar(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-02-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-10 08:00:00", 10.0, passageiros=1.5)], estilo="janeiro")
    ambiente.manifestar({"2023-01": jan})
    with pytest.raises(PublicacaoBloqueada, match="passenger_count: 1 valores não inteiros"):
        executar(spark, cfg)
    assert not spark.catalog.tableExists(cfg.silver)
    assert not spark.catalog.tableExists(cfg.gold)


# 5. Embarques fora do mês do arquivo contam no mês de embarque -----------------------------


def test_embarque_fora_do_mes_do_arquivo(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-03-01")
    jan = ambiente.fonte("2023-01", [
        corrida("2023-01-10 08:00:00", 10.0),
        corrida("2022-12-31 23:59:00", 100.0),  # fora da janela
    ], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [
        corrida("2023-02-05 12:00:00", 20.0),
        corrida("2023-01-31 23:50:00", 3.0),  # embarque de janeiro no arquivo de fevereiro
    ])
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})
    resultado = executar(spark, cfg)

    assert totais(spark, cfg) == {"2023-01": Decimal("13"), "2023-02": Decimal("20")}
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("16.5")
    assert spark.table(cfg.gold).count() == 3
    assert {l["arquivo_origem"]: l["linhas"] for l in resultado["lotes"]} == {
        "yellow_tripdata_2023-01.parquet": 1, "yellow_tripdata_2023-02.parquet": 2,
    }


# 6. Corrida de março no arquivo de abril, corrigida: muda março e não abril ----------------


def test_correcao_de_marco_no_arquivo_de_abril(spark, ambiente):
    cfg = ambiente.config("2023-03-01", "2023-05-01")
    mar = ambiente.fonte("2023-03", [corrida("2023-03-10 10:00:00", 30.0)])
    abr = ambiente.fonte("2023-04", [corrida("2023-04-10 10:00:00", 40.0),
                                     corrida("2023-03-31 23:00:00", 10.0)])
    ambiente.manifestar({"2023-03": mar, "2023-04": abr})
    executar(spark, cfg)
    assert totais(spark, cfg) == {"2023-03": Decimal("40"), "2023-04": Decimal("40")}

    ambiente.fonte("2023-04", [corrida("2023-04-10 10:00:00", 40.0),
                               corrida("2023-03-31 23:00:00", 12.0)])
    ambiente.manifestar({"2023-03": mar, "2023-04": abr})
    executar(spark, cfg)
    assert totais(spark, cfg) == {"2023-03": Decimal("42"), "2023-04": Decimal("40")}
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("41")


# 7. Rodar o pipeline duas vezes produz o mesmo resultado -----------------------------------


def test_duas_execucoes_mesmo_resultado(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-06-01")
    fontes = {
        "2023-01": ambiente.fonte("2023-01", [corrida("2023-01-03 10:00:00", 10.0),
                                              corrida("2023-01-03 10:00:00", 10.0)], estilo="janeiro"),
        "2023-02": ambiente.fonte("2023-02", [corrida("2023-02-03 10:00:00", 5.0)]),
        "2023-03": ambiente.fonte("2023-03", [corrida("2023-03-03 10:00:00", 7.5)]),
        "2023-04": ambiente.fonte("2023-04", [corrida("2023-04-03 10:00:00", -2.5),
                                              corrida("2023-04-04 10:00:00", 5.0)]),
        "2023-05": ambiente.fonte("2023-05", [
            corrida("2023-05-01 08:10:00", 1.0, passageiros=2),
            corrida("2023-05-01 08:40:00", 2.0, passageiros=0),
            corrida("2023-05-02 08:05:00", 3.0, passageiros=None),
            corrida("2023-05-03 08:30:00", 4.0, passageiros=4),
            corrida("2023-05-04 08:50:00", 0.0, passageiros=8),  # acima de 6 entra na média
            corrida("2023-05-03 17:00:00", 5.0, passageiros=1),
        ]),
    }
    ambiente.manifestar(fontes)

    executar(spark, cfg)
    v_bronze, v_silver1, v_gold1 = (versao_atual(spark, t) for t in (cfg.bronze, cfg.silver, cfg.gold))
    executar(spark, cfg)
    v_silver2, v_gold2 = versao_atual(spark, cfg.silver), versao_atual(spark, cfg.gold)

    assert versao_atual(spark, cfg.bronze) == v_bronze
    assert v_gold2 > v_gold1  # premissa: a Gold é reescrita com conteúdo idêntico
    assert sem_diferenca(spark, f"SELECT * FROM {cfg.silver} VERSION AS OF {v_silver1}",
                         f"SELECT * FROM {cfg.silver} VERSION AS OF {v_silver2}")
    assert sem_diferenca(spark, f"SELECT * FROM {cfg.gold} VERSION AS OF {v_gold1}",
                         f"SELECT * FROM {cfg.gold} VERSION AS OF {v_gold2}")
    assert spark.table(cfg.gold).count() == 12

    assert totais(spark, cfg) == {
        "2023-01": Decimal("20"), "2023-02": Decimal("5"), "2023-03": Decimal("7.5"),
        "2023-04": Decimal("2.5"), "2023-05": Decimal("15"),
    }
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("10")

    por_hora = [r.asDict() for r in passageiros_por_hora(spark.table(cfg.gold), date(2023, 5, 1), date(2023, 6, 1)).collect()]
    assert por_hora == [
        {"hora": 8, "corridas": 5, "nulos": 1, "zeros": 1, "consideradas": 3,
         "media_passageiros": pytest.approx((2 + 4 + 8) / 3), "cobertura": pytest.approx(0.6)},
        {"hora": 17, "corridas": 1, "nulos": 0, "zeros": 0, "consideradas": 1,
         "media_passageiros": 1.0, "cobertura": 1.0},
    ]


# 8. Falha de validação: bloqueia e a Gold continua na versão registrada -------------------


def test_falha_de_validacao_preserva_gold(spark, ambiente, monkeypatch):
    cfg = ambiente.config("2023-01-01", "2023-03-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0),
                                     corrida("2023-01-06 11:00:00", 7.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-05 10:00:00", 5.0)])
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})
    executar(spark, cfg)
    versao_gold = versao_atual(spark, cfg.gold)
    versao_registrada = versao_atual(spark, cfg.silver)

    original = batch.pipeline.reconstruir_silver

    def silver_com_uma_linha_a_menos(spark_, cfg_, aprovadas):
        original(spark_, cfg_, aprovadas)
        spark_.sql(f"DELETE FROM {cfg_.silver} WHERE total_amount = 7.0")
        return versao_atual(spark_, cfg_.silver)

    monkeypatch.setattr(batch.pipeline, "reconstruir_silver", silver_com_uma_linha_a_menos)
    with pytest.raises(PublicacaoBloqueada, match="divergência no lote yellow_tripdata_2023-01.parquet"):
        executar(spark, cfg)
    monkeypatch.undo()

    assert versao_atual(spark, cfg.gold) == versao_gold
    assert totais(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}
    eventos = [r["evento"] for r in spark.table(cfg.publicacoes).orderBy("registrado_em").collect()]
    assert eventos == ["validada", "publicada"]  # nada novo registrado
    # A Silver mais recente está errada (janeiro = 10) ...
    ultima = spark.table(cfg.silver).where("arquivo_origem = 'yellow_tripdata_2023-01.parquet'")
    assert ultima.selectExpr("sum(total_amount)").first()[0] == 10.0
    assert versao_atual(spark, cfg.silver) > versao_registrada
    # ... mas republicar lê a versão registrada, não a mais recente.
    versao_lida, _ = publicar_gold(spark, cfg)
    assert versao_lida == versao_registrada
    assert totais(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}


# 9. Carga duplicada na Bronze (corrida entre execuções) é detectada ------------------------


def test_carga_duplicada_na_bronze_bloqueia(spark, ambiente, monkeypatch):
    cfg = ambiente.config("2023-01-01", "2023-02-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0),
                                     corrida("2023-01-06 11:00:00", 7.0)], estilo="janeiro")
    ambiente.manifestar({"2023-01": jan})
    executar(spark, cfg)
    versao_gold = versao_atual(spark, cfg.gold)

    # Simula duas execuções que conferiram a Bronze antes de qualquer uma inserir.
    monkeypatch.setattr(batch.ingestao, "versao_na_bronze", lambda *a, **k: False)
    with pytest.raises(PublicacaoBloqueada) as erro:
        executar(spark, cfg)
    monkeypatch.undo()

    mensagem = str(erro.value)
    assert "com 2 cargas na Bronze; esperado 1" in mensagem
    assert "Bronze tem 4 linhas, arquivo pousado tem 2 (metadados do Parquet)" in mensagem
    assert versao_atual(spark, cfg.gold) == versao_gold
    assert totais(spark, cfg) == {"2023-01": Decimal("17")}
    # Limitação documentada: a Bronze só aceita inserções; a duplicata fica e exige correção manual.
    assert spark.table(cfg.bronze).count() == 4


# 10. Janela completa: bordas e unificação de airport_fee por valor -------------------------


def test_bordas_da_janela_e_airport_fee(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-06-01")
    fontes = {
        "2023-01": ambiente.fonte("2023-01", [
            corrida("2023-01-01 00:00:00", 1.0, taxa_aeroporto=1.25),     # borda inicial: entra
            corrida("2022-12-31 23:59:59", 100.0, taxa_aeroporto=1.25),   # antes do início: fora
            corrida("2023-01-15 12:00:00", 2.0, taxa_aeroporto=1.25),
        ], estilo="janeiro"),
        "2023-02": ambiente.fonte("2023-02", [corrida("2023-02-15 12:00:00", 3.0, taxa_aeroporto=2.5)]),
        "2023-03": ambiente.fonte("2023-03", [corrida("2023-03-15 12:00:00", 4.0, taxa_aeroporto=0.75)]),
        "2023-04": ambiente.fonte("2023-04", [corrida("2023-04-15 12:00:00", 5.0, taxa_aeroporto=1.75)]),
        "2023-05": ambiente.fonte("2023-05", [
            corrida("2023-05-31 23:59:59", 6.0, taxa_aeroporto=3.5),      # último segundo: entra
            corrida("2023-06-01 00:00:00", 200.0, taxa_aeroporto=3.5),    # fim exclusivo: fora
        ]),
    }
    ambiente.manifestar(fontes)

    # As duas grafias existem de fato nos arquivos de origem.
    assert "airport_fee" in pq.read_schema(fontes["2023-01"]).names
    for mes in ("2023-02", "2023-03", "2023-04", "2023-05"):
        assert "Airport_fee" in pq.read_schema(fontes[mes]).names

    executar(spark, cfg)

    assert totais(spark, cfg) == {
        "2023-01": Decimal("3"), "2023-02": Decimal("3"), "2023-03": Decimal("4"),
        "2023-04": Decimal("5"), "2023-05": Decimal("6"),
    }
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("4.2")
    assert spark.table(cfg.gold).count() == 6
    pickups = sorted(r[0] for r in spark.table(cfg.gold).selectExpr("CAST(tpep_pickup_datetime AS STRING)").collect())
    assert pickups[0] == "2023-01-01 00:00:00" and pickups[-1] == "2023-05-31 23:59:59"

    taxas = {(r["arquivo_origem"], r["airport_fee"])
             for r in spark.table(cfg.silver).select("arquivo_origem", "airport_fee").collect()}
    assert taxas == {
        ("yellow_tripdata_2023-01.parquet", 1.25), ("yellow_tripdata_2023-02.parquet", 2.5),
        ("yellow_tripdata_2023-03.parquet", 0.75), ("yellow_tripdata_2023-04.parquet", 1.75),
        ("yellow_tripdata_2023-05.parquet", 3.5),
    }
    assert [c for c in spark.table(cfg.silver).columns if c.lower() == "airport_fee"] == ["airport_fee"]


# 11. Fuso da sessão não altera o horário de embarque ---------------------------------------


def test_fuso_da_sessao_nao_altera_horarios(spark, ambiente):
    cfg = ambiente.config("2023-03-01", "2023-04-01")
    mar = ambiente.fonte("2023-03", [
        corrida("2023-03-01 00:00:00", 1.0),
        corrida("2023-03-12 02:30:00", 2.0),  # horário inexistente em Nova York (início do horário de verão)
        corrida("2023-03-31 23:59:59", 3.0),
    ])
    ambiente.manifestar({"2023-03": mar})

    anterior = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        assert spark.conf.get("spark.sql.session.timeZone") == "America/New_York"
        executar(spark, cfg)
        linhas = spark.sql(
            f"SELECT CAST(tpep_pickup_datetime AS STRING) AS p, hour(tpep_pickup_datetime) AS h "
            f"FROM {cfg.gold} ORDER BY p"
        ).collect()
        assert [tuple(r) for r in linhas] == [
            ("2023-03-01 00:00:00", 0), ("2023-03-12 02:30:00", 2), ("2023-03-31 23:59:59", 23),
        ]
        assert totais(spark, cfg) == {"2023-03": Decimal("6")}
        horas = [r["hora"] for r in passageiros_por_hora(spark.table(cfg.gold), date(2023, 3, 1), date(2023, 4, 1)).collect()]
        assert horas == [0, 2, 23]
    finally:
        spark.conf.set("spark.sql.session.timeZone", anterior)


# 12. Arquivo indisponível na origem é lote ausente -----------------------------------------


@pytest.mark.parametrize("falha", ["http", "rede"])
def test_arquivo_indisponivel_na_origem_bloqueia(spark, ambiente, monkeypatch, falha):
    cfg = ambiente.config("2023-01-01", "2023-04-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-10 08:00:00", 10.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-10 08:00:00", 50.0)])
    mar = ambiente.fonte("2023-03", [corrida("2023-03-10 08:00:00", 30.0)])
    ambiente.manifestar({"2023-01": jan, "2023-02": fev, "2023-03": mar})

    original = batch.ingestao.urllib.request.urlopen

    def urlopen_sem_fevereiro(req, *args, **kwargs):
        url = req.full_url if hasattr(req, "full_url") else req
        if url.endswith("yellow_tripdata_2023-02.parquet"):
            if falha == "http":
                raise urllib.error.HTTPError(url, 404, "Not Found", None, None)
            raise urllib.error.URLError("conexão recusada")
        return original(req, *args, **kwargs)

    monkeypatch.setattr(batch.ingestao.urllib.request, "urlopen", urlopen_sem_fevereiro)
    with pytest.raises(PublicacaoBloqueada,
                       match="yellow_tripdata_2023-02.parquet: lote ausente: indisponível na origem"):
        executar(spark, cfg)
    monkeypatch.undo()
    assert not spark.catalog.tableExists(cfg.silver)
    assert not spark.catalog.tableExists(cfg.gold)


# 13. Rejeição gravada mesmo quando outro arquivo falha na mesma execução -------------------


class _RespostaTruncada:
    """Resposta HTTP que entrega metade do conteúdo anunciado em Content-Length."""

    def __init__(self, conteudo: bytes):
        self._buf = io.BytesIO(conteudo[: len(conteudo) // 2])
        self.headers = {"Content-Length": str(len(conteudo))}

    def read(self, n=-1):
        return self._buf.read(n)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_rejeicao_gravada_quando_outro_arquivo_falha(spark, ambiente, monkeypatch):
    cfg = ambiente.config("2023-01-01", "2023-03-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-05 10:00:00", 5.0)])
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})
    executar(spark, cfg)
    versao_gold = versao_atual(spark, cfg.gold)
    hash_antigo = hashlib.sha256(jan.read_bytes()).hexdigest()

    # Janeiro diverge do aprovado e o download de fevereiro chega incompleto (IOError).
    ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 12.0)], estilo="janeiro")
    hash_novo = hashlib.sha256(jan.read_bytes()).hexdigest()
    conteudo_fev = fev.read_bytes()
    original = batch.ingestao.urllib.request.urlopen

    def urlopen_fevereiro_truncado(req, *args, **kwargs):
        url = req.full_url if hasattr(req, "full_url") else req
        if url.endswith("yellow_tripdata_2023-02.parquet"):
            return _RespostaTruncada(conteudo_fev)
        return original(req, *args, **kwargs)

    monkeypatch.setattr(batch.ingestao.urllib.request, "urlopen", urlopen_fevereiro_truncado)
    with pytest.raises(OSError, match="Download incompleto"):
        executar(spark, cfg)
    monkeypatch.undo()

    rejeicoes = [(r["arquivo"], r["sha256_esperado"], r["sha256_recebido"])
                 for r in spark.table(cfg.rejeicoes).collect()]
    assert rejeicoes == [("yellow_tripdata_2023-01.parquet", hash_antigo, hash_novo)]
    assert versao_atual(spark, cfg.gold) == versao_gold
    assert totais(spark, cfg) == {"2023-01": Decimal("10"), "2023-02": Decimal("5")}
    assert os.listdir(os.path.join(cfg.landing, "_tmp")) == []  # temporários descartados


# 14. Só a soma diverge, com a contagem igual: bloqueia --------------------------------------


def test_divergencia_so_na_soma_bloqueia(spark, ambiente, monkeypatch):
    cfg = ambiente.config("2023-01-01", "2023-02-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0),
                                     corrida("2023-01-06 11:00:00", 7.0)], estilo="janeiro")
    ambiente.manifestar({"2023-01": jan})
    executar(spark, cfg)
    versao_gold = versao_atual(spark, cfg.gold)

    original = batch.pipeline.reconstruir_silver

    def silver_com_valor_alterado(spark_, cfg_, aprovadas):
        original(spark_, cfg_, aprovadas)
        spark_.sql(f"UPDATE {cfg_.silver} SET total_amount = total_amount + 1 WHERE total_amount = 7.0")
        return versao_atual(spark_, cfg_.silver)

    monkeypatch.setattr(batch.pipeline, "reconstruir_silver", silver_com_valor_alterado)
    with pytest.raises(PublicacaoBloqueada, match="divergência no lote yellow_tripdata_2023-01.parquet") as erro:
        executar(spark, cfg)
    monkeypatch.undo()

    achado = re.search(r"Bronze (\d+) linhas / ([\d.]+), Silver (\d+) linhas / ([\d.]+)", str(erro.value))
    assert achado is not None
    assert (int(achado[1]), int(achado[3])) == (2, 2)  # contagem igual
    assert (Decimal(achado[2]), Decimal(achado[4])) == (Decimal("17"), Decimal("18"))
    assert versao_atual(spark, cfg.gold) == versao_gold
    assert totais(spark, cfg) == {"2023-01": Decimal("17")}


# 15. Arquivo já pousado com hash diferente: falha sem sobrescrever --------------------------


def test_landing_corrompido_falha_sem_sobrescrever(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-02-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0)], estilo="janeiro")
    ambiente.manifestar({"2023-01": jan})
    executar(spark, cfg)
    versao_gold = versao_atual(spark, cfg.gold)

    sha = hashlib.sha256(jan.read_bytes()).hexdigest()
    pousado = caminho_versao(cfg.landing, "yellow_tripdata_2023-01.parquet", sha)
    with open(pousado, "wb") as fh:
        fh.write(b"conteudo corrompido")

    with pytest.raises(OSError, match="Arquivo no landing corrompido"):
        executar(spark, cfg)
    with open(pousado, "rb") as fh:
        assert fh.read() == b"conteudo corrompido"  # não sobrescreveu
    assert os.listdir(os.path.join(cfg.landing, "_tmp")) == []
    assert versao_atual(spark, cfg.gold) == versao_gold
    assert totais(spark, cfg) == {"2023-01": Decimal("10")}


# 16. Tabelas de controle e Bronze só aceitam inserções --------------------------------------


def test_tabelas_de_controle_so_aceitam_insercao(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-03-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-05 10:00:00", 5.0)])
    ambiente.manifestar({"2023-01": jan}, pendentes={"2023-02": fev})
    with pytest.raises(PublicacaoBloqueada, match="status 'pendente'"):
        executar(spark, cfg)  # cria controle_rejeicoes
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})
    executar(spark, cfg)  # cria controle_publicacoes

    for tabela in (cfg.bronze, cfg.publicacoes, cfg.rejeicoes):
        propriedades = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {tabela}").collect()}
        assert propriedades.get("delta.appendOnly") == "true", tabela
        antes = spark.table(tabela).count()
        with pytest.raises(Exception, match="(?i)append"):
            spark.sql(f"DELETE FROM {tabela}").collect()
        assert spark.table(tabela).count() == antes, tabela
    assert spark.table(cfg.rejeicoes).count() == 1
    assert [r["evento"] for r in spark.table(cfg.publicacoes).orderBy("registrado_em").collect()] == [
        "validada", "publicada"]


# 17. Silver com linha fora da janela ou sem embarque: bloqueia e a Gold anterior permanece --


@pytest.mark.parametrize("embarque", ["1999-12-31 10:00:00", None], ids=["fora_da_janela", "embarque_nulo"])
def test_silver_fora_da_janela_bloqueia(spark, ambiente, monkeypatch, embarque):
    cfg = ambiente.config("2023-01-01", "2023-02-01")
    segunda = corrida("2023-01-06 11:00:00", 7.0)
    segunda["tpep_pickup_datetime"] = None if embarque is None else datetime.fromisoformat(embarque)
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0), segunda], estilo="janeiro")
    ambiente.manifestar({"2023-01": jan})
    executar(spark, cfg)
    assert totais(spark, cfg) == {"2023-01": Decimal("10")}  # a corrida de US$ 7 fica fora da janela
    versao_gold = versao_atual(spark, cfg.gold)

    # Regressão simulada: a Silver perde o filtro de janela. Na janela, Bronze e Silver continuam
    # com 1 linha e US$ 10; só a regra "Silver inteira na janela" vê a linha a mais.
    monkeypatch.setattr(batch.silver, "filtro_janela", lambda cfg_: F.lit(True))
    with pytest.raises(PublicacaoBloqueada, match=r"lote yellow_tripdata_2023-01\.parquet \(\w+\): "
                                                  r"Silver tem 1 linhas fora da janela ou sem embarque") as erro:
        executar(spark, cfg)
    monkeypatch.undo()

    assert "divergência no lote" not in str(erro.value)  # a comparação só na janela passaria
    assert versao_atual(spark, cfg.gold) == versao_gold
    assert totais(spark, cfg) == {"2023-01": Decimal("10")}
    assert spark.table(cfg.gold).count() == 1
    assert [r["evento"] for r in spark.table(cfg.publicacoes).orderBy("registrado_em").collect()] == [
        "validada", "publicada"]
    # Critério só de leitura da conferência de aceite: acusa a Silver recusada, não a Gold publicada.
    assert fora_da_janela(spark.table(cfg.silver), cfg) == 1
    assert fora_da_janela(spark.table(cfg.gold), cfg) == 0


# 18. Correção aprovada e reenvio sem mudança (A -> B -> B): conferência na versão vigente ---


def test_conferencia_apos_correcao_aprovada(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-03-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0),
                                     corrida("2023-01-06 11:00:00", 7.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-05 10:00:00", 5.0)])
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})
    a = executar(spark, cfg)
    ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 12.0),
                               corrida("2023-01-06 11:00:00", 7.0)], estilo="janeiro")
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})  # correção aprovada
    b1 = executar(spark, cfg)
    b2 = executar(spark, cfg)  # reenvio sem mudança
    assert (b1["bronze_inseridas"], b2["bronze_inseridas"]) == ([JAN], [])
    assert totais(spark, cfg) == {"2023-01": Decimal("19"), "2023-02": Decimal("5")}

    # Idempotência: o par comparado é (B, B), não (A, B).
    eventos = spark.table(cfg.publicacoes).orderBy("registrado_em").collect()
    publicadas = [e for e in eventos if e["evento"] == "publicada"]
    assert [p["id_execucao"] for p in publicadas] == [x["id_execucao"] for x in (a, b1, b2)]
    entradas = entradas_do_lote(eventos)
    inicio, fim = par_idempotencia(publicadas, lambda p: entradas.get(p["id_execucao"]))
    assert (inicio["id_execucao"], fim["id_execucao"]) == (b1["id_execucao"], b2["id_execucao"])
    assert diferenca_versoes(spark, cfg.silver, inicio["versao_silver"], fim["versao_silver"]) == (0, 0)
    assert diferenca_versoes(spark, cfg.gold, inicio["versao_gold"], fim["versao_gold"]) == (0, 0)
    # Comparar com a primeira publicação misturaria entradas diferentes: a corrida de 10 virou 12.
    assert diferenca_versoes(spark, cfg.gold, publicadas[0]["versao_gold"], fim["versao_gold"]) == (1, 1)

    # Horário: a Bronze tem A e B de janeiro; o arquivo pousado da versão aprovada tem só B.
    sha_b = hashlib.sha256(jan.read_bytes()).hexdigest()
    aprovadas = [(JAN, sha_b), ("yellow_tripdata_2023-02.parquet", hashlib.sha256(fev.read_bytes()).hexdigest())]
    referencia = histograma_pyarrow(caminho_versao(cfg.landing, JAN, sha_b))
    assert referencia == {"2023-01-05 10": 1, "2023-01-06 11": 1}
    fuso = spark.conf.get("spark.sql.session.timeZone")
    bronze = spark.table(cfg.bronze)
    assert histograma_spark(spark, bronze, "UTC")[JAN] == {"2023-01-05 10": 2, "2023-01-06 11": 2}  # A + B
    vigente = {f: histograma_spark(spark, bronze.where(filtro_versoes(aprovadas)), f)
               for f in ("America/New_York", "UTC")}
    comparacao = comparar_histogramas({JAN: referencia}, vigente)
    assert [(c["fuso_sessao"], c["baldes_diferentes"]) for c in comparacao] == [("America/New_York", 0), ("UTC", 0)]
    assert spark.conf.get("spark.sql.session.timeZone") == fuso
