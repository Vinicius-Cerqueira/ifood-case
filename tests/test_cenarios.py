"""Testes de cenário com dados pequenos.

Os resultados esperados estão escritos à mão a partir das linhas de cada cenário,
sem reutilizar código do pipeline para calculá-los.
"""

from __future__ import annotations

import shutil
from datetime import date
from decimal import Decimal

import pytest

from batch.config import PublicacaoBloqueada
from batch.metricas import media_mensal, passageiros_por_hora, totais_mensais
from batch.pipeline import executar
from batch.silver import versao_atual
from conftest import corrida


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
    assert spark.table(cfg.gold).count() == 3  # as duas corridas iguais continuam duas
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

    # A origem publica uma correção: a tarifa de 10 passa a 12. O manifesto não mudou.
    ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 12.0),
                               corrida("2023-01-06 11:00:00", 7.0)], estilo="janeiro")
    with pytest.raises(PublicacaoBloqueada, match="yellow_tripdata_2023-01.parquet.*diverge"):
        executar(spark, cfg)
    assert versao_atual(spark, cfg.gold) == versao_gold
    assert totais(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}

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
    fev = ambiente.fonte("2023-02", [corrida("2023-02-10 08:00:00", 20.0)])
    mar = ambiente.fonte("2023-03", [corrida("2023-03-10 08:00:00", 30.0)])

    # Primeira execução já sem fevereiro no manifesto: nada é publicado.
    ambiente.manifestar({"2023-01": jan, "2023-03": mar})
    with pytest.raises(PublicacaoBloqueada, match="yellow_tripdata_2023-02.parquet: lote ausente do manifesto"):
        executar(spark, cfg)
    assert not spark.catalog.tableExists(cfg.gold)

    ambiente.manifestar({"2023-01": jan, "2023-02": fev, "2023-03": mar})
    executar(spark, cfg)
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("20")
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
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("20")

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
    assert spark.table(cfg.gold).count() == 11

    assert totais(spark, cfg) == {
        "2023-01": Decimal("20"), "2023-02": Decimal("5"), "2023-03": Decimal("7.5"),
        "2023-04": Decimal("2.5"), "2023-05": Decimal("15"),
    }
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("10")

    por_hora = [r.asDict() for r in passageiros_por_hora(spark.table(cfg.gold), date(2023, 5, 1), date(2023, 6, 1)).collect()]
    assert por_hora == [
        {"hora": 8, "corridas": 4, "nulos": 1, "zeros": 1, "consideradas": 2,
         "media_passageiros": 3.0, "cobertura": 0.5},
        {"hora": 17, "corridas": 1, "nulos": 0, "zeros": 0, "consideradas": 1,
         "media_passageiros": 1.0, "cobertura": 1.0},
    ]
