"""Fixtures dos testes de cenário.

No Databricks (variáveis IFOOD_TESTE_BASE e IFOOD_TESTE_SCHEMA definidas pelo executor),
os arquivos ficam num subdiretório do Volume e as tabelas no schema do case, com nomes
únicos por teste. Fora do Databricks, usa Spark local com Delta e diretório temporário
(caminho preparado, ainda não executado).
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from batch.config import Config

EM_DATABRICKS = "IFOOD_TESTE_BASE" in os.environ


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    if EM_DATABRICKS:
        return SparkSession.builder.getOrCreate()
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


# ------------------------------------------------------------------ dados


def corrida(pickup: str, total: float, passageiros=1, vendor=1, ratecode=1, taxa_aeroporto=0.0) -> dict:
    inicio = datetime.fromisoformat(pickup)
    return {
        "VendorID": vendor,
        "tpep_pickup_datetime": inicio,
        "tpep_dropoff_datetime": inicio + timedelta(minutes=10),
        "passenger_count": passageiros,
        "RatecodeID": ratecode,
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "total_amount": total,
        "airport_fee": taxa_aeroporto,  # gravado como airport_fee ou Airport_fee conforme o estilo
    }


# Tipos físicos observados na origem: janeiro com DOUBLE e INT64; demais meses com INT32
# nos IDs, INT64 em passenger_count/RatecodeID e "Airport_fee" com maiúscula.
_TS = pa.timestamp("us")  # sem fuso: isAdjustedToUTC=false
ESTILOS = {
    "janeiro": [
        ("VendorID", pa.int64()), ("tpep_pickup_datetime", _TS), ("tpep_dropoff_datetime", _TS),
        ("passenger_count", pa.float64()), ("RatecodeID", pa.float64()),
        ("PULocationID", pa.int64()), ("DOLocationID", pa.int64()), ("payment_type", pa.int64()),
        ("total_amount", pa.float64()), ("airport_fee", pa.float64()),
    ],
    "padrao": [
        ("VendorID", pa.int32()), ("tpep_pickup_datetime", _TS), ("tpep_dropoff_datetime", _TS),
        ("passenger_count", pa.int64()), ("RatecodeID", pa.int64()),
        ("PULocationID", pa.int32()), ("DOLocationID", pa.int32()), ("payment_type", pa.int64()),
        ("total_amount", pa.float64()), ("Airport_fee", pa.float64()),
    ],
}


@dataclass
class Ambiente:
    base: Path
    schema: str
    sufixo: str
    tabelas_criadas: list[str] = field(default_factory=list)

    def __post_init__(self):
        self.fonte_dir = self.base / "fonte"
        self.fonte_dir.mkdir(parents=True, exist_ok=True)
        self.manifesto = self.base / "manifesto.json"

    def config(self, inicio: str, fim: str) -> Config:
        nomes = {c: f"{self.schema}.t{self.sufixo}_{c}" for c in ("bronze", "silver", "gold", "publicacoes", "rejeicoes")}
        self.tabelas_criadas = list(nomes.values())
        return Config(
            manifesto=str(self.manifesto), landing=str(self.base / "landing"),
            inicio=date.fromisoformat(inicio), fim=date.fromisoformat(fim), **nomes,
        )

    def fonte(self, mes: str, linhas: list[dict], estilo: str = "padrao") -> Path:
        """Grava o arquivo de origem do mês (AAAA-MM) como a TLC o publicaria."""
        campos = ESTILOS[estilo]
        nomes = [n for n, _ in campos]
        dados = {n: [l.get("airport_fee" if n == "Airport_fee" else n) for l in linhas] for n in nomes}
        tabela = pa.table(dados, schema=pa.schema(campos))
        caminho = self.fonte_dir / f"yellow_tripdata_{mes}.parquet"
        pq.write_table(tabela, caminho)
        return caminho

    def manifestar(self, aprovados: dict[str, Path], pendentes: dict[str, Path] | None = None) -> None:
        """Escreve o manifesto como a revisão humana faria, com o hash atual de cada arquivo."""
        entradas = []
        for status, grupo in (("aprovado", aprovados), ("pendente", pendentes or {})):
            for mes, caminho in grupo.items():
                conteudo = Path(caminho).read_bytes()
                entradas.append({
                    "arquivo": f"yellow_tripdata_{mes}.parquet",
                    "url": Path(caminho).resolve().as_uri(),
                    "bytes": len(conteudo),
                    "sha256": hashlib.sha256(conteudo).hexdigest(),
                    "status": status,
                })
        self.manifesto.write_text(json.dumps({"versao_formato": 1, "arquivos": entradas}), encoding="utf-8")


@pytest.fixture
def ambiente(spark, tmp_path):
    sufixo = uuid.uuid4().hex[:10]
    if EM_DATABRICKS:
        base = Path(os.environ["IFOOD_TESTE_BASE"]) / sufixo
        schema = os.environ["IFOOD_TESTE_SCHEMA"]
    else:
        base, schema = tmp_path / sufixo, "default"
    amb = Ambiente(base=base, schema=schema, sufixo=sufixo)
    yield amb
    # Remove somente o que o próprio teste criou (nomes com sufixo único).
    for tabela in amb.tabelas_criadas:
        spark.sql(f"DROP TABLE IF EXISTS {tabela}")
    shutil.rmtree(base, ignore_errors=True)
