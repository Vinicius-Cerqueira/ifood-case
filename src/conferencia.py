"""Apoio à conferência de aceite (validacao/conferir_aceite.py), separado para ser testado.

- Conferencia: registra critérios e detalhes, grava o JSON de resultado e só depois encerra
  com erro quando algum critério diverge. O job termina como falho e o resultado fica gravado.
- Horário de embarque: histogramas por data e hora no Spark e no pyarrow. A Bronze guarda
  também versões substituídas, por isso o lado Spark recebe só as versões aprovadas.
- Idempotência: só compara execuções com o mesmo conjunto de entradas. Uma correção aprovada
  muda a Silver e a Gold de propósito; a comparação vale para o trecho final de execuções com
  as mesmas entradas da última.

Spark, pyarrow e numpy são importados dentro das funções: o registro dos critérios funciona
só com a biblioteca padrão.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from typing import Callable, Hashable, Sequence, TypeVar

T = TypeVar("T")


class Conferencia:
    def __init__(self, **cabecalho):
        self.resultado = {**cabecalho, "criterios": [], "detalhes": {}}

    def criterio(self, nome: str, referencia, observado, bate: bool | None = None) -> bool:
        bate = (referencia == observado) if bate is None else bate
        self.resultado["criterios"].append(
            {"criterio": nome, "referencia": str(referencia), "observado": str(observado), "bate": bool(bate)})
        print(f"[{'OK' if bate else 'DIVERGE'}] {nome}: referência {referencia} | observado {observado}")
        return bool(bate)

    def detalhe(self, nome: str, valor) -> None:
        self.resultado["detalhes"][nome] = valor
        print(f"--- {nome}")
        for linha in valor if isinstance(valor, list) else [valor]:
            print("   ", linha)

    def divergentes(self) -> list[str]:
        return [c["criterio"] for c in self.resultado["criterios"] if not c["bate"]]

    def finalizar(self, saida: str | None = None) -> None:
        """Grava o resultado em `saida` (se informado) e depois encerra com erro se algo divergiu."""
        divergentes = self.divergentes()
        self.resultado["divergentes"] = divergentes
        print(f"critérios: {len(self.resultado['criterios'])}; divergentes: {len(divergentes)}")
        if saida:
            pasta = os.path.dirname(saida)
            if pasta:
                os.makedirs(pasta, exist_ok=True)
            with open(saida, "w", encoding="utf-8") as fh:
                json.dump(self.resultado, fh, ensure_ascii=False, indent=2, default=str)
            print(f"resultado gravado em {saida}")
        if divergentes:
            raise SystemExit(f"critérios divergentes: {divergentes}")


# ---------------------------------------------------------------- horário de embarque


SEM_EMBARQUE = "(sem embarque)"


def histograma_pyarrow(caminho: str) -> dict[str, int]:
    """Contagem por 'AAAA-MM-DD HH' do relógio gravado no Parquet, sem conversão de fuso.

    Embarques nulos ficam num balde próprio, SEM_EMBARQUE, nos dois lados da comparação.
    """
    import numpy as np
    import pyarrow.parquet as pq

    coluna = pq.read_table(caminho, columns=["tpep_pickup_datetime"]).column(0)
    assert coluna.type.tz is None, f"timestamp com fuso em {caminho}"
    por_hora = {"s": 3_600, "ms": 3_600_000, "us": 3_600_000_000, "ns": 3_600_000_000_000}[coluna.type.unit]
    valores = coluna.drop_null().cast("int64").to_numpy(zero_copy_only=False)
    baldes, contagens = np.unique(np.floor_divide(valores, por_hora), return_counts=True)
    epoca = datetime(1970, 1, 1)
    hist = {(epoca + timedelta(hours=int(b))).strftime("%Y-%m-%d %H"): int(c) for b, c in zip(baldes, contagens)}
    if coluna.null_count:
        hist[SEM_EMBARQUE] = int(coluna.null_count)
    return hist


def histograma_spark(spark, df, fuso: str) -> dict[str, dict[str, int]]:
    """Contagem por arquivo e 'AAAA-MM-DD HH' com o fuso de sessão informado (restaurado no fim)."""
    from pyspark.sql import functions as F

    anterior = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", fuso)
    try:
        linhas = (df.groupBy("arquivo_origem", F.date_format("tpep_pickup_datetime", "yyyy-MM-dd HH").alias("h"))
                  .count().collect())
    finally:
        spark.conf.set("spark.sql.session.timeZone", anterior)
    por_arquivo: dict[str, dict[str, int]] = {}
    for r in linhas:
        por_arquivo.setdefault(r["arquivo_origem"], {})[r["h"] or SEM_EMBARQUE] = r["count"]
    return por_arquivo


def comparar_histogramas(referencias: dict[str, dict[str, int]],
                         spark_por_fuso: dict[str, dict[str, dict[str, int]]]) -> list[dict]:
    """Uma linha por arquivo e fuso, com os baldes de data e hora em que Spark e pyarrow diferem."""
    comparacao = []
    for arquivo, referencia in referencias.items():
        for fuso, hist in spark_por_fuso.items():
            observado = hist.get(arquivo, {})
            diferentes = sorted(k for k in set(referencia) | set(observado) if referencia.get(k) != observado.get(k))
            comparacao.append({"arquivo": arquivo, "fuso_sessao": fuso, "baldes_data_hora": len(referencia),
                               "linhas": sum(referencia.values()), "baldes_diferentes": len(diferentes),
                               "exemplos_diferentes": diferentes[:5]})
    return comparacao


# ---------------------------------------------------------------- janela


def fora_da_janela(df, cfg) -> int:
    """Linhas sem embarque ou com embarque fora de [inicio, fim)."""
    from pyspark.sql import functions as F

    from batch.silver import filtro_janela

    return df.where(~F.coalesce(filtro_janela(cfg), F.lit(False))).count()


# ---------------------------------------------------------------- idempotência


def entradas_do_lote(eventos) -> dict[str, frozenset | None]:
    """id_execucao -> conjunto de (arquivo_origem, sha256) do evento 'validada' da execução.

    None quando o evento não traz os lotes: as entradas ficam desconhecidas e a execução não
    entra em nenhuma comparação.
    """
    entradas: dict[str, frozenset | None] = {}
    for e in eventos:
        if e["evento"] != "validada":
            continue
        lotes = json.loads(e["lotes"]) if e["lotes"] else None
        entradas[e["id_execucao"]] = (
            None if lotes is None else frozenset((l["arquivo_origem"], l["sha256"]) for l in lotes))
    return entradas


def entradas_do_sdp(atualizacao: dict) -> frozenset | None:
    """Entradas da Bronze, uma por versão pousada. Sem fluxos registrados não há par comprovado."""
    return frozenset(f for f in atualizacao["fluxos"] if f.startswith("bronze_")) or None


def par_idempotencia(execucoes: Sequence[T], entradas: Callable[[T], Hashable | None]) -> tuple[T, T] | None:
    """Primeira e última execução do maior trecho final com as mesmas entradas da última.

    None quando esse trecho tem uma só execução ou as entradas da última são desconhecidas.
    """
    if not execucoes:
        return None
    alvo = entradas(execucoes[-1])
    if alvo is None:
        return None
    inicio = len(execucoes) - 1
    while inicio > 0 and entradas(execucoes[inicio - 1]) == alvo:
        inicio -= 1
    if inicio == len(execucoes) - 1:
        return None
    return execucoes[inicio], execucoes[-1]


def diferenca_versoes(spark, tabela: str, versao_a: int, versao_b: int) -> tuple[int, int]:
    """Linhas de A que faltam em B e de B que faltam em A (EXCEPT ALL nos dois sentidos)."""
    a = spark.sql(f"SELECT * FROM {tabela} VERSION AS OF {int(versao_a)}")
    b = spark.sql(f"SELECT * FROM {tabela} VERSION AS OF {int(versao_b)}")
    return a.exceptAll(b).count(), b.exceptAll(a).count()
