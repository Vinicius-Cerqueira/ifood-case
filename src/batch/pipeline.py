"""Orquestração em lote: landing -> Bronze -> Silver -> validação -> registro -> Gold -> confirmação.

Qualquer bloqueio interrompe antes de tocar a Gold; a Gold continua apontando para a
última versão validada da Silver.

Uso: python -m batch.pipeline --config config/pipeline.json   (com src/ no PYTHONPATH)
"""

from __future__ import annotations

import argparse
import logging
import uuid

from pyspark.sql import SparkSession

from batch.config import Config, PublicacaoBloqueada, carregar_config, carregar_manifesto
from batch.ingestao import ingerir_bronze, pousar_versao, registrar_rejeicoes
from batch.publicacao import publicar_gold, registrar_evento, validar_publicacao
from batch.silver import reconstruir_silver

log = logging.getLogger(__name__)


def executar(spark: SparkSession, cfg: Config, id_execucao: str | None = None) -> dict:
    id_execucao = id_execucao or uuid.uuid4().hex
    manifesto = {e.arquivo: e for e in carregar_manifesto(cfg.manifesto)}
    esperados = cfg.arquivos_esperados()
    for fora in sorted(set(manifesto) - set(esperados)):
        log.warning("Entrada do manifesto fora da janela ignorada: %s", fora)

    bloqueios, rejeicoes, aprovadas, inseridas, linhas_origem = [], [], [], [], {}
    try:
        for arquivo in esperados:
            entrada = manifesto.get(arquivo)
            if entrada is None:
                bloqueios.append(f"{arquivo}: lote ausente do manifesto")
                continue
            pouso = pousar_versao(entrada, cfg.landing)
            if pouso.bloqueio:
                bloqueios.append(pouso.bloqueio)
                if pouso.rejeicao:
                    rejeicoes.append(pouso.rejeicao)
                continue
            if ingerir_bronze(spark, cfg, arquivo, pouso.sha256_obtido, pouso.caminho):
                inseridas.append(arquivo)
            aprovadas.append((arquivo, pouso.sha256_obtido))
            linhas_origem[(arquivo, pouso.sha256_obtido)] = pouso.linhas_arquivo
    finally:
        # Grava as rejeições já detectadas mesmo que outro arquivo falhe com erro inesperado.
        if rejeicoes:
            registrar_rejeicoes(spark, cfg.rejeicoes, rejeicoes)
    if bloqueios:
        raise PublicacaoBloqueada(bloqueios)

    versao_silver = reconstruir_silver(spark, cfg, aprovadas)
    lotes = validar_publicacao(spark, cfg, aprovadas, versao_silver, linhas_origem)
    registrar_evento(spark, cfg, "validada", id_execucao, versao_silver, lotes=lotes)
    versao_publicada, versao_gold = publicar_gold(spark, cfg)
    registrar_evento(spark, cfg, "publicada", id_execucao, versao_publicada, versao_gold=versao_gold)
    return {
        "id_execucao": id_execucao,
        "bronze_inseridas": inseridas,
        "versao_silver": versao_silver,
        "versao_silver_publicada": versao_publicada,
        "versao_gold": versao_gold,
        "lotes": lotes,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = SparkSession.builder.getOrCreate()
    log.info("spark.version=%s", spark.version)
    try:
        resultado = executar(spark, carregar_config(args.config))
    except PublicacaoBloqueada as erro:
        log.error("%s", erro)
        raise
    log.info("Publicação concluída: %s", resultado)


if __name__ == "__main__":
    main()
