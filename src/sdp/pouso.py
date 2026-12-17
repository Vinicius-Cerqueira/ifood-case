"""Portão de hash da versão SDP: primeira tarefa do job, antes da atualização do pipeline.

Reaproveita a etapa de pouso do lote (batch.ingestao.pousar_versao): baixa cada arquivo da
janela, confere tamanho e SHA-256 com o manifesto e guarda só a versão aprovada no caminho
landing/<arquivo>/sha256_<hash>/<arquivo>. Hash divergente ou pendente fica fora do landing e
vai para controle_rejeicoes. Qualquer bloqueio falha a tarefa, e o job não atualiza o pipeline.

Diferença para o lote: aqui não há inserção na Bronze; quem insere é o Auto Loader, dentro do
pipeline, lendo apenas os diretórios das versões pousadas (as que conferiram com o hash aprovado).
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import SparkSession

from batch.config import Config, PublicacaoBloqueada, carregar_config, carregar_manifesto
from batch.ingestao import ResultadoPouso, pousar_versao, registrar_rejeicoes

log = logging.getLogger(__name__)


def pousar_aprovadas(spark: SparkSession, cfg: Config) -> list[ResultadoPouso]:
    manifesto = {e.arquivo: e for e in carregar_manifesto(cfg.manifesto)}
    bloqueios, rejeicoes, pousados = [], [], []
    try:
        for arquivo in cfg.arquivos_esperados():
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
            pousados.append(pouso)
    finally:
        # Grava as rejeições já detectadas mesmo que outro arquivo falhe com erro inesperado.
        if rejeicoes:
            registrar_rejeicoes(spark, cfg.rejeicoes, rejeicoes)
    if bloqueios:
        raise PublicacaoBloqueada(bloqueios)
    return pousados


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = SparkSession.builder.getOrCreate()
    log.info("spark.version=%s", spark.version)
    for pouso in pousar_aprovadas(spark, carregar_config(args.config)):
        log.info("pousado: %s sha256=%s linhas=%s caminho=%s", pouso.arquivo, pouso.sha256_obtido,
                 pouso.linhas_arquivo, pouso.caminho)
