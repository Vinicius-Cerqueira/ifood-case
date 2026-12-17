"""Configuração do pipeline e leitura do manifesto de versões aprovadas.

O manifesto é a fonte de verdade sobre qual conteúdo (SHA-256) de cada arquivo
está vigente. O pipeline só lê o manifesto; aprovar uma versão é uma alteração
humana, revisada e versionada no repositório.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

STATUS_VALIDOS = {"pendente", "aprovado"}
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class PublicacaoBloqueada(Exception):
    """Interrompe a execução antes de publicar. Carrega todos os motivos encontrados."""

    def __init__(self, motivos: list[str]):
        self.motivos = list(motivos)
        super().__init__("Publicação bloqueada:\n- " + "\n- ".join(self.motivos))


@dataclass(frozen=True)
class EntradaManifesto:
    arquivo: str
    url: str
    bytes: int | None
    sha256: str
    status: str

    @property
    def aprovado(self) -> bool:
        return self.status == "aprovado"


@dataclass(frozen=True)
class Config:
    manifesto: str
    landing: str
    bronze: str
    silver: str
    gold: str
    publicacoes: str
    rejeicoes: str
    inicio: date
    fim: date
    prefixo_arquivo: str = "yellow_tripdata_"

    def __post_init__(self):
        if self.inicio.day != 1 or self.fim.day != 1 or self.inicio >= self.fim:
            raise ValueError("A janela deve começar e terminar no dia 1 e ter inicio < fim.")

    def meses(self) -> list[str]:
        """Meses de embarque da janela [inicio, fim), no formato AAAA-MM."""
        meses, ano, mes = [], self.inicio.year, self.inicio.month
        while date(ano, mes, 1) < self.fim:
            meses.append(f"{ano:04d}-{mes:02d}")
            ano, mes = (ano + 1, 1) if mes == 12 else (ano, mes + 1)
        return meses

    def arquivos_esperados(self) -> list[str]:
        return [f"{self.prefixo_arquivo}{m}.parquet" for m in self.meses()]


def carregar_config(caminho: str | Path, raiz: str | Path | None = None) -> Config:
    caminho = Path(caminho)
    raiz = Path(raiz) if raiz else caminho.resolve().parent.parent
    dados = json.loads(caminho.read_text(encoding="utf-8"))
    tabelas = dados["tabelas"]
    manifesto = Path(dados["manifesto"])
    return Config(
        manifesto=str(manifesto if manifesto.is_absolute() else raiz / manifesto),
        landing=dados["landing"],
        bronze=tabelas["bronze"],
        silver=tabelas["silver"],
        gold=tabelas["gold"],
        publicacoes=tabelas["publicacoes"],
        rejeicoes=tabelas["rejeicoes"],
        inicio=date.fromisoformat(dados["janela"]["inicio"]),
        fim=date.fromisoformat(dados["janela"]["fim"]),
        prefixo_arquivo=dados.get("prefixo_arquivo", "yellow_tripdata_"),
    )


def carregar_manifesto(caminho: str | Path) -> list[EntradaManifesto]:
    """Lê e valida o manifesto. Formato inválido interrompe a execução."""
    dados = json.loads(Path(caminho).read_text(encoding="utf-8"))
    entradas, vistos = [], set()
    for item in dados["arquivos"]:
        entrada = EntradaManifesto(
            arquivo=item["arquivo"],
            url=item["url"],
            bytes=item.get("bytes"),
            sha256=item["sha256"].lower(),
            status=item["status"],
        )
        if entrada.arquivo in vistos:
            raise ValueError(f"Arquivo repetido no manifesto: {entrada.arquivo}")
        if not _SHA256.match(entrada.sha256):
            raise ValueError(f"SHA-256 inválido no manifesto para {entrada.arquivo}")
        if entrada.status not in STATUS_VALIDOS:
            raise ValueError(f"Status inválido no manifesto para {entrada.arquivo}: {entrada.status}")
        vistos.add(entrada.arquivo)
        entradas.append(entrada)
    return entradas
