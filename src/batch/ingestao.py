"""Landing e Bronze.

Fluxo por arquivo:
1. baixa para um arquivo temporário calculando o SHA-256 em streaming;
2. compara tamanho e hash com o manifesto;
3. hash aprovado: move para um caminho próprio da versão (o hash faz parte do caminho)
   e insere na Bronze, se aquela versão ainda não estiver lá;
4. hash não aprovado (divergente ou pendente): o arquivo fica fora da Bronze, o evento vai
   para um registro só de inserções e a publicação é bloqueada;
5. arquivo indisponível na origem: tratado como lote ausente (bloqueia).

A Bronze só recebe inserções (tabela com delta.appendOnly=true). Reenviar um arquivo
idêntico não insere nada, porque a chave (arquivo_origem, sha256) já existe.

A Bronze é conformada (tipos sem perda e nome único airport_fee); a cópia fiel à origem é
o arquivo pousado no Volume.
"""

from __future__ import annotations

import hashlib
import logging
import os
import shutil
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from batch.config import Config, EntradaManifesto, PublicacaoBloqueada

log = logging.getLogger(__name__)

BLOCO = 8 * 1024 * 1024
MAIOR_INTEIRO_EXATO_EM_DOUBLE = 2**53

# Esquema da Bronze: tipos que representam sem perda todos os meses.
# passenger_count e RatecodeID chegam como DOUBLE em janeiro; nos demais meses, inteiros
# viram DOUBLE com conferência de exatidão (|x| <= 2^53). A conversão para inteiro é
# responsabilidade da Silver.
COLUNAS_BRONZE: dict[str, str] = {
    "VendorID": "BIGINT",
    "tpep_pickup_datetime": "TIMESTAMP_NTZ",
    "tpep_dropoff_datetime": "TIMESTAMP_NTZ",
    "passenger_count": "DOUBLE",
    "trip_distance": "DOUBLE",
    "RatecodeID": "DOUBLE",
    "store_and_fwd_flag": "STRING",
    "PULocationID": "BIGINT",
    "DOLocationID": "BIGINT",
    "payment_type": "BIGINT",
    "fare_amount": "DOUBLE",
    "extra": "DOUBLE",
    "mta_tax": "DOUBLE",
    "tip_amount": "DOUBLE",
    "tolls_amount": "DOUBLE",
    "improvement_surcharge": "DOUBLE",
    "total_amount": "DOUBLE",
    "congestion_surcharge": "DOUBLE",
    "airport_fee": "DOUBLE",
}
COLUNAS_OBRIGATORIAS = [
    "VendorID", "passenger_count", "total_amount", "tpep_pickup_datetime", "tpep_dropoff_datetime",
]
COLUNAS_LINHAGEM = {"arquivo_origem": "STRING", "sha256": "STRING", "ingerido_em": "TIMESTAMP"}

_INTEIROS = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
_FRACIONARIOS = (T.FloatType, T.DoubleType)


@dataclass(frozen=True)
class ResultadoPouso:
    arquivo: str
    sha256_obtido: str
    bytes_obtidos: int
    caminho: str | None  # caminho da versão no landing; None quando bloqueado
    bloqueio: str | None = None
    linhas_arquivo: int | None = None  # num_rows dos metadados do Parquet pousado
    rejeicao: dict | None = None  # evento de hash não aprovado, para o registro


# ---------------------------------------------------------------- landing


def caminho_versao(landing: str, arquivo: str, sha256: str) -> str:
    nome = arquivo.removesuffix(".parquet")
    return f"{landing}/{nome}/sha256_{sha256}/{arquivo}"


def sha256_arquivo(caminho: str) -> str:
    h = hashlib.sha256()
    with open(caminho, "rb") as fh:
        for bloco in iter(lambda: fh.read(BLOCO), b""):
            h.update(bloco)
    return h.hexdigest()


def baixar_com_hash(url: str, destino: str, timeout: int = 300) -> tuple[int, str]:
    """Baixa `url` para `destino` calculando o SHA-256 em streaming. Retorna (bytes, sha256)."""
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    h, total = hashlib.sha256(), 0
    req = urllib.request.Request(url, headers={"User-Agent": "ifood-case-batch/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp, open(destino, "wb") as saida:
        esperado = resp.headers.get("Content-Length") if hasattr(resp, "headers") else None
        for bloco in iter(lambda: resp.read(BLOCO), b""):
            h.update(bloco)
            saida.write(bloco)
            total += len(bloco)
    if esperado is not None and int(esperado) != total:
        raise IOError(f"Download incompleto de {url}: {total} de {esperado} bytes")
    return total, h.hexdigest()


def tratar_hash_nao_aprovado(entrada: EntradaManifesto, sha256_obtido: str, bytes_obtidos: int,
                             caminho_tmp: str) -> ResultadoPouso:
    """Arquivo cujo hash não está aprovado (divergente ou pendente) fica fora da Bronze.

    Descarta o temporário, bloqueia a publicação e devolve o evento para o registro de
    rejeições. Nada na Bronze, Silver ou Gold muda por causa dele.
    """
    if os.path.exists(caminho_tmp):
        os.remove(caminho_tmp)
    if not entrada.aprovado:
        motivo = (f"{entrada.arquivo}: versão com status '{entrada.status}' no manifesto "
                  f"(hash obtido {sha256_obtido}, {bytes_obtidos} bytes); aguarda aprovação")
    else:
        motivo = (f"{entrada.arquivo}: hash obtido {sha256_obtido} ({bytes_obtidos} bytes) diverge do "
                  f"aprovado {entrada.sha256} ({entrada.bytes} bytes); aguarda aprovação da nova versão")
    log.warning(motivo)
    rejeicao = {
        "arquivo": entrada.arquivo,
        "url": entrada.url,
        "sha256_esperado": entrada.sha256,
        "sha256_recebido": sha256_obtido,
        "bytes_esperados": entrada.bytes,
        "bytes_recebidos": bytes_obtidos,
        "status_manifesto": entrada.status,
    }
    return ResultadoPouso(entrada.arquivo, sha256_obtido, bytes_obtidos, None, motivo, rejeicao=rejeicao)


def registrar_rejeicoes(spark: SparkSession, tabela: str, rejeicoes: list[dict]) -> None:
    """Registro só de inserções dos arquivos recusados. Não alimenta Silver nem Gold."""
    esquema = ("arquivo STRING, url STRING, sha256_esperado STRING, sha256_recebido STRING, "
               "bytes_esperados BIGINT, bytes_recebidos BIGINT, status_manifesto STRING")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {tabela} ({esquema}, detectado_em TIMESTAMP) "
        "USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')"
    )
    colunas = ["arquivo", "url", "sha256_esperado", "sha256_recebido", "bytes_esperados",
               "bytes_recebidos", "status_manifesto"]
    (spark.createDataFrame([tuple(r[c] for c in colunas) for r in rejeicoes], esquema)
     .withColumn("detectado_em", F.current_timestamp())
     .write.mode("append").saveAsTable(tabela))


def pousar_versao(entrada: EntradaManifesto, landing: str) -> ResultadoPouso:
    """Baixa o arquivo, confere com o manifesto e guarda a versão aprovada em caminho próprio."""
    tmp = f"{landing}/_tmp/{uuid.uuid4().hex}.part"
    try:
        try:
            n_bytes, sha = baixar_com_hash(entrada.url, tmp)
        except urllib.error.URLError as erro:  # inclui HTTPError
            motivo = f"{entrada.arquivo}: lote ausente: indisponível na origem ({entrada.url}): {erro}"
            log.warning(motivo)
            return ResultadoPouso(entrada.arquivo, "", 0, None, motivo)
        confere = entrada.aprovado and sha == entrada.sha256 and entrada.bytes in (None, n_bytes)
        if not confere:
            return tratar_hash_nao_aprovado(entrada, sha, n_bytes, tmp)

        destino = caminho_versao(landing, entrada.arquivo, sha)
        if os.path.exists(destino):
            existente = sha256_arquivo(destino)
            if existente != sha:
                raise IOError(f"Arquivo no landing corrompido: {destino} tem hash {existente}")
            os.remove(tmp)
        else:
            os.makedirs(os.path.dirname(destino), exist_ok=True)
            shutil.move(tmp, destino)
        linhas = pq.ParquetFile(destino).metadata.num_rows
        return ResultadoPouso(entrada.arquivo, sha, n_bytes, destino, linhas_arquivo=linhas)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


# ---------------------------------------------------------------- bronze


@dataclass(frozen=True)
class ConversaoBronze:
    destino: str  # coluna da Bronze
    origem: str | None  # coluna no arquivo (None: ausente, vira NULL)
    tipo: str
    conferir_exatidao: bool  # inteiro que vira DOUBLE: exige |x| <= 2^53


def planejar_conformacao(esquema: T.StructType, ignorar: tuple[str, ...] = ()) -> list[ConversaoBronze]:
    """Decide, só pelo esquema do arquivo, como cada coluna chega à Bronze (sem ler dados).

    Bloqueia: coluna não prevista, coluna obrigatória ausente, colunas que diferem só na caixa,
    timestamp com fuso e fracionário onde se espera inteiro. Usado pelo lote e pelo SDP.
    """
    por_nome = {}
    for campo in esquema.fields:
        if campo.name in ignorar:
            continue
        chave = campo.name.lower()
        if chave in por_nome:
            raise PublicacaoBloqueada([f"colunas que diferem só na caixa: {campo.name}"])
        por_nome[chave] = campo

    previstas = {c.lower() for c in COLUNAS_BRONZE}
    motivos = [f"coluna não prevista: {c.name}" for k, c in por_nome.items() if k not in previstas]
    motivos += [f"coluna obrigatória ausente: {c}" for c in COLUNAS_OBRIGATORIAS if c.lower() not in por_nome]

    plano = []
    for nome, tipo in COLUNAS_BRONZE.items():
        campo = por_nome.get(nome.lower())
        if campo is None:
            plano.append(ConversaoBronze(nome, None, tipo, False))
            continue
        origem = campo.dataType
        exatidao = False
        if tipo == "BIGINT" and isinstance(origem, _INTEIROS):
            pass
        elif tipo == "DOUBLE" and isinstance(origem, _FRACIONARIOS):
            pass
        elif tipo == "DOUBLE" and isinstance(origem, _INTEIROS):
            exatidao = True
        elif tipo == "TIMESTAMP_NTZ" and isinstance(origem, T.TimestampNTZType):
            pass
        elif tipo == "STRING" and isinstance(origem, T.StringType):
            pass
        else:
            motivos.append(f"tipo incompatível em {campo.name}: {origem.simpleString()} -> {tipo.lower()}")
            continue
        plano.append(ConversaoBronze(nome, campo.name, tipo, exatidao))

    if motivos:
        raise PublicacaoBloqueada(motivos)
    return plano


def conformar_bronze(df: DataFrame) -> DataFrame:
    """Leva o arquivo ao esquema da Bronze apenas com conversões sem perda.

    Bloqueia: coluna não prevista, coluna obrigatória ausente, timestamp com fuso,
    fracionário onde se espera inteiro e inteiro fora da faixa exata do DOUBLE.
    """
    plano = planejar_conformacao(df.schema)
    selecao = [
        (F.lit(None) if c.origem is None else F.col(f"`{c.origem}`")).cast(c.tipo).alias(c.destino)
        for c in plano
    ]
    conferir_exatidao = [c.origem for c in plano if c.conferir_exatidao]

    if conferir_exatidao:
        contagens = df.agg(*[
            F.sum(F.when(F.abs(F.col(f"`{c}`")) > MAIOR_INTEIRO_EXATO_EM_DOUBLE, 1).otherwise(0)).alias(c)
            for c in conferir_exatidao
        ]).first().asDict()
        fora = [f"{c}: {n} valores sem representação exata em DOUBLE" for c, n in contagens.items() if n]
        if fora:
            raise PublicacaoBloqueada(fora)

    return df.select(*selecao)


def garantir_tabela_bronze(spark: SparkSession, tabela: str) -> None:
    colunas = {**COLUNAS_BRONZE, **COLUNAS_LINHAGEM}
    ddl = ", ".join(f"`{c}` {t}" for c, t in colunas.items())
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {tabela} ({ddl}) USING DELTA "
        "TBLPROPERTIES ('delta.appendOnly' = 'true')"
    )


def versao_na_bronze(spark: SparkSession, tabela: str, arquivo: str, sha256: str) -> bool:
    return bool(
        spark.table(tabela)
        .where((F.col("arquivo_origem") == arquivo) & (F.col("sha256") == sha256))
        .limit(1).count()
    )


def ingerir_bronze(spark: SparkSession, cfg: Config, arquivo: str, sha256: str, caminho: str) -> bool:
    """Insere a versão na Bronze. Retorna False quando ela já existia (nada inserido).

    Conferir e inserir não é atômico: duas execuções simultâneas podem inserir o mesmo lote.
    A trava existe só no agendador: os jobs do bundle (databricks.yml) têm max_concurrent_runs=1,
    o que impede duas execuções do mesmo job, mas não uma chamada direta a esta função nem
    outro job apontando para as mesmas tabelas. Nesses casos a validação de publicação detecta
    a duplicata (contagem diferente do num_rows do Parquet ou mais de um ingerido_em no lote).
    """
    garantir_tabela_bronze(spark, cfg.bronze)
    if versao_na_bronze(spark, cfg.bronze, arquivo, sha256):
        log.info("Bronze já contém %s (%s); nada inserido", arquivo, sha256)
        return False
    linhas = (
        conformar_bronze(spark.read.parquet(caminho))
        .withColumn("arquivo_origem", F.lit(arquivo))
        .withColumn("sha256", F.lit(sha256))
        .withColumn("ingerido_em", F.current_timestamp())
    )
    linhas.select(*COLUNAS_BRONZE, *COLUNAS_LINHAGEM).write.mode("append").saveAsTable(cfg.bronze)
    log.info("Bronze recebeu %s (%s)", arquivo, sha256)
    return True
