"""Testes da versão SDP (src/sdp).

Unitários, sem pipeline: as funções de src/sdp/transformacoes.py e o pouso de src/sdp/pouso.py
sobre dados pequenos.

Ponta a ponta: o pipeline de testes do bundle (sdp_testes) é atualizado de verdade, pela API
de pipelines, sobre arquivos pequenos no Volume de testes. Só rodam quando a variável
IFOOD_SDP_PIPELINE_TESTE traz o id do pipeline. O pipeline lê a configuração de um caminho fixo
(ifood.config na especificação dele), que cada teste reescreve antes de atualizar, com nomes de
tabela próprios do teste: a Bronze só aceita inserção e não é reiniciada entre testes.

Os resultados esperados estão escritos à mão a partir das linhas de cada cenário.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import time
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

import batch.ingestao
from batch.config import Config, PublicacaoBloqueada, carregar_config, carregar_manifesto
from batch.ingestao import caminho_versao, conformar_bronze
from batch.metricas import media_mensal, passageiros_por_hora, totais_mensais
from batch.pipeline import executar
from conftest import corrida
from sdp import transformacoes as tr
from sdp.pouso import pousar_aprovadas
from test_cenarios import _RespostaTruncada

JAN, FEV, MAR, ABR = (f"yellow_tripdata_2023-{m:02d}.parquet" for m in (1, 2, 3, 4))
SEM_HASH = "0" * 64
CONTRATO_GOLD = [
    ("VendorID", "bigint"), ("passenger_count", "bigint"), ("total_amount", "double"),
    ("tpep_pickup_datetime", "timestamp_ntz"), ("tpep_dropoff_datetime", "timestamp_ntz"),
]


def _sha(caminho: Path) -> str:
    return hashlib.sha256(Path(caminho).read_bytes()).hexdigest()


def _linhas(spark, tabela: str) -> list[tuple]:
    """Conteúdo da tabela como multiconjunto ordenado (para comparar antes e depois)."""
    return sorted(tuple(str(v) for v in r) for r in spark.table(tabela).collect())


def _sem_diferenca(a, b) -> tuple[int, int]:
    return a.exceptAll(b).count(), b.exceptAll(a).count()


@contextlib.contextmanager
def _fuso(spark, fuso: str):
    anterior = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", fuso)
    try:
        yield
    finally:
        spark.conf.set("spark.sql.session.timeZone", anterior)


# ================================================================ unitários


# 1. Conformação da Bronze igual à do lote -------------------------------------------------


@pytest.mark.parametrize("estilo", ["janeiro", "padrao"])
def test_conformacao_sdp_igual_ao_lote(spark, ambiente, estilo):
    mes = "2023-01" if estilo == "janeiro" else "2023-02"
    caminho = ambiente.fonte(mes, [
        corrida(f"{mes}-05 10:00:00", 10.0, passageiros=2, ratecode=1, taxa_aeroporto=1.25),
        corrida(f"{mes}-06 11:00:00", 7.0, passageiros=None, ratecode=None),
    ], estilo=estilo)
    origem = spark.read.parquet(str(caminho))
    arquivo = f"yellow_tripdata_{mes}.parquet"

    sdp = tr.conformar_fluxo(origem, arquivo, SEM_HASH).drop("ingerido_em")
    lote = (conformar_bronze(origem).withColumn("arquivo_origem", F.lit(arquivo))
            .withColumn("sha256", F.lit(SEM_HASH)))
    assert sdp.dtypes == lote.dtypes
    assert _sem_diferenca(sdp, lote) == (0, 0)
    assert sdp.count() == 2
    assert [c for c in sdp.columns if c.lower() == "airport_fee"] == ["airport_fee"]


def test_conformacao_sdp_bloqueia_inteiro_inexato_e_dado_resgatado(spark, ambiente):
    inexato = ambiente.fonte("2023-02", [corrida("2023-02-05 10:00:00", 1.0, passageiros=2**53 + 1)])
    with pytest.raises(Exception, match="passenger_count sem representa"):
        tr.conformar_fluxo(spark.read.parquet(str(inexato)), FEV, SEM_HASH).collect()

    # O Auto Loader acrescenta _rescued_data; vazio passa, preenchido interrompe o fluxo.
    origem = spark.read.parquet(str(ambiente.fonte("2023-03", [corrida("2023-03-05 10:00:00", 1.0)])))
    vazio = origem.withColumn(tr.COLUNA_RESGATE, F.lit(None).cast("string"))
    assert tr.conformar_fluxo(vazio, MAR, SEM_HASH).count() == 1
    resgatado = origem.withColumn(tr.COLUNA_RESGATE, F.lit('{"coluna_nova": 1}'))
    with pytest.raises(Exception, match="dado fora do esquema inferido"):
        tr.conformar_fluxo(resgatado, MAR, SEM_HASH).collect()


# 2. Silver bloqueia valor não inteiro ------------------------------------------------------


def test_silver_sdp_bloqueia_valor_nao_inteiro(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-02-01")
    caminho = ambiente.fonte("2023-01", [corrida("2023-01-10 08:00:00", 10.0, passageiros=1.5)], estilo="janeiro")
    bronze = tr.conformar_fluxo(spark.read.parquet(str(caminho)), JAN, SEM_HASH)
    with pytest.raises(Exception, match="passenger_count: valor n"):
        tr.silver_de(bronze, [(JAN, SEM_HASH)], cfg).collect()


# 3. Regras de validação por lote e trava da Gold ------------------------------------------

ESQUEMA_LOTE = (
    "arquivo_origem STRING, sha256 STRING, VendorID BIGINT, passenger_count BIGINT, total_amount DOUBLE, "
    "tpep_pickup_datetime TIMESTAMP_NTZ, tpep_dropoff_datetime TIMESTAMP_NTZ, ingerido_em TIMESTAMP"
)
H1, H2, H3 = "1" * 64, "2" * 64, "3" * 64
CARGA, CARGA_2 = datetime(2024, 1, 1, 12, 0), datetime(2024, 1, 2, 12, 0)
JANELA = Config(manifesto="", landing="", bronze="", silver="", gold="", publicacoes="", rejeicoes="",
                inicio=date(2023, 1, 1), fim=date(2023, 3, 1))


def _l(arquivo, sha, pickup, total, carga=CARGA):
    p = datetime.fromisoformat(pickup)
    return (arquivo, sha, 1, 1, total, p, p, carga)


BRONZE = [
    _l(JAN, H1, "2023-01-05 10:00:00", 10.0),
    _l(JAN, H1, "2023-01-06 11:00:00", 7.0),
    _l(JAN, H1, "2022-12-31 23:00:00", 100.0),  # fora da janela: fica na Bronze, não na Silver
    _l(FEV, H2, "2023-02-05 10:00:00", 5.0),
]
ESPERADOS = [tr.LoteEsperado(JAN, H1, f"/l/{JAN}", 3), tr.LoteEsperado(FEV, H2, f"/l/{FEV}", 1)]
SEM_EMBARQUE = (JAN, H1, 1, 1, 7.0, None, None, CARGA)  # embarque nulo: fora da janela


def _janela(linhas):
    return [l for l in linhas if date(2023, 1, 1) <= l[5].date() < date(2023, 3, 1)]


def _trocar(linhas, total_de, total_para):
    return [l[:4] + (total_para,) + l[5:] if l[4] == total_de else l for l in linhas]


CASOS_VALIDACAO = {
    "tudo_certo": (BRONZE, _janela(BRONZE), ESPERADOS, {}),
    "lote_ausente": (
        BRONZE[:3], _janela(BRONZE[:3]), [ESPERADOS[0], tr.LoteEsperado(FEV, H2, f"/l/{FEV}", None)],
        {(FEV, H2): ["lote_presente_na_bronze", "uma_carga_por_lote", "bronze_igual_ao_parquet"]},
    ),
    "sem_versao_aprovada": (
        BRONZE, _janela(BRONZE[:3]), [ESPERADOS[0], tr.LoteEsperado(FEV, None, None, None)],
        {(FEV, None): ["versao_aprovada_no_manifesto", "lote_presente_na_bronze", "uma_carga_por_lote",
                       "bronze_igual_ao_parquet"]},
    ),
    "silver_com_versao_nao_aprovada": (
        BRONZE + [_l(FEV, H3, "2023-02-05 10:00:00", 6.0)], _janela(BRONZE),
        [ESPERADOS[0], tr.LoteEsperado(FEV, H3, f"/l/{FEV}", 1)],
        {(FEV, H3): ["contagem_bronze_silver", "soma_bronze_silver"],
         (FEV, H2): ["versao_aprovada_no_manifesto", "bronze_igual_ao_parquet"]},
    ),
    "duas_cargas": (
        BRONZE + [_l(FEV, H2, "2023-02-05 10:00:00", 5.0, CARGA_2)],
        _janela(BRONZE + [_l(FEV, H2, "2023-02-05 10:00:00", 5.0, CARGA_2)]), ESPERADOS,
        {(FEV, H2): ["uma_carga_por_lote", "bronze_igual_ao_parquet"]},
    ),
    "so_a_soma_diverge": (
        BRONZE, _trocar(_janela(BRONZE), 7.0, 8.0), ESPERADOS, {(JAN, H1): ["soma_bronze_silver"]},
    ),
    "contagem_diverge": (
        BRONZE, [l for l in _janela(BRONZE) if l[4] != 7.0], ESPERADOS,
        {(JAN, H1): ["contagem_bronze_silver", "soma_bronze_silver"]},
    ),
    # Uma linha extra altera a contagem. Uma troca de horário pode preservar até a soma.
    "silver_sem_filtro_de_janela": (
        BRONZE, BRONZE, ESPERADOS,
        {(JAN, H1): ["contagem_bronze_silver", "soma_bronze_silver", "silver_na_janela"]},
    ),
    "silver_com_embarque_nulo": (
        BRONZE + [SEM_EMBARQUE], _janela(BRONZE) + [SEM_EMBARQUE],
        [tr.LoteEsperado(JAN, H1, f"/l/{JAN}", 4), ESPERADOS[1]],
        {(JAN, H1): ["contagem_bronze_silver", "soma_bronze_silver", "silver_na_janela"]},
    ),
    # Janeiro continua com 2 linhas e US$ 17. Só o embarque da linha de US$ 7 é inválido.
    "silver_mesma_soma_data_fora": (
        BRONZE, [BRONZE[0], _l(JAN, H1, "1999-12-31 10:00:00", 7.0), BRONZE[3]],
        ESPERADOS, {(JAN, H1): ["silver_na_janela"]},
    ),
    "silver_mesma_soma_data_nula": (
        BRONZE, [BRONZE[0], SEM_EMBARQUE, BRONZE[3]], ESPERADOS, {(JAN, H1): ["silver_na_janela"]},
    ),
}


@pytest.mark.parametrize("caso", list(CASOS_VALIDACAO))
def test_validacao_por_lote_e_trava_da_gold(spark, caso):
    bronze, silver, esperados, reprovados = CASOS_VALIDACAO[caso]
    df_bronze = spark.createDataFrame(bronze, ESQUEMA_LOTE)
    df_silver = spark.createDataFrame(silver, ESQUEMA_LOTE)
    validacao = tr.validacao_por_lote(df_bronze, df_silver, tr.esperados_df(spark, esperados), JANELA)
    assert "linhas_silver_janela" not in validacao.columns

    motivos = {(r["arquivo_origem"], r["sha256"]): list(r["motivos"]) for r in validacao.collect()}
    assert {k: v for k, v in motivos.items() if v} == reprovados
    assert all(v == [] for k, v in motivos.items() if k not in reprovados)

    gold = tr.gold_de(df_silver, tr.liberacao(validacao))
    if not reprovados:
        assert gold.count() == len(silver)
        assert [(c, t) for c, t in gold.dtypes] == CONTRATO_GOLD
    else:
        with pytest.raises(Exception, match="bloqueada pela valida") as erro:
            gold.collect()
        for arquivo, _ in reprovados:
            assert arquivo in str(erro.value)


def test_trava_da_gold_falha_mesmo_com_silver_vazia(spark):
    """A trava não pode sumir quando a Silver está vazia (junção eliminada pelo otimizador)."""
    vazio = spark.createDataFrame([], ESQUEMA_LOTE)
    ausente = [tr.LoteEsperado(JAN, H1, f"/l/{JAN}", None)]
    validacao = tr.validacao_por_lote(vazio, vazio, tr.esperados_df(spark, ausente), JANELA)
    gold = tr.gold_de(vazio, tr.liberacao(validacao))
    with pytest.raises(Exception, match="bloqueada pela valida"):
        gold.collect()
    with pytest.raises(Exception, match="bloqueada pela valida"):
        gold.count()

    # Sem nenhum lote previsto também não libera.
    nenhum = tr.validacao_por_lote(vazio, vazio, tr.esperados_df(spark, []), JANELA)
    with pytest.raises(Exception, match="bloqueada pela valida"):
        tr.gold_de(vazio, tr.liberacao(nenhum)).collect()


# 4. Pouso: só versões aprovadas chegam ao landing do SDP ----------------------------------


def test_pouso_sdp_so_deixa_versao_aprovada_no_landing(spark, ambiente):
    cfg = ambiente.config("2023-01-01", "2023-04-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-05 10:00:00", 5.0)])
    mar = ambiente.fonte("2023-03", [corrida("2023-03-05 10:00:00", 3.0)])
    ambiente.manifestar({"2023-01": jan, "2023-03": mar}, pendentes={"2023-02": fev})
    hash_jan_aprovado = _sha(jan)
    ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 12.0)], estilo="janeiro")  # origem mudou
    hash_jan_recebido = _sha(jan)
    hash_mar = _sha(mar)
    mar.unlink()  # indisponível na origem

    with pytest.raises(PublicacaoBloqueada) as erro:
        pousar_aprovadas(spark, cfg)
    motivos = erro.value.motivos
    assert any(m.startswith(f"{JAN}: hash obtido {hash_jan_recebido}") and "diverge" in m for m in motivos)
    assert any(m.startswith(f"{FEV}: versão com status 'pendente'") for m in motivos)
    assert any(m.startswith(f"{MAR}: lote ausente: indisponível na origem") for m in motivos)
    assert len(motivos) == 3

    for arquivo, sha in ((JAN, hash_jan_recebido), (JAN, hash_jan_aprovado), (FEV, _sha(fev))):
        assert not os.path.exists(os.path.dirname(caminho_versao(cfg.landing, arquivo, sha)))
    rejeicoes = sorted((r["arquivo"], r["status_manifesto"], r["sha256_esperado"], r["sha256_recebido"])
                       for r in spark.table(cfg.rejeicoes).collect())
    assert rejeicoes == [(JAN, "aprovado", hash_jan_aprovado, hash_jan_recebido),
                         (FEV, "pendente", _sha(fev), _sha(fev))]
    assert not spark.catalog.tableExists(cfg.bronze)

    # O pipeline não ganharia fluxo para nenhum desses arquivos: nada aprovado está pousado.
    lotes = tr.lotes_esperados(cfg, carregar_manifesto(cfg.manifesto))
    assert [(l.arquivo, l.sha256, l.linhas_parquet) for l in lotes] == [
        (JAN, hash_jan_aprovado, None), (FEV, None, None), (MAR, hash_mar, None)]
    assert tr.versoes_pousadas(cfg) == []


def test_pouso_sdp_grava_rejeicao_quando_outro_arquivo_falha(spark, ambiente, monkeypatch):
    """Espelha o cenário 13 do lote: o finally de pousar_aprovadas grava a rejeição já detectada."""
    cfg = ambiente.config("2023-01-01", "2023-03-01")
    jan = ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 10.0)], estilo="janeiro")
    fev = ambiente.fonte("2023-02", [corrida("2023-02-05 10:00:00", 5.0)])
    ambiente.manifestar({"2023-01": jan, "2023-02": fev})
    pousar_aprovadas(spark, cfg)
    hash_antigo, hash_fev = _sha(jan), _sha(fev)
    pousadas = [(l.arquivo, l.sha256) for l in tr.versoes_pousadas(cfg)]
    assert pousadas == [(JAN, hash_antigo), (FEV, hash_fev)]

    # Janeiro diverge do aprovado e o download de fevereiro chega incompleto (IOError).
    ambiente.fonte("2023-01", [corrida("2023-01-05 10:00:00", 12.0)], estilo="janeiro")
    hash_novo = _sha(jan)
    conteudo_fev = fev.read_bytes()
    original = batch.ingestao.urllib.request.urlopen

    def urlopen_fevereiro_truncado(req, *args, **kwargs):
        url = req.full_url if hasattr(req, "full_url") else req
        if url.endswith(FEV):
            return _RespostaTruncada(conteudo_fev)
        return original(req, *args, **kwargs)

    monkeypatch.setattr(batch.ingestao.urllib.request, "urlopen", urlopen_fevereiro_truncado)
    with pytest.raises(OSError, match="Download incompleto"):
        pousar_aprovadas(spark, cfg)
    monkeypatch.undo()

    rejeicoes = [(r["arquivo"], r["status_manifesto"], r["sha256_esperado"], r["sha256_recebido"])
                 for r in spark.table(cfg.rejeicoes).collect()]
    assert rejeicoes == [(JAN, "aprovado", hash_antigo, hash_novo)]
    # O landing segue só com as versões pousadas antes; nada da execução que falhou ficou lá.
    assert [(l.arquivo, l.sha256) for l in tr.versoes_pousadas(cfg)] == pousadas
    assert not os.path.exists(os.path.dirname(caminho_versao(cfg.landing, JAN, hash_novo)))
    assert os.listdir(os.path.join(cfg.landing, "_tmp")) == []  # temporários descartados


# ================================================================ ponta a ponta

PIPELINE_TESTE = os.environ.get("IFOOD_SDP_PIPELINE_TESTE")


@dataclass
class Atualizacao:
    id: str
    estado: str
    fluxos: dict[str, str]  # último status de cada fluxo nesta atualização
    erros: list[str]
    segundos: float


def _nome_curto(nome: str | None) -> str:
    return (nome or "").replace("`", "").rsplit(".", 1)[-1]


class PipelineDeTeste:
    """Pipeline sdp_testes do bundle, atualizado pela API de pipelines."""

    def __init__(self, spark, pipeline_id: str):
        from databricks.sdk import WorkspaceClient

        self.spark = spark
        self.w = WorkspaceClient()  # autenticação da própria execução do job
        self.id = pipeline_id
        spec = self.w.pipelines.get(pipeline_id).spec
        self.config_path = spec.configuration["ifood.config"]
        self.schema = f"{spec.catalog}.{spec.schema}"
        self.eventos = f"{spec.event_log.catalog}.{spec.event_log.schema}.{spec.event_log.name}"

    def configurar(self, ambiente, inicio: str, fim: str) -> Config:
        """Grava a configuração que o pipeline lê. Chamar depois de ambiente.config().

        As tabelas do pipeline levam o sufixo do teste e pertencem ao pipeline (não entram na
        limpeza do teste); a de rejeições é escrita pelo pouso e é removida no fim do teste.
        """
        rejeicoes = f"{ambiente.schema}.t{ambiente.sufixo}_rejeicoes_sdp"
        ambiente.tabelas_criadas.append(rejeicoes)
        dados = {
            "manifesto": str(ambiente.manifesto),
            "landing": str(ambiente.base / "landing_sdp"),
            "janela": {"inicio": inicio, "fim": fim},
            "tabelas": {
                "bronze": f"{self.schema}.t{ambiente.sufixo}_sdp_bronze",
                "silver": f"{self.schema}.t{ambiente.sufixo}_sdp_silver",
                "gold": f"{self.schema}.t{ambiente.sufixo}_sdp_gold",
                "publicacoes": self.eventos,
                "rejeicoes": rejeicoes,
            },
        }
        Path(self.config_path).parent.mkdir(parents=True, exist_ok=True)
        Path(self.config_path).write_text(json.dumps(dados), encoding="utf-8")
        return carregar_config(self.config_path)

    def atualizar(self, limite_s: int = 1800) -> Atualizacao:
        inicio = time.time()
        update_id = self.w.pipelines.start_update(self.id, full_refresh=False).update_id
        while True:
            estado = self.w.pipelines.get_update(self.id, update_id).update.state.value
            if estado in ("COMPLETED", "FAILED", "CANCELED"):
                break
            if time.time() - inicio > limite_s:
                self.w.pipelines.stop(self.id)
                raise TimeoutError(f"atualização {update_id} passou de {limite_s} s")
            time.sleep(10)
        segundos = time.time() - inicio
        fluxos, erros = self._eventos(update_id)
        print(f"atualização {update_id}: {estado} em {segundos:.0f} s; fluxos {fluxos}")
        for e in erros:
            print("   erro:", e[:500])
        return Atualizacao(update_id, estado, fluxos, erros, segundos)

    def _eventos(self, update_id: str) -> tuple[dict[str, str], list[str]]:
        filtro = f"origin.update_id = '{update_id}'"
        prazo = time.time() + 180
        while time.time() < prazo:  # o registro de eventos pode chegar um pouco depois do estado final
            fim = self.spark.sql(
                f"SELECT count(*) FROM {self.eventos} WHERE {filtro} AND event_type = 'update_progress' "
                "AND details:update_progress.state IN ('COMPLETED', 'FAILED', 'CANCELED')").first()[0]
            if fim:
                break
            time.sleep(10)
        fluxos = {}  # eventos só de métricas não trazem status e ficam de fora
        for r in self.spark.sql(
                f"SELECT origin.flow_name AS fluxo, details:flow_progress.status AS status FROM {self.eventos} "
                f"WHERE {filtro} AND event_type = 'flow_progress' AND details:flow_progress.status IS NOT NULL "
                "ORDER BY timestamp").collect():
            fluxos[_nome_curto(r["fluxo"])] = r["status"]
        erros = [f"{_nome_curto(r['fluxo'])}: {r['message']} {r['erro']}" for r in self.spark.sql(
            f"SELECT origin.flow_name AS fluxo, message, CAST(error AS STRING) AS erro FROM {self.eventos} "
            f"WHERE {filtro} AND level = 'ERROR' ORDER BY timestamp").collect()]
        return fluxos, erros


@pytest.fixture(scope="module")
def pipeline_sdp(spark):
    if not PIPELINE_TESTE:
        pytest.skip("pipeline SDP de testes não configurado (IFOOD_SDP_PIPELINE_TESTE)")
    return PipelineDeTeste(spark, PIPELINE_TESTE)


# 5. Cinco meses pequenos: regras do lote, mesmo resultado do lote e segunda atualização ---


def test_sdp_ponta_a_ponta_igual_ao_lote(spark, ambiente, pipeline_sdp):
    fontes = {
        "2023-01": ambiente.fonte("2023-01", [
            corrida("2023-01-01 00:00:00", 1.0, taxa_aeroporto=1.25),     # borda inicial: entra
            corrida("2022-12-31 23:59:59", 100.0, taxa_aeroporto=1.25),   # antes do início: fora
            corrida("2023-01-15 12:00:00", 2.0, passageiros=1.0, ratecode=99.0),
            corrida("2023-01-03 10:00:00", 10.0),
            corrida("2023-01-03 10:00:00", 10.0),                         # repetida: sem deduplicação
        ], estilo="janeiro"),
        "2023-02": ambiente.fonte("2023-02", [
            corrida("2023-02-15 12:00:00", 3.0, taxa_aeroporto=2.5),
            corrida("2023-01-31 23:50:00", 3.0),                          # janeiro no arquivo de fevereiro
        ]),
        "2023-03": ambiente.fonte("2023-03", [
            corrida("2023-03-12 02:30:00", 2.0),  # horário inexistente em Nova York (início do horário de verão)
            corrida("2023-03-31 23:59:59", 3.0),
        ]),
        "2023-04": ambiente.fonte("2023-04", [
            corrida("2023-04-10 10:00:00", 40.0),
            corrida("2023-03-31 23:00:00", 10.0),                         # março no arquivo de abril
            corrida("2023-04-04 10:00:00", -2.5),                         # negativo é mantido
        ]),
        "2023-05": ambiente.fonte("2023-05", [
            corrida("2023-05-01 08:10:00", 1.0, passageiros=2),
            corrida("2023-05-01 08:40:00", 2.0, passageiros=0),
            corrida("2023-05-02 08:05:00", 3.0, passageiros=None),
            corrida("2023-05-03 08:30:00", 4.0, passageiros=4),
            corrida("2023-05-04 08:50:00", 0.0, passageiros=8),           # acima de 6 entra na média
            corrida("2023-05-03 17:00:00", 5.0, passageiros=1),
            corrida("2023-05-31 23:59:59", 6.0, taxa_aeroporto=3.5),      # último segundo: entra
            corrida("2023-06-01 00:00:00", 200.0, taxa_aeroporto=3.5),    # fim exclusivo: fora
        ]),
    }
    ambiente.manifestar(fontes)
    cfg_lote = ambiente.config("2023-01-01", "2023-06-01")
    cfg = pipeline_sdp.configurar(ambiente, "2023-01-01", "2023-06-01")

    assert len(pousar_aprovadas(spark, cfg)) == 5
    u1 = pipeline_sdp.atualizar()
    assert u1.estado == "COMPLETED", u1.erros
    assert u1.fluxos.get(_nome_curto(cfg.gold)) == "COMPLETED", u1.fluxos
    assert sorted(s for f, s in u1.fluxos.items() if f.startswith("bronze_2023_")) == ["COMPLETED"] * 5

    bronze, silver, gold = (spark.table(t) for t in (cfg.bronze, cfg.silver, cfg.gold))
    assert bronze.count() == 20
    cargas = {(r[0], r[1]): r[2] for r in bronze.groupBy("arquivo_origem", "sha256")
              .agg(F.countDistinct("ingerido_em")).collect()}
    assert cargas == {(arq, _sha(caminho)): 1 for arq, caminho in
                      ((f"yellow_tripdata_{m}.parquet", c) for m, c in fontes.items())}
    assert gold.count() == 18
    assert gold.dtypes == CONTRATO_GOLD
    assert totais_mensais(gold, cfg) == {
        "2023-01": Decimal("26"), "2023-02": Decimal("3"), "2023-03": Decimal("15"),
        "2023-04": Decimal("37.5"), "2023-05": Decimal("21"),
    }
    assert media_mensal(gold, cfg) == Decimal("20.5")
    por_hora = [r.asDict() for r in passageiros_por_hora(gold, date(2023, 5, 1), date(2023, 6, 1)).collect()]
    assert por_hora == [
        {"hora": 8, "corridas": 5, "nulos": 1, "zeros": 1, "consideradas": 3,
         "media_passageiros": pytest.approx((2 + 4 + 8) / 3), "cobertura": pytest.approx(0.6)},
        {"hora": 17, "corridas": 1, "nulos": 0, "zeros": 0, "consideradas": 1,
         "media_passageiros": 1.0, "cobertura": 1.0},
        {"hora": 23, "corridas": 1, "nulos": 0, "zeros": 0, "consideradas": 1,
         "media_passageiros": 1.0, "cobertura": 1.0},
    ]
    assert silver.where(f"arquivo_origem = '{ABR}' AND month(tpep_pickup_datetime) = 3").count() == 1
    assert silver.where(f"arquivo_origem = '{FEV}' AND month(tpep_pickup_datetime) = 1").count() == 1
    tipos_silver = dict(silver.dtypes)
    for coluna in ("VendorID", "passenger_count", "RatecodeID", "PULocationID", "DOLocationID", "payment_type"):
        assert tipos_silver[coluna] == "bigint", coluna
    assert sorted(r[0] for r in silver.select("RatecodeID").distinct().collect()) == [1, 99]
    with _fuso(spark, "America/New_York"):
        marco = sorted((r[0], r[1]) for r in gold.where("month(tpep_pickup_datetime) = 3")
                       .selectExpr("CAST(tpep_pickup_datetime AS STRING)", "hour(tpep_pickup_datetime)").collect())
        assert marco == [("2023-03-12 02:30:00", 2), ("2023-03-31 23:00:00", 23), ("2023-03-31 23:59:59", 23)]
    validacao = spark.table(f"{pipeline_sdp.schema}.validacao_lotes")
    assert validacao.count() == 5 and validacao.where("ok").count() == 5

    # Mesmo resultado do lote, sobre os mesmos arquivos e o mesmo manifesto.
    # ingerido_em fica de fora: é o instante da carga e difere entre os motores.
    executar(spark, cfg_lote)
    for tabela_sdp, tabela_lote, sem in ((cfg.bronze, cfg_lote.bronze, ["ingerido_em"]),
                                         (cfg.silver, cfg_lote.silver, ["ingerido_em"]),
                                         (cfg.gold, cfg_lote.gold, [])):
        a, b = spark.table(tabela_sdp).drop(*sem), spark.table(tabela_lote).drop(*sem)
        assert a.dtypes == b.dtypes, tabela_sdp
        assert _sem_diferenca(a, b) == (0, 0), tabela_sdp

    # Segunda execução do job (pouso + atualização) sem nada novo: nada muda.
    antes = {t: _linhas(spark, t) for t in (cfg.bronze, cfg.silver, cfg.gold)}
    assert len(pousar_aprovadas(spark, cfg)) == 5
    u2 = pipeline_sdp.atualizar()
    assert u2.estado == "COMPLETED", u2.erros
    for tabela, conteudo in antes.items():
        assert _linhas(spark, tabela) == conteudo, tabela

    # A Bronze só aceita inserções.
    propriedades = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {cfg.bronze}").collect()}
    assert propriedades.get("delta.appendOnly") == "true"
    with pytest.raises(Exception) as erro:
        spark.sql(f"DELETE FROM {cfg.bronze}").collect()
    print("DELETE na Bronze SDP recusado:", str(erro.value)[:300])
    assert spark.table(cfg.bronze).count() == 20


# 6. Correção, lote ausente e valor não inteiro: a Gold só muda com tudo validado ----------


def test_sdp_correcao_e_bloqueios_preservam_gold(spark, ambiente, pipeline_sdp):
    mar = ambiente.fonte("2023-03", [corrida("2023-03-10 10:00:00", 30.0)])
    abr = ambiente.fonte("2023-04", [corrida("2023-04-10 10:00:00", 40.0),
                                     corrida("2023-03-31 23:00:00", 10.0)])
    ambiente.manifestar({"2023-03": mar, "2023-04": abr})
    ambiente.config("2023-03-01", "2023-05-01")  # nomes das tabelas do teste, para a limpeza
    cfg = pipeline_sdp.configurar(ambiente, "2023-03-01", "2023-05-01")
    gold_nome, silver_nome = _nome_curto(cfg.gold), _nome_curto(cfg.silver)
    pousar_aprovadas(spark, cfg)
    u = pipeline_sdp.atualizar()
    assert u.estado == "COMPLETED", u.erros
    assert spark.table(cfg.bronze).count() == 3
    assert totais_mensais(spark.table(cfg.gold), cfg) == {"2023-03": Decimal("40"), "2023-04": Decimal("40")}
    hash_abr_antigo = _sha(abr)

    # a) A origem corrige a corrida de março no arquivo de abril (10 -> 12). Antes da aprovação,
    #    o pouso recusa e registra; o job pararia aqui, sem atualizar o pipeline.
    ambiente.fonte("2023-04", [corrida("2023-04-10 10:00:00", 40.0), corrida("2023-03-31 23:00:00", 12.0)])
    hash_abr_novo = _sha(abr)
    with pytest.raises(PublicacaoBloqueada, match=f"{ABR}: hash obtido {hash_abr_novo}.*diverge"):
        pousar_aprovadas(spark, cfg)
    assert not os.path.exists(os.path.dirname(caminho_versao(cfg.landing, ABR, hash_abr_novo)))
    assert [(r["arquivo"], r["sha256_esperado"], r["sha256_recebido"])
            for r in spark.table(cfg.rejeicoes).collect()] == [(ABR, hash_abr_antigo, hash_abr_novo)]

    # b) Aprovada a correção: muda março, não abril; a versão antiga continua na Bronze.
    ambiente.manifestar({"2023-03": mar, "2023-04": abr})
    bytes_abr_aprovado = abr.read_bytes()
    pousar_aprovadas(spark, cfg)
    u = pipeline_sdp.atualizar()
    assert u.estado == "COMPLETED", u.erros
    assert totais_mensais(spark.table(cfg.gold), cfg) == {"2023-03": Decimal("42"), "2023-04": Decimal("40")}
    assert media_mensal(spark.table(cfg.gold), cfg) == Decimal("41")
    versoes = lambda tabela: sorted(r[0] for r in spark.table(tabela).where(f"arquivo_origem = '{ABR}'")
                                    .select("sha256").distinct().collect())
    assert versoes(cfg.bronze) == sorted([hash_abr_antigo, hash_abr_novo])
    assert versoes(cfg.silver) == [hash_abr_novo]
    gold_publicada = _linhas(spark, cfg.gold)

    # c) Lote ausente: nova versão de abril aprovada no manifesto, mas não pousada (pipeline
    #    atualizado fora do job). A validação reprova e a Gold não muda.
    ambiente.fonte("2023-04", [corrida("2023-04-10 10:00:00", 99.0)])
    ambiente.manifestar({"2023-03": mar, "2023-04": abr})
    u = pipeline_sdp.atualizar()
    assert u.estado == "FAILED"
    assert u.fluxos.get(gold_nome) == "FAILED", u.fluxos
    assert u.fluxos.get("validacao_lotes") == "FAILED", u.fluxos
    assert any("bloqueada pela valida" in e and "lote_presente_na_bronze" in e for e in u.erros), u.erros
    assert _linhas(spark, cfg.gold) == gold_publicada
    #    Diferente do lote, que bloqueia antes da Silver: aqui a Silver não tem a trava da Gold e é
    #    reescrita sem o lote ausente (só março), até a próxima atualização boa.
    assert u.fluxos.get(silver_nome) == "COMPLETED", u.fluxos
    assert sorted((r[0], r[1]) for r in spark.table(cfg.silver).groupBy("arquivo_origem").count().collect()) \
        == [(MAR, 1)]

    # d) Março corrigido com passenger_count não inteiro (arquivo gravado com tipos de janeiro):
    #    a Silver falha antes de converter e a Gold não muda.
    abr.write_bytes(bytes_abr_aprovado)
    ambiente.fonte("2023-03", [corrida("2023-03-10 10:00:00", 30.0, passageiros=1.5)], estilo="janeiro")
    ambiente.manifestar({"2023-03": mar, "2023-04": abr})
    pousar_aprovadas(spark, cfg)
    u = pipeline_sdp.atualizar()
    assert u.estado == "FAILED"
    assert u.fluxos.get(silver_nome) == "FAILED", u.fluxos
    assert u.fluxos.get(gold_nome) != "COMPLETED", u.fluxos
    assert any("passenger_count: valor n" in e for e in u.erros), u.erros
    assert _linhas(spark, cfg.gold) == gold_publicada
    # A versão de abril deixou de ser a aprovada em (c) e voltou a ser em (d). O fluxo dela ficou
    # no grafo (versão pousada), e o checkpoint impede reler: 3 + 2 (abril corrigido) + 1 (março
    # novo) = 6 linhas; 8 indicaria a mesma versão carregada duas vezes.
    assert spark.table(cfg.bronze).count() == 6
    assert spark.table(cfg.bronze).where(f"sha256 = '{hash_abr_novo}'").select("ingerido_em").distinct().count() == 1
