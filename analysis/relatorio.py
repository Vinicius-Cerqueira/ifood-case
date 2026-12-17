"""Formatação e conferências do job `analises` (analysis/executar_analises.py).

Sem Spark: recebe as linhas já coletadas de analysis/respostas.sql, para que a formatação e as
conferências sejam testadas com dados pequenos (tests/test_analises.py).

Uma hora, ou o mês, sem nenhuma corrida considerada (passenger_count diferente de zero e não
nulo) tem média nula. A conferência compara nulo com nulo, e a tabela mostra
"sem observações válidas" e mantém as contagens e a cobertura.
"""

from __future__ import annotations

import re
from decimal import ROUND_HALF_UP, Decimal
from fractions import Fraction

SEM_OBSERVACOES = "sem observações válidas"
TOLERANCIA = 1e-12
TOLERANCIA_DECIMAL = Decimal("0.000001")
CONTAGENS_HORA = ("corridas", "nulos", "zeros", "consideradas")


def consultas(caminho: str) -> dict[str, str]:
    """Blocos '-- nome: <nome>' do arquivo SQL, na ordem do arquivo."""
    with open(caminho, encoding="utf-8") as fh:
        partes = re.split(r"^-- nome: (\w+)[ \t]*$", fh.read(), flags=re.M)
    return {nome: corpo.strip().rstrip(";") for nome, corpo in zip(partes[1::2], partes[2::2])}


# ---------------------------------------------------------------- números


def inteiro(n) -> str:
    return f"{int(n):,}".replace(",", ".")


def decimal_br(valor, casas: int = 2) -> str:
    texto = f"{Decimal(valor):,.{casas}f}"
    return texto.replace(",", "_").replace(".", ",").replace("_", ".")


def meio_para_cima(valor, casas: int = 2) -> Decimal:
    return Decimal(valor).quantize(Decimal(1).scaleb(-casas), rounding=ROUND_HALF_UP)


def percentual(parte: int, todo: int) -> str:
    return decimal_br(meio_para_cima(Decimal(parte) * 100 / Decimal(todo))) + "%"


def media_texto(valor, casas: int = 4) -> str:
    return SEM_OBSERVACOES if valor is None else decimal_br(valor, casas)


# ---------------------------------------------------------------- conferências


def proximos(a, b, tolerancia=TOLERANCIA) -> bool:
    """Diferença menor que a tolerância; dois nulos são iguais, nulo e número não."""
    if a is None or b is None:
        return a is None and b is None
    return abs(a - b) < tolerancia


def horas_conferem(horas_sql: dict, horas_codigo: dict) -> bool:
    return set(horas_sql) == set(horas_codigo) and all(
        all(horas_sql[h][c] == horas_codigo[h][c] for c in CONTAGENS_HORA)
        and proximos(horas_sql[h]["media_passageiros"], horas_codigo[h]["media_passageiros"])
        and proximos(horas_sql[h]["cobertura"], horas_codigo[h]["cobertura"])
        for h in horas_codigo)


def conferir(r: dict, totais_codigo: dict, horas_codigo: dict, corridas_periodo: int,
             media_zeros_como_zero_codigo) -> dict[str, bool]:
    """Números do SQL x cálculo pelo código (src/batch/metricas.py e API de DataFrame)."""
    media, maio = r["m1_media"][0], r["m2_maio"][0]
    soma = sum(totais_codigo.values(), Decimal(0))
    return {
        "totais mensais: SQL = batch.metricas.totais_mensais":
            {x["mes"]: x["total_amount"] for x in r["m1_totais_mensais"]} == totais_codigo,
        "média dos totais: SQL = soma dos totais / meses": media["media"] == soma / len(totais_codigo),
        "média por corrida: SQL = soma dos totais / corridas da Gold no período (diferença < 0,000001)":
            media["corridas"] == corridas_periodo
            and abs(Decimal(media["media_por_corrida"]) - soma / corridas_periodo) < TOLERANCIA_DECIMAL,
        "maio por hora: SQL = batch.metricas.passageiros_por_hora (contagens iguais; médias e cobertura "
        "com diferença < 1e-12 ou nulas nos dois lados)":
            horas_conferem({x["hora"]: x for x in r["m2_por_hora"]}, horas_codigo),
        "maio com os zeros como zero: SQL = média de passenger_count pela API de DataFrame "
        "(diferença < 1e-12 ou nulas nos dois lados)":
            proximos(maio["media_zeros_como_zero"], media_zeros_como_zero_codigo),
    }


# ---------------------------------------------------------------- texto


def _horas(horas: list[int]) -> str:
    nomes = [f"{h:02d}h" for h in horas]
    return nomes[0] if len(nomes) == 1 else ", ".join(nomes[:-1]) + " e " + nomes[-1]


def faixa_cobertura(horas: list[dict]) -> str:
    """Menor e maior cobertura por hora (razão exata), com todas as horas empatadas em cada ponta."""
    if not horas:
        return "sem corridas no mês"
    razoes = {x["hora"]: Fraction(x["consideradas"], x["corridas"]) for x in horas}
    por_hora = {x["hora"]: x for x in horas}

    def ponta(alvo):
        empatadas = sorted(h for h, razao in razoes.items() if razao == alvo)
        x = por_hora[empatadas[0]]
        return f"{_horas(empatadas)} ({percentual(x['consideradas'], x['corridas'])})"

    return f"menor às {ponta(min(razoes.values()))} e maior às {ponta(max(razoes.values()))}"


def linha_hora(x: dict) -> str:
    return (f"| {x['hora']:02d} | {inteiro(x['corridas'])} | {inteiro(x['nulos'])} | {inteiro(x['zeros'])} | "
            f"{inteiro(x['consideradas'])} | {percentual(x['consideradas'], x['corridas'])} | "
            f"{inteiro(x['passageiros'] or 0)} | {media_texto(x['media_passageiros'])} |")


def montar(r: dict, conferencias: dict[str, bool]) -> list[str]:
    """Seções 1 e 2 e a conferência interna de respostas.md (o cabeçalho fica com o job)."""
    m1, media, maio = r["m1_totais_mensais"], r["m1_media"][0], r["m2_maio"][0]
    horas, distribuicao = r["m2_por_hora"], r["m2_distribuicao"]
    sete_ou_mais = [x for x in distribuicao if x["passenger_count"] is not None and x["passenger_count"] >= 7]
    media_maio = maio["media_passageiros"]
    resposta_maio = (f"{decimal_br(media_maio, 4)} passageiro por corrida (média ponderada pelas corridas "
                     "consideradas)" if media_maio is not None
                     else f"{SEM_OBSERVACOES} (nenhuma corrida considerada)")
    so_1_a_6 = maio["media_so_1_a_6"]
    diferenca_7 = ("não se aplica" if media_maio is None or so_1_a_6 is None
                   else decimal_br(Decimal(media_maio) - Decimal(so_1_a_6), 6))

    md = [
        "## 1. Média de `total_amount` recebido por mês",
        "",
        f"**Resposta: US$ {decimal_br(meio_para_cima(media['media']))} por mês** "
        f"(média dos {media['meses']} totais mensais; valor exato {decimal_br(media['media'], 3)}).",
        "",
        "Premissas: cada corrida conta no mês de embarque, não no mês do arquivo; a soma é em "
        "`DECIMAL(38,6)`; valores negativos e altos ficam: são valores registrados na origem, e "
        "excluí-los exigiria uma regra de negócio que o case não define.",
        "",
        "| Mês de embarque | Corridas | Total (US$) | Corridas com total negativo | Soma dos negativos (US$) | Maior total (US$) |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for x in m1:
        md.append(f"| {x['mes']} | {inteiro(x['corridas'])} | {decimal_br(x['total_amount'])} | "
                  f"{inteiro(x['corridas_negativas'])} | {decimal_br(x['soma_negativas'])} | "
                  f"{decimal_br(x['maior_total'])} |")
    md += [
        f"| **Soma** | {inteiro(sum(x['corridas'] for x in m1))} | {decimal_br(media['soma'])} | "
        f"{inteiro(sum(x['corridas_negativas'] for x in m1))} | "
        f"{decimal_br(sum((x['soma_negativas'] for x in m1), Decimal(0)))} | |",
        f"| **Média dos {media['meses']} meses** | | {decimal_br(media['media'], 3)} | | | |",
        "",
        f"Sensibilidade, leitura por corrida: a soma do período dividida pelas corridas daria "
        f"US$ {decimal_br(meio_para_cima(media['media_por_corrida']))} por corrida "
        f"({decimal_br(media['soma'])} / {inteiro(media['corridas'])}). Esse número responde a outra "
        "pergunta, o valor médio de uma corrida. A pergunta pede o valor recebido em um mês, por isso a "
        "resposta adotada é a média dos totais mensais.",
        "",
        "## 2. Média de passageiros por hora do dia, maio de 2023",
        "",
        f"**Resposta:** a média por hora está na tabela. No mês, {resposta_maio}.",
        "",
        "Premissas: média por corrida, por hora de embarque; `passenger_count` zero ou nulo fica fora da "
        "média e entra na cobertura; valores de 7 a 9 ficam; todas as corridas com embarque em maio, "
        "de qualquer arquivo.",
        "",
        "| Hora | Corridas | Nulos | Zeros | Consideradas | Cobertura | Passageiros | Média |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    md += [linha_hora(x) for x in horas]
    md += [
        f"| **Maio** | {inteiro(maio['corridas'])} | {inteiro(maio['nulos'])} | {inteiro(maio['zeros'])} | "
        f"{inteiro(maio['consideradas'])} | {percentual(maio['consideradas'], maio['corridas'])} | "
        f"{inteiro(maio['passageiros'] or 0)} | {media_texto(media_maio)} |",
        "",
        f"Cobertura por hora: {faixa_cobertura(horas)}. A diferença de cobertura, sozinha, não demonstra "
        "viés, mas limita a generalização das médias por hora: não se sabe quantos passageiros havia nas "
        "corridas com zero ou nulo.",
        "",
        f"Sensibilidade aos zeros: contando os zeros como zero passageiro e deixando os nulos fora, a média "
        f"de maio seria {media_texto(maio['media_zeros_como_zero'])} "
        f"({inteiro(maio['consideradas'] + maio['zeros'])} corridas com `passenger_count` preenchido), "
        f"contra {media_texto(media_maio)} na regra adotada.",
        "",
        "Distribuição de `passenger_count` em maio (todas as corridas):",
        "",
        "| passenger_count | Corridas |",
        "|---:|---:|",
    ]
    for x in distribuicao:
        valor = "nulo" if x["passenger_count"] is None else str(x["passenger_count"])
        md.append(f"| {valor} | {inteiro(x['corridas'])} |")
    por_valor = ", ".join(f"{x['passenger_count']}: {inteiro(x['corridas'])}" for x in sete_ou_mais)
    md += [
        "",
        f"Efeito da regra \"7 a 9 ficam\": {inteiro(sum(x['corridas'] for x in sete_ou_mais))} corridas com "
        f"7 ou mais passageiros em maio ({por_valor or 'nenhuma'}). Média do mês com elas: "
        f"{media_texto(media_maio, 6)}; só com 1 a 6 passageiros: {media_texto(so_1_a_6, 6)} "
        f"(diferença de {diferenca_7}).",
        "",
        "## Conferência interna",
        "",
    ]
    md += [f"- [{'OK' if ok else 'DIVERGE'}] {nome}" for nome, ok in conferencias.items()]
    md += [
        "",
        "As âncoras externas (média dos totais, corridas, consideradas e cobertura de maio) são "
        "conferidas pelo job `conferencia_aceite` (`validacao/conferir_aceite.py`).",
    ]
    return md
