# ifood-case: corridas Yellow Taxi NYC (jan–mai/2023)

Ingestão, disponibilização e análise das corridas Yellow da TLC de janeiro a maio de 2023,
em PySpark + Delta no Databricks (Free Edition, serverless).

> Estado: fase 1 (esqueleto e implementação em lote validada com amostras pequenas).
> A execução com os cinco meses reais, a versão comparativa em `src/sdp/` e as análises
> em `analysis/` ainda não foram feitas.

## Estrutura

```
config/manifesto.json   versões vigentes (SHA-256) de cada arquivo; só revisão humana altera
config/pipeline.json    janela, Volume de landing e nomes das tabelas
src/batch/              implementação principal em lote
src/sdp/                implementação comparativa (Auto Loader + Spark Declarative Pipelines), a fazer
tests/                  testes de cenário (pytest) com dados pequenos
analysis/               respostas às perguntas, a fazer
```

## Fluxo em lote (`src/batch/`)

```
manifesto ──► download + SHA-256 em streaming ──► confere com o manifesto
                                                    │ diverge/pendente ──► bloqueia a publicação
                                                    ▼ aprovado
landing/<arquivo>/sha256_<hash>/<arquivo>   (caminho próprio por versão)
        ▼
Bronze  (append-only; arquivo_origem, sha256, ingerido_em; reenvio idêntico não insere)
        ▼
Silver  (reconstrução integral das versões aprovadas; tipos normalizados; janela pelo embarque)
        ▼
validação por (arquivo_origem, sha256): contagem e soma de total_amount, Bronze x Silver
        ▼
registro da versão Delta validada da Silver ──► Gold (lê essa versão, não a mais recente)
```

| Camada | Tabela | Escrita | Conteúdo |
|---|---|---|---|
| Bronze | `bronze_corridas` | só inserção (`delta.appendOnly`) | todas as versões recebidas, tipos sem perda |
| Silver | `silver_corridas` | reescrita integral | versões aprovadas, tipos normalizados, janela [2023-01-01, 2023-06-01) |
| Controle | `controle_publicacoes` | só inserção | versão da Silver validada e números por lote |
| Gold | `gold_corridas` | reescrita a partir da versão registrada | `VendorID`, `passenger_count`, `total_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime` |

## Regras de dados

- **Vigência:** cada execução baixa o arquivo e compara tamanho e SHA-256 com o manifesto.
  Hash divergente ou entrada `pendente` bloqueia a publicação. O pipeline nunca escreve no manifesto.
- **Lote ausente:** um mês da janela sem entrada aprovada no manifesto, ou sem lote na Bronze/Silver, bloqueia.
- **Tipos:** IDs de fornecedor, zonas, `payment_type`, `RatecodeID` e `passenger_count` viram BIGINT.
  DOUBLE com valor não inteiro (ex.: 1.5) bloqueia em vez de truncar. `airport_fee`/`Airport_fee` viram `airport_fee`.
- **Tempo:** `tpep_*_datetime` é lido como `TIMESTAMP_NTZ` (relógio local gravado na origem), sem conversão de fuso.
  Timestamp com fuso na origem bloqueia.
- **Janela:** embarques em [2023-01-01, 2023-06-01), atribuídos ao mês de embarque, não ao mês do arquivo.
- **Sem deduplicação:** não há chave de corrida; linhas iguais são corridas distintas.
- **Somas monetárias:** `DECIMAL(38,6)` para resultado exato e independente da ordem.

## Métricas (`src/batch/metricas.py`)

1. Média mensal de `total_amount`: soma por mês de embarque e média dos totais dos meses da janela.
   Mantém valores negativos e altos. Mês sem dados bloqueia a média.
2. Passageiros por hora de embarque em maio: média por corrida excluindo zero e nulo, com cobertura,
   zeros e nulos por hora. Valores de 7 a 9 são mantidos.

## Testes de cenário

Rodam hoje como job serverless de execução única; o código também prevê Spark local com Delta
(`requirements.txt`), ainda não verificado.

```bash
databricks sync . <pasta-no-workspace> --profile <perfil>
databricks jobs submit --json @<job.json> --profile <perfil>
```

O `job.json` usa uma tarefa `spark_python_task` com `python_file = <pasta-no-workspace>/tests/executar_no_databricks.py`,
parâmetros `--raiz`, `--base` (pasta no Volume), `--schema` e `--junit`, e um ambiente serverless com
`environment_version` fixado e `dependencies` declaradas.

## Pendências conhecidas

- Destino de um arquivo com hash não aprovado (Bronze com publicação bloqueada ou fora da Bronze):
  decisão em aberto, isolada em `tratar_hash_nao_aprovado` (`src/batch/ingestao.py`).
  Comportamento provisório: não grava nada e bloqueia.
