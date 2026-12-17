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
manifesto ──► download + SHA-256 em streaming (indisponível na origem = lote ausente, bloqueia) ──► confere com o manifesto
                                                    │ diverge/pendente ──► fora da Bronze + controle_rejeicoes + bloqueia
                                                    ▼ aprovado
landing/<arquivo>/sha256_<hash>/<arquivo>   (caminho próprio por versão)
        ▼
Bronze  (append-only; arquivo_origem, sha256, ingerido_em; reenvio idêntico não insere)
        ▼
Silver  (reconstrução integral das versões aprovadas; tipos normalizados; janela pelo embarque)
        ▼
validação por (arquivo_origem, sha256): contagem e soma de total_amount (Bronze x Silver),
contagem da Bronze = num_rows do Parquet pousado, uma única carga (ingerido_em) por lote
        ▼
evento 'validada' (versão da Silver) ──► Gold (lê essa versão, não a mais recente) ──► evento 'publicada'
```

| Camada | Tabela | Escrita | Conteúdo |
|---|---|---|---|
| Landing | Volume `landing` | um caminho por versão | cópia fiel do arquivo da origem, byte a byte |
| Bronze | `bronze_corridas` | só inserção (`delta.appendOnly`) | versões aprovadas, conformadas: tipos sem perda e nome único `airport_fee` |
| Silver | `silver_corridas` | reescrita integral | versões aprovadas, tipos normalizados, janela [2023-01-01, 2023-06-01) |
| Controle | `controle_publicacoes` | só inserção | evento `validada` (intenção: versão da Silver e números por lote) e evento `publicada` (confirmação, com a versão da Gold) |
| Controle | `controle_rejeicoes` | só inserção | arquivo, URL, SHA-256 esperado e recebido, bytes, status no manifesto, horário de detecção; não alimenta Silver nem Gold |
| Gold | `gold_corridas` | reescrita a partir da versão registrada | `VendorID`, `passenger_count`, `total_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime` |

## Regras de dados

- **Vigência:** cada execução baixa o arquivo e compara tamanho e SHA-256 com o manifesto.
  Hash divergente ou entrada `pendente`: o arquivo temporário é descartado, nada entra na Bronze,
  o evento vai para `controle_rejeicoes` e a publicação é bloqueada. O pipeline nunca escreve no manifesto.
- **Lote ausente:** um mês da janela sem entrada aprovada no manifesto, indisponível na origem
  (erro HTTP ou de rede) ou sem lote na Bronze/Silver bloqueia, com o motivo explícito.
- **Bronze conformada:** a Bronze não é cópia fiel da origem; aplica tipos sem perda e unifica
  `airport_fee`/`Airport_fee`. A cópia fiel é o arquivo pousado no Volume, no caminho da versão.
- **Concorrência:** conferir e inserir na Bronze não é atômico. O job usa `max_concurrent_runs: 1`
  e a validação bloqueia se a contagem da Bronze difere do `num_rows` do Parquet pousado ou se o
  lote tem mais de um `ingerido_em`. Como a Bronze só aceita inserções, uma duplicata exige correção manual.
- **Publicação:** o evento `validada` é gravado antes da Gold e é a intenção; o evento `publicada`
  só é gravado depois que a Gold foi escrita. A Gold sempre lê a Silver na versão do último `validada`.
- **Tipos:** IDs de fornecedor, zonas, `payment_type`, `RatecodeID` e `passenger_count` viram BIGINT.
  DOUBLE com valor não inteiro (ex.: 1.5) bloqueia em vez de truncar. `airport_fee`/`Airport_fee` viram `airport_fee`.
- **Tempo:** `tpep_*_datetime` é lido como `TIMESTAMP_NTZ` (relógio local gravado na origem), sem conversão de fuso;
  o fuso da sessão não altera a hora de embarque. Timestamp com fuso na origem bloqueia.
- **Janela:** embarques em [2023-01-01, 2023-06-01), atribuídos ao mês de embarque, não ao mês do arquivo.
- **Sem deduplicação:** não há chave de corrida; linhas iguais são corridas distintas.
- **Somas monetárias:** `DECIMAL(38,6)` para resultado exato e independente da ordem.

## Métricas (`src/batch/metricas.py`)

1. Média mensal de `total_amount`: soma por mês de embarque e média dos totais dos meses da janela.
   Mantém valores negativos e altos. Mês sem dados bloqueia a média.
2. Passageiros por hora de embarque em maio: média por corrida excluindo zero e nulo, com cobertura,
   zeros e nulos por hora. Valores de 7 a 9 são mantidos.

## Testes de cenário

Rodam como job serverless definido em `databricks.yml` (bundle, `engine: direct`, ambiente serverless
`environment_version: "5"` com dependências fixadas, `max_concurrent_runs: 1`). O workspace vem do perfil da CLI.

```bash
databricks bundle validate --profile <perfil>
databricks bundle deploy   --profile <perfil>
databricks bundle run testes_cenarios --profile <perfil>
```

Cada teste cria tabelas com sufixo único no schema `workspace.ifood_case` e arquivos em
`/Volumes/workspace/ifood_case/landing/_testes/execucao/<sufixo>`, e remove tudo ao final.
O relatório JUnit fica em `/Volumes/workspace/ifood_case/landing/_testes/resultados/pytest_<run_id>.xml`.
A saída do job imprime `spark.version`. O caminho com Spark local (`requirements.txt`) não foi verificado.
