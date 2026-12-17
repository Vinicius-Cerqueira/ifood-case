# ifood-case: corridas Yellow Taxi NYC (jan–mai/2023)

Ingestão, disponibilização e análise das corridas Yellow da TLC de janeiro a maio de 2023,
em PySpark + Delta no Databricks (Free Edition, serverless).

> Estado: fase 3 (pipeline em lote e versão SDP executados com os cinco meses reais; critérios de
> aceite conferidos nos dois motores e comparação linha a linha entre eles). As análises em
> `analysis/` ainda não foram feitas.

## Estrutura

```
config/manifesto.json   versões vigentes (SHA-256) de cada arquivo; só revisão humana altera
config/pipeline.json    janela, Volume de landing e nomes das tabelas (lote)
config/sdp.json         o mesmo para a versão SDP (schema workspace.ifood_case_sdp)
src/batch/              implementação principal em lote
src/executar_pipeline.py  ponto de entrada do job `pipeline_lote`
src/sdp/                implementação comparativa (Auto Loader + Spark Declarative Pipelines)
src/executar_pouso_sdp.py  ponto de entrada da tarefa de pouso do job `pipeline_sdp`
tests/                  testes de cenário (pytest) com dados pequenos, dos dois motores
validacao/              conferência dos critérios de aceite e comparação entre motores (só leitura)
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
| Controle | `controle_rejeicoes` | só inserção | arquivo, URL, SHA-256 e bytes esperados e recebidos, status no manifesto, horário de detecção; não alimenta Silver nem Gold |
| Gold | `gold_corridas` | reescrita a partir da versão registrada | `VendorID`, `passenger_count`, `total_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime` |

## Regras de dados

- **Vigência:** cada execução baixa o arquivo e compara tamanho e SHA-256 com o manifesto.
  Hash divergente ou entrada `pendente`: o arquivo temporário é descartado, nada entra na Bronze,
  o evento vai para `controle_rejeicoes` e a publicação é bloqueada. O pipeline nunca escreve no manifesto.
- **Lote ausente:** um mês da janela sem entrada aprovada no manifesto, indisponível na origem
  (erro HTTP ou de rede) ou sem lote na Bronze/Silver bloqueia, com o motivo explícito.
- **Bronze conformada:** a Bronze não é cópia fiel da origem; aplica tipos sem perda e unifica
  `airport_fee`/`Airport_fee`. A cópia fiel é o arquivo pousado no Volume, no caminho da versão.
- **Concorrência:** conferir e inserir na Bronze não é atômico. A trava fica no agendador: o job
  `pipeline_lote` do `databricks.yml` tem `max_concurrent_runs: 1`, que impede duas execuções do mesmo
  job, mas não uma execução manual ou outro job sobre as mesmas tabelas. Para esses casos, a validação
  bloqueia se a contagem da Bronze difere do `num_rows` do Parquet pousado ou se o lote tem mais de um
  `ingerido_em`. Como a Bronze só aceita inserções, uma duplicata exige correção manual.
- **Falha parcial:** rejeições já detectadas são gravadas mesmo quando outro arquivo falha na mesma
  execução (por exemplo, download incompleto). Arquivo já pousado com hash diferente do esperado
  interrompe a execução sem sobrescrever.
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

## Versão SDP (`src/sdp/`)

Mesmas regras do lote, com Auto Loader na Bronze e Spark Declarative Pipelines na Silver e na Gold.
As transformações são funções puras em `src/sdp/transformacoes.py`, reaproveitando `src/batch`;
`src/sdp/definicao_pipeline.py` só as declara como tabelas do pipeline.

```
job pipeline_sdp
  tarefa pouso (src/sdp/pouso.py): manifesto + SHA-256, igual ao lote
     │ diverge/pendente/ausente ──► fora do landing + controle_rejeicoes + tarefa falha (pipeline não roda)
     ▼ aprovado
  landing/<arquivo>/sha256_<hash>/<arquivo>   (Volume do schema ifood_case_sdp)
     ▼
  tarefa atualizacao (pipeline ifood-case-sdp)
     um fluxo Auto Loader por versão pousada ──► bronze_corridas (streaming table, só inserção)
     bronze_corridas ──► silver_corridas (materialized view: versões aprovadas, janela, tipos)
     bronze + silver ──► validacao_lotes (materialized view; expectativas que falham a atualização)
     bronze + silver ──► gold_corridas (materialized view; refaz a validação na própria consulta)
```

| Regra do lote | Como fica no SDP |
|---|---|
| hash conferido antes da Bronze | tarefa `pouso` antes do pipeline; o Auto Loader só lê diretórios de versões pousadas, e o pouso só grava versão que conferiu com o hash aprovado (`pathGlobFilter` no nome do arquivo) |
| Bronze só inserção, um caminho por versão | streaming table com `delta.appendOnly` e `pipelines.reset.allowed = false` (atualização completa não a trunca); um fluxo por versão pousada (`bronze_<mês>_<hash>_<dir>`), com checkpoint próprio |
| reenvio idêntico não insere | o fluxo de uma versão substituída continua no grafo; se ela voltar a ser aprovada, o checkpoint impede reler o arquivo |
| inteiro sem representação exata, tipo incompatível | mesma conformação do lote (`planejar_conformacao`); o que no lote é contagem antes de inserir vira guarda por linha (`raise_error`) |
| validação antes de publicar | `liberacao()` recalcula a validação por lote na consulta da Gold; lote reprovado ou ausente faz a consulta falhar e a Gold mantém o conteúdo anterior |
| Silver reescrita mesmo se a validação falha | igual na divergência de contagem ou soma: a Silver é atualizada e a Gold não. No lote ausente é diferente: o lote bloqueia antes da Silver; o SDP disparado fora do job (sem a tarefa `pouso` antes) reescreve a Silver sem aquele lote até a próxima atualização boa, e a Gold não muda |
| registro `validada`/`publicada` com versões | log de eventos do pipeline publicado como tabela (`eventos_pipeline`): estado de cada atualização e de cada fluxo, expectativas e linhas escritas |

A Gold não lê `validacao_lotes`: numa atualização a falha de uma expectativa desfaz só o fluxo daquela
tabela, e a Gold leria o conteúdo anterior (aprovado). Por isso a validação está dentro da consulta
da Gold, entrando por UNION ALL (uma junção com a Silver vazia poderia ser eliminada pelo otimizador).

`validacao_lotes` mostra o estado da última publicação: numa atualização que falha, a expectativa
reprovada desfaz o fluxo dela e a tabela continua com o conteúdo anterior. O motivo da falha fica no
log de eventos (`eventos_pipeline`).

Só a tarefa `pouso` grava no Volume `landing` do SDP. O pipeline cria um fluxo para cada diretório
`sha256_*` que encontra e grava na Bronze o `sha256` tirado do nome do diretório, sem recalcular o
hash. Um arquivo copiado à mão para lá entraria na Bronze com esse rótulo; a Silver e a Gold não o
leriam, porque filtram as versões aprovadas no manifesto.

Custo de uma nova atualização sem arquivo novo: os fluxos da Bronze não leem nada e a Silver fica como
está (`MAINTENANCE_TYPE_NO_OP` no log de eventos), mas a validação e a Gold são recalculadas por inteiro
(`COMPLETE_RECOMPUTE`), porque os lotes esperados vêm do manifesto como DataFrame fora do Delta
(`INPUT_NOT_IN_DELTA`). Nos cinco meses isso levou cerca de 70 s de atualização.

A idempotência da Silver e da Gold no SDP é transitiva: a verificação depois de cada uma das duas
atualizações deu EXCEPT ALL (0, 0) contra a mesma versão publicada do lote, e a Bronze não teve
escrita nova depois da primeira. Não há EXCEPT ALL direto entre as duas atualizações, como há no lote.

| Recurso SDP | Função |
|---|---|
| schema `workspace.ifood_case_sdp`, Volumes `landing` e `resultados` | tabelas do pipeline, versões pousadas e saídas da verificação |
| pipeline `ifood-case-sdp` | Bronze, Silver, validação e Gold do case; log de eventos em `eventos_pipeline` |
| pipeline `ifood-case-sdp-testes` | mesmo código no schema de testes, com a configuração gravada pelos testes |
| job `pipeline_sdp` | pouso e, se passar, atualização do pipeline; `max_concurrent_runs: 1` |
| job `verificacao_sdp` | EXCEPT ALL SDP x lote nos dois sentidos e conferência das âncoras sobre a versão SDP (só leitura) |

## Execução (bundle)

Os jobs, os pipelines, os schemas e os Volumes estão em `databricks.yml` (bundle, `engine: direct`,
ambiente serverless `environment_version: "5"` com dependências fixadas). O workspace vem do perfil da CLI.

| Recurso | Função |
|---|---|
| job `pipeline_lote` | executa o pipeline com `config/pipeline.json` no schema `workspace.ifood_case`; `max_concurrent_runs: 1` |
| job `conferencia_aceite` | confere os critérios de aceite sobre as versões publicadas (só leitura) e grava um JSON em `landing/_conferencia/` |
| job `testes_cenarios` | roda o pytest; `max_concurrent_runs: 1` |
| schema `workspace.ifood_case_testes` e Volume `arquivos` | tabelas e arquivos temporários dos testes, separados do case |

```bash
databricks bundle validate --profile <perfil>
databricks bundle deploy   --profile <perfil>
databricks bundle run testes_cenarios    --profile <perfil>
databricks bundle run pipeline_lote      --profile <perfil>
databricks bundle run conferencia_aceite --profile <perfil>
databricks bundle run pipeline_sdp       --profile <perfil>
databricks bundle run verificacao_sdp    --profile <perfil>
databricks bundle run testes_cenarios --params filtro=test_sdp --profile <perfil>   # só os testes SDP
```

Os valores de referência da conferência (`validacao/conferir_aceite.py`) foram fornecidos de fora do
repositório, calculados em DuckDB sobre os arquivos de origem; a consulta não faz parte do repositório.
A conferência compara o pipeline com esses números, mas não reproduz o cálculo deles. Ela também exige
que a versão atual da Silver e da Gold seja a do último evento `publicada`.

Para remover o que o bundle criou (jobs, pipelines, schemas e Volumes de testes e da versão SDP e
arquivos do bundle no workspace):

```bash
databricks bundle destroy --profile <perfil>
```

O schema `workspace.ifood_case`, o Volume `landing` e as tabelas do case não pertencem ao bundle e
não são apagados pelo `destroy`. Não verificado: o efeito do `destroy` sobre schemas que ainda têm
tabelas e sobre as tabelas criadas pelos pipelines.

## Testes de cenário

Cada teste cria tabelas com sufixo único em `workspace.ifood_case_testes` e arquivos em
`/Volumes/workspace/ifood_case_testes/arquivos/execucao/<sufixo>`. Os testes do lote e os unitários
do SDP removem tudo ao final; os de ponta a ponta do SDP não removem as tabelas do pipeline (abaixo).
O relatório JUnit fica em `/Volumes/workspace/ifood_case_testes/arquivos/resultados/pytest_<run_id>.xml`.
A saída do job imprime `spark.version`. O caminho com Spark local (`requirements.txt`) não foi verificado.

Testes SDP (`tests/test_sdp.py`): os unitários exercitam as funções de `src/sdp` em DataFrames pequenos.
Os de ponta a ponta atualizam de verdade o pipeline `ifood-case-sdp-testes` pela API de pipelines
(id recebido pelo job em `--pipeline-teste`): cinco meses pequenos comparados ao lote por EXCEPT ALL,
segunda atualização sem mudança, correção aprovada, lote ausente, valor não inteiro e versão que volta
a ser aprovada. As tabelas desse pipeline ficam em `workspace.ifood_case_testes`, com o sufixo de cada
teste (a Bronze não aceita reinício), e continuam lá depois do teste: os testes não as apagam. Tabelas
de datasets que saem da definição do pipeline também continuaram no schema.

Limpeza (apagar só com aprovação; comandos não executados): as tabelas
`workspace.ifood_case_testes.t<sufixo>_sdp_*` dos testes de ponta a ponta e os datasets que ficaram de
versões anteriores da definição (`bronze_corridas`, `silver_corridas`, `gold_corridas` e
`validacao_lotes` nesse schema). Confira a lista com `SHOW TABLES IN workspace.ifood_case_testes LIKE 't*_sdp_*'`
e remova uma a uma com `DROP TABLE` (`DROP MATERIALIZED VIEW` para as views). Não foi verificado se o
catálogo aceita remover, fora do pipeline, tabelas que o pipeline criou.

As tarefas dos jobs `testes_cenarios`, `pipeline_sdp` e `verificacao_sdp` têm `max_retries: 0` e não
se repetem sozinhas: uma falha transitória (rede, serverless indisponível) exige rodar o job de novo.
`pipeline_lote` e `conferencia_aceite` não definem `max_retries`; sem ele, o serverless repetiu
sozinho as tarefas que falharam nos testes.
