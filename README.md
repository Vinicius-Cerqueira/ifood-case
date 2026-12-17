# ifood-case: corridas Yellow Taxi NYC (jan–mai/2023)

Ingestão, disponibilização e análise das corridas Yellow da TLC de janeiro a maio de 2023,
em PySpark + Delta no Databricks (Free Edition, serverless).

> Estado: implementação em lote (principal) e versão SDP (comparativa) executadas nos cinco meses
> reais; critérios de aceite conferidos nos dois motores; comparação linha a linha entre eles;
> respostas às perguntas em `analysis/`.

## Respostas

Fonte: `workspace.ifood_case.gold_corridas` na versão do último evento `publicada` (versão 1).
Saída completa, com premissas, contagens e conferências: [`analysis/saida/respostas.md`](analysis/saida/respostas.md).

1. **Média de `total_amount` recebido por mês: US$ 90.120.269,65** (média dos cinco totais mensais,
   por mês de embarque; valor exato 90.120.269,646).
2. **Média de `passenger_count` por hora de embarque em maio:** tabela abaixo; no mês, 1,3830
   passageiro por corrida. Zero e nulo ficam fora da média e entram na cobertura.

| Hora | Média | Cobertura | | Hora | Média | Cobertura |
|---:|---:|---:|---|---:|---:|---:|
| 00 | 1,4269 | 95,44% | | 12 | 1,3756 | 95,62% |
| 01 | 1,4362 | 95,19% | | 13 | 1,3848 | 95,57% |
| 02 | 1,4541 | 94,76% | | 14 | 1,3898 | 95,55% |
| 03 | 1,4509 | 94,20% | | 15 | 1,4016 | 95,55% |
| 04 | 1,4039 | 89,50% | | 16 | 1,3986 | 95,68% |
| 05 | 1,2834 | 91,03% | | 17 | 1,3898 | 95,73% |
| 06 | 1,2610 | 92,72% | | 18 | 1,3837 | 95,90% |
| 07 | 1,2815 | 92,71% | | 19 | 1,3924 | 96,21% |
| 08 | 1,2954 | 93,13% | | 20 | 1,4010 | 96,49% |
| 09 | 1,3118 | 94,43% | | 21 | 1,4195 | 96,40% |
| 10 | 1,3472 | 95,24% | | 22 | 1,4273 | 95,93% |
| 11 | 1,3618 | 95,51% | | 23 | 1,4221 | 95,60% |

## Objetivo e consumidor

- **Objetivo:** pôr as corridas Yellow de janeiro a maio de 2023 numa camada de consumo consultável
  por SQL, com cada arquivo de origem conferido contra uma versão aprovada, e responder às duas perguntas.
- **Consumidor:** quem consulta `workspace.ifood_case.gold_corridas` por SQL. A tabela tem as cinco
  colunas exigidas: `VendorID`, `passenger_count`, `total_amount`, `tpep_pickup_datetime` e
  `tpep_dropoff_datetime`. Para reproduzir um número, leia a Gold na versão do último `publicada`
  em `controle_publicacoes` (`VERSION AS OF`), como faz `analysis/executar_analises.py`.

## Arquitetura

```
TLC (HTTPS) ──► pouso: download + SHA-256 em streaming ──► confere com config/manifesto.json
                    │ indisponível na origem ──► lote ausente; bloqueia a publicação
                    │ diverge ou pendente ──► fora da Bronze + controle_rejeicoes; bloqueia a publicação
                    ▼ aprovado
             landing/<arquivo>/sha256_<hash>/<arquivo>   (Volume; cópia fiel, um caminho por versão)
                    ▼
             Bronze   (só inserção; arquivo_origem, sha256, ingerido_em)
                    ▼
             Silver   (reconstruída das versões aprovadas; tipos normalizados; janela pelo embarque)
                    ▼
             validação por lote (Bronze x Silver: contagem e soma; Bronze = num_rows do Parquet; uma carga)
                    ▼ evento 'validada' (versão da Silver)
             Gold     (5 colunas; lê a Silver na versão validada) ──► evento 'publicada' (versão da Gold)
                    ▼
             consumo por SQL e analysis/
```

| Camada | Tabela | Escrita | Conteúdo |
|---|---|---|---|
| Landing | Volume `landing` | um caminho por versão | cópia fiel do arquivo da origem, byte a byte |
| Bronze | `bronze_corridas` | só inserção (`delta.appendOnly`) | versões aprovadas, conformadas: tipos sem perda e nome único `airport_fee` |
| Silver | `silver_corridas` | reescrita integral | versões aprovadas, tipos normalizados, janela [2023-01-01, 2023-06-01) |
| Controle | `controle_publicacoes` | só inserção | evento `validada` (intenção: versão da Silver e números por lote) e evento `publicada` (confirmação, com a versão da Gold) |
| Controle | `controle_rejeicoes` | só inserção | arquivo, URL, SHA-256 e bytes esperados e recebidos, status no manifesto, horário de detecção; não alimenta Silver nem Gold |
| Gold | `gold_corridas` | reescrita a partir da versão registrada | `VendorID`, `passenger_count`, `total_amount`, `tpep_pickup_datetime`, `tpep_dropoff_datetime` |

Tabelas do lote em `workspace.ifood_case`; da versão SDP em `workspace.ifood_case_sdp`.

## Estrutura

```
config/manifesto.json   versões vigentes (SHA-256) de cada arquivo; só revisão humana altera
config/pipeline.json    janela, Volume de landing e nomes das tabelas (lote)
config/sdp.json         o mesmo para a versão SDP (schema workspace.ifood_case_sdp)
src/batch/              implementação principal em lote
src/sdp/                implementação comparativa (Auto Loader + Spark Declarative Pipelines)
src/executar_pipeline.py   ponto de entrada do job `pipeline_lote`
src/executar_pouso_sdp.py  ponto de entrada da tarefa de pouso do job `pipeline_sdp`
src/identidade.py       identidade do código impressa no início de cada tarefa Python dos jobs
tests/                  testes de cenário (pytest) com dados pequenos, dos dois motores
validacao/              conferência dos critérios de aceite e comparação entre motores
                        (não alteram tabelas; gravam um JSON de resultado)
analysis/respostas.sql  consultas das duas perguntas
analysis/executar_analises.py  job `analises`: roda as consultas na versão publicada da Gold
analysis/saida/respostas.md    saída versionada do job `analises`
databricks.yml          bundle: jobs, pipelines, schemas e Volumes
```

## Decisões e premissas

Decisões de projeto:

- **Vigência por manifesto:** `config/manifesto.json` guarda o SHA-256 aprovado de cada arquivo. Cada
  execução baixa o arquivo e compara tamanho e hash. Hash divergente ou entrada `pendente`: o arquivo
  temporário é descartado, nada entra na Bronze, o evento vai para `controle_rejeicoes` e a publicação
  é bloqueada. Não há escolha automática de versão; o pipeline nunca escreve no manifesto.
- **Bronze só de inserção:** cada versão em caminho próprio, com `arquivo_origem`, `sha256` e
  `ingerido_em`. Reenvio idêntico não insere. A Bronze não é cópia fiel da origem: aplica tipos sem
  perda e unifica `airport_fee`/`Airport_fee`. A cópia fiel é o arquivo pousado no Volume.
- **Silver reconstruída** por inteiro a partir das versões aprovadas, sem particionamento físico.
- **Tipos:** IDs de fornecedor, zonas, `payment_type`, `RatecodeID` e `passenger_count` viram BIGINT
  (janeiro traz DOUBLE e INT64). DOUBLE com valor não inteiro (ex.: 1.5) bloqueia em vez de truncar.
  `passenger_count` é anulável e preserva zero e nulo.
- **Janela:** embarques em [2023-01-01, 2023-06-01), atribuídos ao mês de embarque, não ao mês do arquivo.
- **Sem deduplicação:** não há chave de corrida; linhas iguais são corridas distintas.
- **Validação antes de publicar:** por (`arquivo_origem`, `sha256`), contagem e soma de `total_amount`
  entre Bronze e Silver com o mesmo filtro; contagem da Bronze = `num_rows` do Parquet pousado; uma
  única carga (`ingerido_em`) por lote. Lote ausente ou divergência bloqueia.
- **Publicação:** o evento `validada` é gravado antes da Gold e é a intenção; o `publicada` só depois
  que a Gold foi escrita. A Gold lê a Silver na versão do último `validada`, não a mais recente.
- **Falha parcial:** rejeições já detectadas são gravadas mesmo quando outro arquivo falha na mesma
  execução. Arquivo já pousado com hash diferente do esperado interrompe a execução sem sobrescrever.
- **Concorrência:** conferir e inserir na Bronze não é atômico. A trava fica no agendador
  (`max_concurrent_runs: 1` no job `pipeline_lote`), que não impede uma execução manual ou outro job
  sobre as mesmas tabelas. Para esses casos, a validação bloqueia se a contagem da Bronze difere do
  `num_rows` do Parquet ou se o lote tem mais de um `ingerido_em`. Uma duplicata exige correção manual.

Premissas declaradas:

- **Tempo sem fuso:** `tpep_*_datetime` é lido como `TIMESTAMP_NTZ`, o relógio local gravado na origem,
  sem conversão. O fuso da sessão não altera mês nem hora de embarque (há teste e critério de aceite
  para isso). Timestamp com fuso na origem bloqueia.
- **Somas monetárias** em `DECIMAL(38,6)`: resultado exato e independente da ordem.
- **Métrica 1:** soma de `total_amount` por mês de embarque e média dos cinco totais. Negativos e
  valores altos ficam: são valores registrados na origem, e excluí-los exigiria uma regra de negócio
  que o case não define. Mês sem dados bloqueia a média.
- **Métrica 2:** média por corrida, por hora de embarque, em maio; zero e nulo ficam fora da média e
  aparecem na cobertura; valores de 7 a 9 ficam.
- **Frota:** só Yellow. A pergunta 2 fala em "todos os táxis da frota"; o escopo carregado é Yellow
  até o negócio confirmar a frota.

O que a exploração dos dados mostrou e como entrou nas regras (números de
[`analysis/saida/respostas.md`](analysis/saida/respostas.md) e da conferência de aceite):

- Janeiro traz `passenger_count` e `RatecodeID` em DOUBLE e IDs em INT64, e a taxa de aeroporto
  aparece como `airport_fee` e como `Airport_fee`: daí a conformação de tipos e o nome único.
- 104 linhas dos arquivos têm embarque fora da janela (16.186.386 − 16.186.282), e 333 embarques do
  período estão em arquivo de outro mês (41 de março no arquivo de abril): daí o mês de embarque.
- 141.407 corridas têm `total_amount` negativo, somando −US$ 3.488.304,77 nos cinco meses (0,77% da
  soma). Sem elas, a média mensal subiria US$ 697.660,95; a premissa mantém os valores da origem.
- Em maio, 101.796 corridas têm `passenger_count` nulo e 59.725 têm zero (4,60% fora da média), e só
  30 têm 7 a 9 passageiros: mantê-las muda a média do mês em 0,000057.

## Duas implementações

Mesmo contrato, mesmas regras e mesmos testes; as saídas são comparadas com `EXCEPT ALL` nos dois sentidos.

1. **Principal, em lote (`src/batch/`):** job PySpark com Delta, fluxo da seção Arquitetura.
2. **Comparativa, SDP (`src/sdp/`):** Auto Loader na Bronze e Spark Declarative Pipelines na Silver e
   na Gold. As transformações são funções puras em `src/sdp/transformacoes.py`, reaproveitando
   `src/batch`; `src/sdp/definicao_pipeline.py` só as declara como tabelas do pipeline.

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
| registro `validada`/`publicada` com versões | regra adaptada, abaixo |

**Regra adaptada: registro de versão no SDP.** Decisão: aceitar o log de eventos como registro, sem
tabela de registro própria.

- No SDP, Silver e Gold são materialized views, sem histórico Delta: `DESCRIBE HISTORY` recusa
  (`EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE`), e não há versão para gravar num evento `validada`.
- A garantia vem de a validação e a Gold rodarem na mesma atualização: a consulta da Gold refaz a
  validação e falha se um lote está reprovado ou ausente, e a Gold fica com o conteúdo anterior.
- O registro é o log de eventos do pipeline, publicado como tabela (`eventos_pipeline`): id da
  atualização, estado da atualização e de cada fluxo, linhas escritas e expectativas por lote.
- Limite: não há um ponteiro de versão como o `publicada` do lote. Não dá para reler a Gold SDP de
  uma atualização anterior; a conferência SDP verifica que a última atualização terminada está
  concluída, com Silver, validação e Gold concluídas e nenhuma expectativa reprovada.

A Gold não lê `validacao_lotes`: numa atualização, a falha de uma expectativa desfaz só o fluxo daquela
tabela, e a Gold leria o conteúdo anterior (aprovado). Por isso a validação está dentro da consulta
da Gold, entrando por UNION ALL (uma junção com a Silver vazia poderia ser eliminada pelo otimizador).
`validacao_lotes` mostra o estado da última publicação: numa atualização que falha, ela continua com o
conteúdo anterior, e o motivo da falha fica no log de eventos.

**O que a comparação `EXCEPT ALL` prova:** nas tabelas comparadas (lote na versão do último
`publicada`; SDP depois da última atualização), Bronze, Silver e Gold dos dois motores têm as mesmas
linhas, com repetição, e os mesmos tipos. A Bronze e a Silver excluem só `ingerido_em`; a Gold compara
as cinco colunas. As contagens são iguais e maiores que zero (16.186.386 na Bronze e 16.186.282 na
Silver e na Gold), então o resultado (0, 0) não é uma comparação vazia.

**O que ela não prova:**

- Que as regras estão certas. O SDP reaproveita de `src/batch` a janela, o filtro de versões, as
  colunas e a conformação de tipos; um erro nessa parte comum aparece igual nos dois lados. Quem confere
  as regras contra uma fonte independente são as referências em DuckDB e os testes de cenário.
- Os caminhos de falha (bloqueios, correção aprovada, lote ausente): ficam com os testes de cenário,
  em dados pequenos, nos dois motores.
- A idempotência SDP entre duas atualizações: ela é transitiva. As verificações depois de cada uma das
  duas atualizações deram (0, 0) contra a mesma versão publicada do lote, e a Bronze não teve escrita
  nova depois da primeira. Não há `EXCEPT ALL` direto entre as duas atualizações, como há no lote.

## Resultados e critérios de aceite

Última conferência: 2026-12-17, com a identidade do código
`15e21605565d1eb28a15047044556e1726d9cfd45c43e4f97ccbaf2bc9859fe5` (seção Execução). Conferência do
lote: 18 critérios, nenhum divergente. Conferência SDP: 17 critérios, nenhum divergente.

| Critério | Referência | Lote | SDP |
|---|---|---|---|
| Linhas nos cinco arquivos (Bronze e `num_rows` do Parquet) | 16.186.386 | 16.186.386 | 16.186.386 |
| Linhas no período (Silver e Gold publicadas) | 16.186.282 | 16.186.282 | 16.186.282 |
| Embarques de março no arquivo de abril | 41 | 41 | 41 |
| Embarques do período em arquivo de outro mês | 333 | 333 | 333 |
| Média dos cinco totais mensais | US$ 90.120.269,65 | 90.120.269,65 | 90.120.269,65 |
| Maio: corridas | 3.513.645 | 3.513.645 | 3.513.645 |
| Maio: corridas na média de passageiros | 3.352.124 | 3.352.124 | 3.352.124 |
| Maio: cobertura | 95,40% | 95,40% | 95,40% |
| Hora de embarque no Spark = leitura pyarrow do arquivo, em vários fusos de sessão | igual | igual | igual |
| Contrato da Gold (cinco colunas e tipos) | 5 colunas | igual | igual |
| SDP x lote, `EXCEPT ALL` nos dois sentidos (Bronze, Silver, Gold) | (0, 0) | — | (0, 0) nas três |

Os critérios também conferem que a versão atual da Silver e da Gold do lote é a do último `publicada`,
que cada lote tem uma única carga e que uma segunda execução não muda nada (Bronze sem linhas novas;
no lote, Silver e Gold iguais por `EXCEPT ALL` entre as duas versões publicadas).

**Procedência das referências:** as oito primeiras linhas da tabela vêm de valores fornecidos de fora
do repositório, calculados em DuckDB sobre os arquivos de origem; a consulta não faz parte do
repositório. A conferência (`validacao/conferir_aceite.py`) compara o pipeline com esses números, mas
não reproduz o cálculo deles. A hora de embarque é conferida dentro da própria conferência, lendo os
arquivos pousados com pyarrow. O job `analises` confere as consultas SQL com as funções de
`src/batch/metricas.py`.

## Execução (bundle)

Os jobs, os pipelines, os schemas e os Volumes de testes e da versão SDP estão em `databricks.yml`
(bundle, `engine: direct`, ambiente serverless `environment_version: "5"` com dependências fixadas).
O workspace vem do perfil da CLI. O schema `workspace.ifood_case` e o Volume `landing` do lote não
pertencem ao bundle e são criados uma vez antes da primeira execução:

```bash
databricks schemas create ifood_case workspace --profile <perfil>
databricks volumes create workspace ifood_case landing MANAGED --profile <perfil>
```

| Recurso | Função |
|---|---|
| job `pipeline_lote` | executa o pipeline com `config/pipeline.json` no schema `workspace.ifood_case`; `max_concurrent_runs: 1` |
| job `conferencia_aceite` | confere os critérios de aceite sobre as versões publicadas; não altera tabelas; grava um JSON de resultado em `landing/_conferencia/` |
| job `pipeline_sdp` | pouso e, se passar, atualização do pipeline `ifood-case-sdp`; `max_concurrent_runs: 1` |
| job `verificacao_sdp` | `EXCEPT ALL` SDP x lote nos dois sentidos e conferência das referências sobre a versão SDP; não altera tabelas; grava um JSON de resultado por tarefa no Volume `resultados` |
| job `analises` | respostas às perguntas sobre a Gold do lote, na versão do último `publicada`; só leitura: não altera tabelas nem grava arquivos, a saída fica no log da tarefa |
| job `testes_cenarios` | roda o pytest; `max_concurrent_runs: 1` |
| pipeline `ifood-case-sdp` | Bronze, Silver, validação e Gold SDP; log de eventos em `eventos_pipeline` |
| pipeline `ifood-case-sdp-testes` | mesmo código no schema de testes, com a configuração gravada pelos testes |
| schema `workspace.ifood_case_sdp`, Volumes `landing` e `resultados` | tabelas do pipeline SDP, versões pousadas e saídas da verificação |
| schema `workspace.ifood_case_testes`, Volume `arquivos` | tabelas e arquivos temporários dos testes, separados do case |

Ordem de execução:

```bash
databricks bundle validate --profile <perfil>
databricks bundle deploy   --profile <perfil>
databricks bundle run testes_cenarios    --profile <perfil>
databricks bundle run pipeline_lote      --profile <perfil>
databricks bundle run conferencia_aceite --profile <perfil>
databricks bundle run analises           --profile <perfil>
databricks bundle run pipeline_sdp       --profile <perfil>
databricks bundle run verificacao_sdp    --profile <perfil>
databricks bundle run testes_cenarios --params filtro=test_sdp --profile <perfil>   # só os testes SDP
```

`analysis/saida/respostas.md` é o trecho da saída do job `analises` entre as linhas
`----- início de respostas.md -----` e `----- fim de respostas.md -----`, copiado sem edição.

Todas as tarefas dos jobs têm `max_retries: 0` e não se repetem sozinhas: uma falha transitória (rede,
serverless indisponível) exige rodar o job de novo. Sem `max_retries`, o serverless repetiu sozinho as
tarefas que falharam nos testes.

**Identidade do código.** Cada tarefa Python dos jobs imprime no início
`identidade do código: sha256=<hash> arquivos=<n>`, calculada sobre os arquivos implantados (regra em
`src/identidade.py`): os `.py`, `.sql` e `.json` de `analysis/`, `config/`, `src/`, `tests/` e
`validacao/`, mais `databricks.yml`. README e outros `.md` ficam fora. Para conferir com um commit:

```bash
mkdir /tmp/ic && git archive <commit> | tar -x -C /tmp/ic && cd /tmp/ic
{ ls databricks.yml; find analysis config src tests validacao -type f \( -name '*.py' -o -name '*.sql' -o -name '*.json' \); } \
  | LC_ALL=C sort | xargs sha256sum --text | sha256sum
```

O `--text` mantém cada linha no formato `<hash>  <caminho>`, que é o da regra. No Linux ele já é o
padrão; no Git Bash do Windows, sem ele, o `sha256sum` marca as linhas com `*` e o resultado muda.

**Custo e efeito de uma nova execução:**

| Job | Efeito |
|---|---|
| `pipeline_lote` | baixa de novo os cinco arquivos (cerca de 264 MB) para conferir os hashes; sem arquivo novo, não insere na Bronze nem toca o landing; cria Silver e Gold numa versão nova com o mesmo conteúdo e grava dois eventos em `controle_publicacoes` |
| `pipeline_sdp` | o pouso baixa e confere de novo; a atualização não lê nada na Bronze e não recalcula a Silver (`MAINTENANCE_TYPE_NO_OP`), mas recalcula a validação e a Gold por inteiro (`COMPLETE_RECOMPUTE`), porque os lotes esperados vêm do manifesto como DataFrame fora do Delta (`INPUT_NOT_IN_DELTA`) |
| `conferencia_aceite`, `verificacao_sdp` | só leem tabelas; gravam um JSON novo |
| `analises` | só lê |
| `testes_cenarios` | cria tabelas e arquivos só em `ifood_case_testes`; atualiza o pipeline de testes |

**Como desfazer.** Para remover o que o bundle criou (jobs, pipelines, schemas e Volumes de testes e
da versão SDP, e os arquivos do bundle no workspace):

```bash
databricks bundle destroy --profile <perfil>
```

O schema `workspace.ifood_case`, o Volume `landing` e as tabelas do lote não pertencem ao bundle e não
são apagados pelo `destroy`. Para removê-los (comandos não executados): `DROP TABLE` em
`bronze_corridas`, `silver_corridas`, `gold_corridas`, `controle_publicacoes` e `controle_rejeicoes`;
depois `databricks volumes delete workspace.ifood_case.landing` e
`databricks schemas delete workspace.ifood_case`.

## Testes de cenário

Cada teste cria tabelas com sufixo único em `workspace.ifood_case_testes` e arquivos em
`/Volumes/workspace/ifood_case_testes/arquivos/execucao/<sufixo>`. Os testes do lote e os unitários
do SDP removem tudo ao final; os de ponta a ponta do SDP não removem as tabelas do pipeline (abaixo).
O relatório JUnit fica em `/Volumes/workspace/ifood_case_testes/arquivos/resultados/pytest_<run_id>.xml`.
A saída do job imprime `spark.version`.

Cenários do lote (`tests/test_cenarios.py`): reenvio idêntico, arquivo corrigido bloqueado até a
aprovação (e depois a soma sobe US$ 2), lote ausente, tipos de janeiro sem perda, valor não inteiro,
embarque fora do mês do arquivo, correção de uma corrida de março no arquivo de abril, duas execuções
com o mesmo resultado, falha de validação que preserva a Gold, carga duplicada, bordas da janela,
fuso da sessão, arquivo indisponível na origem, rejeição gravada quando outro arquivo falha,
divergência só na soma, landing corrompido e tabelas de controle só de inserção.

Testes SDP (`tests/test_sdp.py`): os unitários exercitam as funções de `src/sdp` em DataFrames pequenos.
Os de ponta a ponta atualizam de verdade o pipeline `ifood-case-sdp-testes` pela API de pipelines
(id recebido pelo job em `--pipeline-teste`): cinco meses pequenos comparados ao lote por `EXCEPT ALL`,
segunda atualização sem mudança, correção aprovada, lote ausente, valor não inteiro e versão que volta
a ser aprovada. No lote ausente, o teste também afirma o estado real da Silver: ela é reescrita sem o
lote ausente, enquanto a Gold mantém o conteúdo publicado. As tabelas desse pipeline ficam em
`workspace.ifood_case_testes`, com o sufixo de cada teste (a Bronze não aceita reinício), e continuam
lá depois do teste. Tabelas de datasets que saem da definição do pipeline também continuaram no schema.

`tests/test_identidade.py` confere a regra da identidade do código numa árvore pequena, com o hash
esperado calculado com `sha256sum`.

Limpeza (apagar só com aprovação; comandos não executados): as tabelas
`workspace.ifood_case_testes.t<sufixo>_sdp_*` dos testes de ponta a ponta e os datasets que ficaram de
versões anteriores da definição (`bronze_corridas`, `silver_corridas`, `gold_corridas` e
`validacao_lotes` nesse schema). Confira a lista com `SHOW TABLES IN workspace.ifood_case_testes LIKE 't*_sdp_*'`
e remova uma a uma com `DROP TABLE` (`DROP MATERIALIZED VIEW` para as views). Não foi verificado se o
catálogo aceita remover, fora do pipeline, tabelas que o pipeline criou.

## Durações observadas

Duração de cada execução do job (início ao fim), em 2026-12-17, com os cinco meses reais.

| Job | Duração | Observação |
|---|---|---|
| `pipeline_lote`, 1ª execução | 1 min 24 s | pouso e carga dos cinco meses |
| `pipeline_lote`, 2ª execução | 54 s | sem arquivo novo |
| `conferencia_aceite` | 1 min 8 s a 1 min 18 s | |
| `pipeline_sdp`, 1ª execução | 2 min 27 s | atualização do pipeline: 102,6 s |
| `pipeline_sdp`, 2ª execução | 1 min 55 s | sem arquivo novo; atualização: 70,2 s |
| `verificacao_sdp` | 1 min 42 s a 1 min 55 s | |
| `analises` | 26 s | |
| `testes_cenarios`, bateria completa | 16 min 6 s | 35 testes, todos aprovados; o pytest mede 15 min 36 s |

## Limites conhecidos

- **DBU não medido.** As durações acima são de relógio; o consumo em DBU não foi medido.
- **Efeito do `destroy` não verificado** sobre schemas que ainda têm tabelas e sobre as tabelas criadas
  pelos pipelines.
- **`requirements.txt` não testado localmente:** os testes rodam só no Databricks. O arquivo lista as
  dependências para rodar os testes com Spark local, mas esse caminho não foi executado; a combinação
  de `pyspark` e `delta-spark` fixada nele é hipótese, como diz o comentário do arquivo.
- **Critério de idempotência da Bronze compara relógios diferentes.** A conferência do lote classifica
  as escritas na Bronze pelo horário do commit Delta comparado com `registrado_em` do primeiro
  `publicada` (`current_timestamp`). Na execução de referência a folga foi de 22 s; uma diferença de
  relógio maior que a folga classificaria errado uma escrita perto da publicação. Menor correção:
  gravar `versao_bronze` no evento `validada` e comparar versões, não horários.
- **O pipeline SDP confia no nome do diretório pousado.** Ele registra um fluxo para cada diretório
  `sha256_*` do Volume `landing` do SDP e grava na Bronze o `sha256` tirado do nome, sem recalcular o
  hash. Só a tarefa `pouso` grava nesse Volume; um arquivo copiado à mão entraria na Bronze com esse
  rótulo, mas a Silver e a Gold não o leriam, porque filtram as versões aprovadas no manifesto. Menor
  correção: o pouso grava um marcador (por exemplo, `_conferido` com o hash calculado) e o pipeline só
  aceita diretórios com marcador coerente.
- **Gold recalculada por inteiro.** No lote, cada execução reescreve Silver e Gold por desenho. No SDP,
  uma atualização sem arquivo novo recalcula a validação e a Gold por inteiro (cerca de 70 s nos cinco meses).
- **Manifesto alterado entre as tarefas do `pipeline_sdp`.** O pouso e a atualização leem o manifesto
  em momentos diferentes. Se ele mudar entre as duas tarefas, a Silver filtra pelo manifesto vigente e,
  se faltar a versão aprovada, a validação acusa o lote como ausente e a Gold não muda.

## Critérios de evolução

Propostas, não implementadas; cada uma com o sinal que a justifica.

- **Gold incremental por mês de embarque** quando a janela crescer e a reescrita integral passar do
  tempo aceitável: medir a duração da atualização a cada mês novo.
- **Tabela de registro própria no SDP** se um consumidor precisar fixar uma versão da Gold SDP, como faz
  o `publicada` do lote.
- **Outras frotas** (Green, FHV) se o negócio confirmar que "todos os táxis da frota" as inclui: mesmo
  manifesto e mesmo portão de hash, e a métrica 2 por frota.
- **Correções dos dois limites acima** (versão da Bronze no evento `validada`; marcador do pouso) se a
  conferência passar a rodar perto de escritas ou se outro processo ganhar acesso ao Volume `landing` do SDP.
