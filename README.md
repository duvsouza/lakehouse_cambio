# Lakehouse Câmbio: PTAX do Banco Central no Databricks

[![CI](https://github.com/duvsouza/lakehouse_cambio/actions/workflows/ci.yml/badge.svg)](https://github.com/duvsouza/lakehouse_cambio/actions/workflows/ci.yml)

Projeto final da fase Pleno: dado de uma API pública levado até a Gold no Databricks Free Edition, com arquitetura
medalhão, conferências que falham o Job quando não fecham, data quality com rejeitados, MERGE idempotente com versão,
auditoria persistida e testes (pytest no CI + testes de aceitação no Databricks).

## A API

**PTAX do Banco Central, Olinda OData**: `CotacaoMoedaPeriodo(moeda, dataInicial, dataFinalCotacao)`
([documentação](https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/aplicacao#!/recursos)).

- Pública, **sem chave**, resposta em JSON (`{"value": [...]}`).
- Cada dia útil tem **5 boletins**: Abertura (~10h), três Intermediários (~11h, 12h, 13h) e Fechamento (= a PTAX do dia).
- **Fatia:** a moeda (`USD`, `EUR`, `GBP`). Vira o widget `moeda` da Bronze.
- **Volume:** 1.254 boletins por moeda em 2025, bem dentro da cota do Free Edition.
- **Limites:** a API não informa total nem limite na resposta. Pedimos `$top=1000` por mês (um mês tem ~110) e a extração
  **falha** se vier 1000 ou mais, em vez de gravar um mês cortado.
- **Datas:** `MM-DD-AAAA` nos parâmetros e horário de Brasília no `dataHoraCotacao`.
- **Retry:** `src/cambio/extracao.py::chamar`. HTTP 429 e 5xx esperam 1 s, 2 s, 4 s, 8 s… (5 tentativas, timeout de 60 s
  por chamada). Os outros 4xx falham na hora, porque o pedido está errado. Testado em `tests/test_extracao.py`.

## A pergunta de negócio

> Em cada ano, frente a qual moeda forte (dólar, euro, libra) o real mais se valorizou, e em qual o câmbio oscilou mais
> dentro do mesmo dia?

Resultado para 2025 (`cambio.gold.variacao_anual` e `cambio.gold.oscilacao_intradia`):

| Moeda | Fechamento 02/01 | Fechamento 31/12 | Variação no ano | Posição | Amplitude intradia média | Maior amplitude |
|---|---|---|---|---|---|---|
| USD | 6,2086 | 5,5024 | **-11,37%** | 1º | 0,435% | 1,762% (08/04) |
| GBP | 7,6844 | 7,4112 | -3,56% | 2º | 0,442% | **2,057% (10/10)** |
| EUR | 6,3793 | 6,4692 | +1,41% | 3º | **0,454%** | 1,927% (10/10) |

- O real ganhou mais **frente ao dólar** e perdeu para o euro.
- O euro teve a maior amplitude **média** dentro do dia; a libra, o maior **pico** num único dia.

## Arquitetura

```mermaid
flowchart LR
  API[API PTAX<br/>Olinda/BCB] -->|retry + validação<br/>snapshot só se o hash mudar| L[(landing<br/>ptax/MOEDA/ano=/mes=/<br/>extraido_em_hash.json)]
  L -->|Auto Loader<br/>checkpoint por moeda| B[(bronze<br/>ptax_usd/eur/gbp_raw)]
  B -->|snapshot vigente, explode,<br/>tipos, hash, DQ| S[(silver.cotacoes)]
  B -.->|R2 remove| R[(silver.cotacoes_rejeitadas)]
  S -->|SQL| G[(gold<br/>fechamento_mensal<br/>oscilacao_intradia<br/>variacao_anual)]
  B & S & G -.->|métricas, DQ, status| A[(auditoria<br/>extracoes, metricas,<br/>dq_resultados, execucoes)]
```

| Arquivo | O que faz |
|---|---|
| `notebooks/00_setup.sql` | Catálogo `cambio`, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` |
| `notebooks/bronze_ingestao.py` | **Bronze única.** Widgets `moeda`, `ano`, `extrair`. Extrai mês a mês, grava um **snapshot imutável** só quando o conteúdo muda, registra o manifesto e o Auto Loader leva para `cambio.bronze.ptax_<moeda>_raw`. A reconciliação landing × bronze **falha a task** se não fechar |
| `notebooks/03_silver.py` | Snapshot vigente → explode → tipos → hash → data quality → MERGE com versão. Repete o MERGE e exige 0 linhas. Silver × Bronze com `assert` |
| `notebooks/04_gold.sql` | Três Gold com `CREATE OR REPLACE` + `COMMENT`. Conferência Gold × Silver e moedas esperadas com `assert_true` |
| `notebooks/05_auditoria.py` | Última task (`run_if: ALL_DONE`): grava status, duração e erro de cada task e mostra a reconciliação ponta a ponta |
| `src/cambio/` | Código compartilhado por notebooks e testes: `extracao.py` (retry, validação, hash, snapshots), `silver.py` (transformações e MERGE), `auditoria.py` |
| `tests/` | pytest da extração (sem rede, sem Spark): roda no GitHub Actions com ruff |
| `testes/` | Testes de aceitação no Databricks com dados sintéticos em `cambio.teste` (Job `testes_aceitacao`) |
| `databricks.yml` | Job `pipeline_cambio` (3 bronzes em paralelo → 3 silvers em fila → gold → auditoria) e Job `testes_aceitacao` |

## Decisões

**Landing com snapshots imutáveis.** O Auto Loader nunca relê um arquivo que já leu. Por isso, sobrescrever
`mes=MM.json` faria uma correção do BC ficar só na landing. Agora cada extração calcula o SHA-256 canônico dos boletins
do mês e só grava um arquivo **novo** (`<extraido_em>_<hash>.json`) se o conteúdo mudou.
- **Reexecução sem mudança** não cria arquivo.
- **Correção** vira um snapshot novo, que a Silver passa a usar.
- **Histórico:** os snapshots antigos ficam na Bronze.

**Grão da Silver:** 1 linha por `moeda` + `data` + `boletim`, com `boletim` ∈ {`abertura`, `intermediario_1..3`, `fechamento`}.
- **Exemplo:** (`USD`, `2025-04-23`, `fechamento`) → venda 5,6880.
- **Numeração dos intermediários:** pela ordem do horário **dentro do snapshot vigente do mês**. Com snapshots
  coexistindo na Bronze, só o vigente é usado, o que evita intermediários extras.

**Chave do MERGE:** (`moeda`, `data`, `boletim`). A API não tem id.

**Versão:** (`_extraido_em`, `cotado_em`).
1. O snapshot extraído mais recentemente vence.
2. Dentro do snapshot, vence o horário mais recente. Caso real: em **23/04/2025** o Fechamento aparece às 13:06:30.416 e
   às 13:06:30.443, nas três moedas.

O `hash_registro` (SHA-256 do conteúdo do boletim) garante que só há UPDATE quando o conteúdo mudou, inclusive numa
correção **com o mesmo horário**:
```sql
WHEN MATCHED AND s.hash_registro <> t.hash_registro
             AND (s._extraido_em > t._extraido_em OR (s._extraido_em = t._extraido_em AND s.cotado_em >= t.cotado_em))
  THEN UPDATE SET *
```

**Escopo:** nenhum boletim é filtrado. Os dias com menos de 5 boletins são pregões reais e **ficam**: 05/03 (Quarta de
Cinzas, 3), 24/12 (3) e 31/12 (2). A Gold de oscilação mostra quantos dias incompletos entraram em cada mês.
Em 2025, por moeda: **1.254** boletins → **1.253** linhas na Silver (1 resolvido pela versão), sendo **252 fechamentos**.

**Data quality.** Os conflitos de chave são medidos **na entrada**, antes da deduplicação. O resultado de cada regra fica
gravado por execução em `cambio.auditoria.dq_resultados`.

| # | Regra | Violações em 2025 (por moeda) | Destino |
|---|---|---|---|
| R1a | Chave sem nulo | 0 | **O Job falha** |
| R1b | Chave repetida na entrada | 1 (Fechamento de 23/04) | **Resolvida pela versão** e contada |
| R2 | `cotacao_compra > 0` e `cotacao_venda >= cotacao_compra` | 0 | **Sai da Silver** → `cambio.silver.cotacoes_rejeitadas` |
| R3 | Data não está no futuro nem em fim de semana | 0 | **Marca** `data_invalida` em `dq_alerta` |
| R4 | Venda varia até 5% vs. o mesmo boletim do dia útil anterior (máx. observado: EUR 4,05%) | 0 | **Marca** `salto_maior_5pct` |

**Gold em SQL**, com grão e período explícitos:
- `fechamento_mensal` (moeda × mês).
- `oscilacao_intradia` (moeda × mês). A amplitude é `(máx − mín) / abertura`. Um dia **sem abertura** fica com amplitude
  indefinida (NULL), em vez de usar outro boletim como base. Também mostra `dias_incompletos` e `dias_sem_abertura`.
- `variacao_anual` (moeda × **ano**), com ranking `PARTITION BY ano`. Com dois anos carregados, cada ano tem seu
  próprio ranking; é o teste T6.

## Idempotência e reconciliação

| Camada | Mecanismo | Condição de sucesso (falha o Job) |
|---|---|---|
| Landing | Snapshot novo só se o hash mudar | Manifesto `auditoria.extracoes` com todos os meses do ano |
| Bronze | Checkpoint do Auto Loader | Snapshot vigente de cada mês presente **uma vez** e com o mesmo nº de boletins do manifesto |
| Silver | MERGE com hash + versão | 2º MERGE = 0 linhas; `vigente = silver + resolvidas + rejeitadas` |
| Gold | `CREATE OR REPLACE` | `assert_true`: somas de cada Gold = Silver, e todas as moedas esperadas presentes |

## Evidências (Databricks Free Edition, 10/12/2026)

Duas execuções completas do Job `pipeline_cambio`, as duas com **todas as 8 tasks em SUCCESS**:

| | 1ª execução (run `956318128088310`) | 2ª execução (run `453236900608246`) |
|---|---|---|
| Boletins da API (USD / EUR / GBP) | 1.254 / 1.254 / 1.254 | 1.254 / 1.254 / 1.254 |
| Snapshots novos na landing | 12 por moeda | **0** (conteúdo igual) |
| Arquivos lidos pela Bronze | 12 por moeda | **0** (checkpoint) |
| Silver: linhas por moeda | 1.253 | 1.253 |
| MERGE: inseridas / atualizadas | 1.253 / 0 | **0 / 0** |
| 2º MERGE dentro da task | 0 | 0 |
| Gold × Silver (`bate`) | true | true |

Job `testes_aceitacao` (run `656492571437100`): as 3 tasks em SUCCESS. A tabela abaixo é a mesma lista do notebook
`testes/teste_silver.py`.

| Teste | Cenário | Resultado |
|---|---|---|
| T1 | Fechamento republicado | 1 conflito na entrada, fica o mais recente |
| T2 | Reexecução | 2º MERGE com 0 linhas |
| T3 | Revisão com o mesmo horário num snapshot novo | 1 UPDATE; o MERGE seguinte: 0; sem intermediários extras |
| T4 | Venda < compra | Vai para `cotacoes_rejeitadas`, fora da Silver |
| T5 | Dia sem abertura / incompleto | Amplitude indefinida e contagens corretas na Gold |
| T6 | Dois anos | Ranking independente por ano na `variacao_anual` |

## Como rodar

1. No Databricks: Workspace → Create → **Git folder** com a URL deste repositório.
2. Rode `00_setup.sql`, depois `bronze_ingestao.py` e `03_silver.py` (uma vez por moeda), e por fim `04_gold.sql`.
3. Ou pelos Jobs, com o [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html):
   ```bash
   databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse
   databricks bundle validate -p lakehouse
   databricks bundle deploy   -p lakehouse
   databricks bundle run pipeline_cambio  -p lakehouse
   databricks bundle run testes_aceitacao -p lakehouse
   ```
   Para reprocessar sem chamar a API: `--params ano=2025,extrair=nao`.
4. Testes locais: `pip install pytest ruff && ruff check src tests && pytest`.

Para recomeçar uma moeda do zero, apague **juntos** a tabela bronze e o checkpoint
(`DROP TABLE cambio.bronze.ptax_<moeda>_raw` + `dbutils.fs.rm('/Volumes/cambio/bronze/checkpoints/ptax/<MOEDA>', True)`).
