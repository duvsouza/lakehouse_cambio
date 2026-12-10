# Lakehouse Câmbio: PTAX do Banco Central no Databricks

Projeto final da fase Pleno: dado de uma API pública levado até a Gold no Databricks Free Edition, com arquitetura
medalhão, conferências em cada camada, data quality, MERGE idempotente e Job descrito em `databricks.yml`.

## A API

**PTAX do Banco Central, Olinda OData**: `CotacaoMoedaPeriodo(moeda, dataInicial, dataFinalCotacao)`
([documentação](https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/aplicacao#!/recursos)).

- Pública, **sem chave**, resposta em JSON (`{"value": [...]}`).
- Cada dia útil tem **5 boletins**: Abertura (~10h), três Intermediários (~11h, 12h, 13h) e Fechamento (= a PTAX do dia).
  Cada boletim traz `cotacaoCompra`, `cotacaoVenda`, `paridadeCompra`, `paridadeVenda`, `dataHoraCotacao` e `tipoBoletim`.
- **Fatia:** a moeda (`USD`, `EUR`, `GBP`). Vira o widget `moeda` da Bronze.
- **Volume:** ~1.254 boletins por moeda por ano, bem dentro da cota do Free Edition.
- **Limites:** a API não informa total nem limite na resposta. O extract pede no máximo `$top=1000` por mês (um mês tem ~110)
  e **falha** se vier 1000 ou mais, em vez de gravar um mês cortado.
- **Datas:** `MM-DD-AAAA` nos parâmetros e horário de Brasília no `dataHoraCotacao`.

## A pergunta de negócio

> Em 2025, frente a qual moeda forte (dólar, euro, libra) o real mais se valorizou, e em qual o câmbio oscilou mais
> dentro do mesmo dia?

Resposta esperada, calculada direto da API antes de rodar o pipeline (conferir com `cambio.gold.variacao_anual`):

| Moeda | Fechamento 02/01/2025 | Fechamento 31/12/2025 | Variação |
|---|---|---|---|
| USD | 6,2086 | 5,5024 | **-11,37%**: o real se valorizou mais frente ao dólar |
| GBP | 7,6844 | 7,4112 | -3,56% |
| EUR | 6,3793 | 6,4692 | +1,41%: o real perdeu para o euro |

## Desenho das camadas

```
API PTAX ──► landing (volume)                ──► bronze                     ──► silver                  ──► gold
             /Volumes/cambio/bronze/landing/     cambio.bronze.ptax_usd_raw     cambio.silver.cotacoes      fechamento_mensal
               ptax/<MOEDA>/ano=AAAA/mes=MM.json  cambio.bronze.ptax_eur_raw     (todas as moedas)           oscilacao_intradia
                                                  cambio.bronze.ptax_gbp_raw                                 variacao_anual
```

| Notebook | O que faz |
|---|---|
| `notebooks/00_setup.sql` | Catálogo `cambio`, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` |
| `notebooks/bronze_ingestao.py` | **Bronze única.** Widgets `moeda`, `ano`, `extrair`. Extrai mês a mês com retry (429/5xx), confere e grava os bytes da resposta. Depois o Auto Loader (checkpoint por moeda) leva para `cambio.bronze.ptax_<moeda>_raw` com `_ingested_at` e `_source_file` |
| `notebooks/03_silver.py` | Explode, tipa, define o grão, aplica data quality e faz o MERGE com versão. Repete o MERGE e exige 0 linhas |
| `notebooks/04_gold.sql` | Três tabelas Gold com `CREATE OR REPLACE` + `COMMENT` e a conferência da soma contra a Silver |
| `databricks.yml` | Job `pipeline_cambio`: 3 bronzes em paralelo → 3 silvers em fila → gold |

## Decisões

**Grão da Silver:** 1 linha por `moeda` + `data` + `boletim`, com `boletim` ∈ {`abertura`, `intermediario_1`,
`intermediario_2`, `intermediario_3`, `fechamento`}. Os intermediários são numerados pela ordem do horário no dia.
Escolhi o boletim, e não só o fechamento, para responder à parte "oscilou dentro do dia".

**Chave do MERGE:** (`moeda`, `data`, `boletim`). A API não tem id. Essa combinação identifica um boletim de forma estável.

**Versão:** `cotado_em` (o `dataHoraCotacao`). A API não tem campo de "última atualização". Mas, quando o BC republica um
boletim, ele volta com horário mais recente. Caso real: em **23/04/2025** o Fechamento aparece duas vezes, às 13:06:30.416 e às
13:06:30.443. Regra: `WHEN MATCHED AND s.cotado_em > t.cotado_em THEN UPDATE`. A versão mais recente vence, e reprocessar o
mesmo dado não muda nada.

**Escopo:** nenhum boletim é filtrado. Os dias com menos de 5 boletins são pregões reais e **ficam**: 05/03 (Quarta de
Cinzas, 3 boletins), 24/12 (3) e 31/12 (2). O Fechamento duplicado de 23/04 vira 1 linha.
Contagem em 2025, por moeda: **1.254** boletins na API → **1.253** linhas na Silver (1 removida pela versão),
sendo 252 aberturas, 251/249/249 intermediários e **252 fechamentos**.

**Data quality**, a partir do dado observado em 2025:

| # | Regra | Violações em 2025 | Destino |
|---|---|---|---|
| R1 | Chave sem nulo e sem repetição | 0 | **O Job falha** (`raise`). Com a chave quebrada, o MERGE fica errado |
| R2 | `cotacao_compra > 0` e `cotacao_venda >= cotacao_compra` | 0 | **Sai da Silver**. Cotação impossível |
| R3 | Data não está no futuro nem em fim de semana | 0 | **Fica com marca** `data_invalida` em `dq_alerta` |
| R4 | Venda varia até 5% em relação ao mesmo boletim do dia útil anterior | 0 (máximo observado: EUR 4,05%, USD 3,59%, GBP 3,07%) | **Fica com marca** `salto_maior_5pct`. Pode ser real, precisa de olho humano |

**Idempotência:**
- **Landing:** caminho determinístico (`mes=MM.json`), então reextrair sobrescreve o arquivo do mês.
- **Bronze:** o checkpoint do Auto Loader não relê arquivo já lido.
- **Silver:** o notebook roda o MERGE uma segunda vez e faz `assert num_affected_rows == 0`.

**Gold em SQL** (camada do negócio, código simples):
- `fechamento_mensal`: PTAX de fechamento por moeda e mês (média, mínima, máxima, variação no mês).
- `oscilacao_intradia`: amplitude `(máx − mín) / abertura` entre os boletins do dia, por moeda e mês, com o dia mais agitado.
- `variacao_anual`: primeiro e último fechamento, variação e ranking. É a resposta direta à pergunta.
- Conferência: a soma de dias e boletins de cada Gold é igual à contagem da Silver (`bate = true`).

## Conferências por camada

| Camada | Conferência | Esperado (2025, por moeda) |
|---|---|---|
| Landing × API | Cada mês: recebidos < limite e todas as datas dentro da janela pedida. Total impresso | 12 arquivos, 1.254 boletins |
| Bronze × landing | `sum(size(value))` por arquivo/mês | 1.254 |
| Silver × Bronze | `bronze = silver + removidas (versão + R2)` (`assert`) | 1.254 = 1.253 + 1 |
| Gold × Silver | Soma dos dias/boletins de cada Gold = contagem da Silver | 252 fechamentos, 1.253 boletins |

## Como rodar

1. No Databricks: Workspace → Create → **Git folder** com a URL deste repositório.
2. Rode `00_setup.sql`, depois `bronze_ingestao.py` (uma vez por moeda), `03_silver.py` (uma vez por moeda) e `04_gold.sql`.
3. Ou pelo Job, com o [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html):
   ```bash
   databricks auth login --host https://<seu-workspace>.cloud.databricks.com --profile lakehouse
   databricks bundle validate -p lakehouse
   databricks bundle deploy   -p lakehouse
   databricks bundle run pipeline_cambio -p lakehouse
   ```
   Para reprocessar sem chamar a API: `--params ano=2025,extrair=nao`.

Para recomeçar uma moeda do zero, apague **juntos** a tabela bronze e o checkpoint
(`DROP TABLE cambio.bronze.ptax_<moeda>_raw` + `dbutils.fs.rm('/Volumes/cambio/bronze/checkpoints/ptax/<MOEDA>', True)`).
