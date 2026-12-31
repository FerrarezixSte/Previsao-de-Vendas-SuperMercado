# Previsão de vendas por loja · Corporación Favorita

Pipeline de dados completo no **Databricks** (Free Edition), da ingestão à previsão com IA:
arquitetura medalhão **Bronze → Silver → Gold** em **PySpark + Delta Lake**, regras de negócio,
modelos de previsão (**baseline sazonal × Holt-Winters × LightGBM**) e resumos automáticos por loja gerados por **LLM**.

> 🚧 Em construção: Bronze, Silver, data quality, análise exploratória e Gold prontos; modelos e LLM nas próximas etapas.

## Base de dados

[Store Sales – Time Series Forecasting](https://www.kaggle.com/competitions/store-sales-time-series-forecasting) (Kaggle),
da Corporación Favorita, rede de supermercados do Equador. Jan/2013 a ago/2017, 54 lojas e 33 famílias de produto.

| Arquivo | Conteúdo |
|---|---|
| `train.csv` | vendas diárias por loja e família, com nº de itens em promoção |
| `stores.csv` | cadastro das lojas: cidade, estado, tipo e cluster |
| `transactions.csv` | transações por loja e dia |
| `holidays_events.csv` | feriados nacionais, regionais e locais, e eventos |
| `oil.csv` | preço diário do petróleo (a economia do Equador depende dele) |

Na base, `sales` é **quantidade vendida** (unidades, ou kg nos itens a granel), não valor em dinheiro.
Os arquivos não fazem parte do repositório: baixe no Kaggle e envie para o Volume (veja *Como rodar*).

## Arquitetura

![Arquitetura de dados](reports/figures/arquitetura.png)

| Camada | Schema | O que faz |
|---|---|---|
| Bronze | `favorita_bronze` | CSV → Delta sem alterar o conteúdo (tudo como texto) + arquivo de origem, data de ingestão e id da carga |
| Silver | `favorita_silver` | tipos, nomes em português, duplicados, regras de qualidade e **quarentena** das linhas inválidas com o motivo |
| Gold | `favorita_gold` | regras de negócio; calendário, venda por loja × dia e loja × mês, família × mês e indicadores por loja |
| ML | `favorita_ml` | tabela de features, previsões e métricas |
| Controle | `favorita_controle` | log de cada execução e relatório de qualidade |

### Data quality da Bronze

Antes de tratar, o notebook `03_data_quality` mede a qualidade dos dados como chegaram, em 7 dimensões:
**completude, validade, unicidade, domínio, integridade, plausibilidade e cobertura**.
Cada regra recebe a % de linhas sem problema e um status (**OK** ≥ 99,9% · **ATENÇÃO** ≥ 95% · **FALHA** < 95%),
com um exemplo do valor problemático. O placar fica gravado em `favorita_controle.data_quality`, para acompanhar a qualidade a cada carga.

**Resultado na base real** (3.000.888 linhas de vendas): nenhuma regra em FALHA e 57 de 62 em OK.

![Placar de data quality](reports/figures/data_quality_placar.png)

Principais achados:
- **Base estruturalmente limpa:** sem datas ou números inválidos, sem duplicatas, sem loja fora do cadastro e sem venda negativa.
- **25/12 não existe na base** (lojas fechadas no Natal) e **109 dias-loja de 02 a 04/01/2016 têm venda sem transação** registrada.
- **31,3% das linhas são venda zero, mas só 12,2% é zero de fato:** 7,4% vêm de 8 lojas inauguradas depois do início da base,
  11,1% de famílias que só passam a ter registro a partir de 2014 e 0,6% de lojas fechadas no dia (quase tudo em 01/01).
- **4 vendas anômalas** muito acima do padrão: 3 delas logo após o terremoto de abril de 2016, em GROCERY I, e uma em MEATS em out/2016.

### Regras de qualidade da Silver

| Tabela | Chave | Regras |
|---|---|---|
| `lojas` | `id_loja` | id e tipo preenchidos; tipo entre A e E |
| `vendas` | `data`, `id_loja`, `familia` | data válida; loja cadastrada; vendas e itens em promoção ≥ 0; marcações `loja_inaugurada`, `familia_ativa` e `venda_extrema` (vindas do data quality) |
| `transacoes` | `data`, `id_loja` | data válida; loja cadastrada; transações ≥ 0 |
| `feriados` | — | data válida; tipo e abrangência conhecidos; `feriado_efetivo` = dia de folga de fato |
| `petroleo` | `data` | completado para todos os dias com o último preço conhecido; `preco_preenchido` marca os dias completados |

Linhas repetidas na chave ficam uma vez só; as cópias vão para a quarentena como `duplicado`.

### Regras de negócio da Gold

| Regra | O que diz |
|---|---|
| RN01 | A loja só entra a partir da primeira venda (8 lojas abriram durante a base) |
| RN02 | Loja aberta no dia = vendeu algo em alguma família |
| RN03 | Médias por dia usam só dias de loja aberta |
| RN04 | Feriado da loja = nacional, regional do estado dela ou local da cidade dela |
| RN05 | Só conta feriado efetivo (não transferido) |
| RN06 | Dia de pagamento = dia 15 e último dia do mês |
| RN07 | Período do terremoto = 16/04 a 15/05/2016 |
| RN08 | Venda extrema fica no total, mas é contada por dia |
| RN09 | Transação ausente fica nula, não zero |
| RN10 | Mês apto para treino = mês inteiro na base e loja vendendo desde o início do mês |

| Tabela | Grão | Linhas |
|---|---|---|
| `calendario` | dia | 1.688 |
| `vendas_loja_dia` | loja × dia | 84.207 |
| `vendas_loja_mes` | loja × mês (base dos modelos) | 2.808, sendo 2.746 aptas para treino |
| `vendas_familia_mes` | família × mês | 1.848 |
| `kpi_loja` | loja | 54 |

O notebook termina com conferências (somas da Gold = soma da Silver, chaves únicas, nenhuma loja antes da inauguração) e para se alguma falhar.

## Como rodar

1. Crie uma conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition) e importe a pasta `notebooks/`.
2. Rode `00_setup` (cria os schemas e o Volume `raw`).
3. Em *Catalog → workspace → favorita_bronze → Volumes → raw*, envie os 5 CSVs do Kaggle.
4. Rode `01_bronze` e `02_silver`, nesta ordem.
5. Rode `03_data_quality` (avalia a Bronze; pode rodar antes ou depois da Silver).
6. Rode os notebooks de EDA (`04` a `08`), em qualquer ordem.
7. Rode `09_gold` (depende da Silver).

## Estrutura

```
docs/arquitetura.py        gera o diagrama da arquitetura
notebooks/
├── 00_config.py    configuração única (catálogo, schemas, caminhos e funções de gravação e log)
├── 00_setup.py     cria schemas e Volume
├── 01_bronze.py    ingestão fiel
├── 02_silver.py    tipagem, qualidade e quarentena
├── 03_data_quality.py     placar de qualidade da Bronze em 7 dimensões
├── 04_eda_vendas.py       completude, zeros, sazonalidade, dia de pagamento, lojas, famílias, promoções e terremoto
├── 05_eda_lojas.py        cidade, tipo e cluster × volume de vendas
├── 06_eda_transacoes.py   cobertura, relação com vendas e unidades por compra
├── 07_eda_feriados.py     tipos de feriado e efeito do feriado nacional nas vendas
├── 08_eda_petroleo.py     evolução do preço e relação com as vendas
└── 09_gold.py             regras de negócio, calendário, venda por loja (dia e mês), família e KPIs por loja
```

## Painéis

- **Artefato Claude** (`scripts/preparar_painel.py`): gera os arquivos do painel a partir dos CSVs e do placar de qualidade.
- **Databricks AI/BI Dashboard** (`dashboards/dashboard_databricks.sql`): um dataset SQL por bloco, lendo as tabelas Silver e `favorita_controle.data_quality`.
