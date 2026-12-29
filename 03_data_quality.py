# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Data quality da Bronze
# MAGIC Avalia os dados **como chegaram** (Bronze, tudo como texto), antes de qualquer tratamento. Só leitura.
# MAGIC O resultado justifica cada regra da Silver e fica gravado em `favorita_controle.data_quality`.
# MAGIC
# MAGIC | Dimensão | Pergunta |
# MAGIC |---|---|
# MAGIC | **Completude** | o campo está preenchido? |
# MAGIC | **Validade** | o valor tem o formato e o tipo certos (data, inteiro, número)? |
# MAGIC | **Unicidade** | a chave se repete? |
# MAGIC | **Domínio** | o valor está entre os permitidos (ex.: tipo de loja A–E)? |
# MAGIC | **Integridade** | a loja citada existe no cadastro? as tabelas batem entre si? |
# MAGIC | **Plausibilidade** | o valor faz sentido (negativo, extremo, salto brusco)? |
# MAGIC | **Cobertura** | há dias faltando na série? |
# MAGIC
# MAGIC **Status** de cada regra pela % de linhas sem problema: **OK** ≥ 99,9% · **ATENÇÃO** ≥ 95% · **FALHA** < 95%.
# MAGIC Algumas regras são **informativas** (marcadas `info`): descrevem a base, mas não são erro (ex.: venda zero).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt
import numpy as np
from pyspark.sql import Window

plt.rcParams.update({"font.size": 10})
resultados = []          # uma linha por regra avaliada


def avaliar(nome: str, df: DataFrame, regras: list[tuple]) -> None:
    """regras: (dimensão, coluna, regra, condição de PROBLEMA, coluna de exemplo, informativa?). Uma única passada na tabela."""
    aggs = [F.count("*").alias("_n")]
    for i, (_, _, _, cond, ex, _) in enumerate(regras):
        aggs += [F.sum(F.when(cond, 1).otherwise(0)).alias(f"p{i}"),
                 F.first(F.when(cond, F.col(ex).cast("string")), ignorenulls=True).alias(f"e{i}")]
    r = df.agg(*aggs).first()
    for i, (dim, col, regra, _, _, info) in enumerate(regras):
        registrar_regra(nome, dim, col, regra, r["_n"], r[f"p{i}"], r[f"e{i}"], info)


def registrar_regra(nome, dim, col, regra, n, problemas, exemplo=None, info=False):
    pct_ok = 100.0 * (1 - problemas / n) if n else 100.0
    status = "info" if info else ("OK" if pct_ok >= 99.9 else "ATENÇÃO" if pct_ok >= 95 else "FALHA")
    resultados.append((nome, dim, col, regra, int(n), int(problemas), round(pct_ok, 3), status, None if exemplo is None else str(exemplo)[:80]))


vazio = lambda c: F.col(c).isNull() | (F.trim(F.col(c)) == "")
nao_data = lambda c: ~vazio(c) & F.to_date(F.col(c), "yyyy-MM-dd").isNull()
nao_int = lambda c: ~vazio(c) & ~F.trim(F.col(c)).rlike(r"^-?\d+$")
nao_num = lambda c: ~vazio(c) & F.trim(F.col(c)).cast("double").isNull()


def duplicados(nome: str, df: DataFrame, chave: list[str]) -> None:
    n = df.count()
    rep = df.groupBy(*chave).count().where("count > 1")
    extra = rep.agg(F.sum(F.col("count") - 1)).first()[0] or 0
    ex = rep.first()
    registrar_regra(nome, "Unicidade", ", ".join(chave), "chave única", n, extra,
                    None if ex is None else " · ".join(str(ex[c]) for c in chave))


def sem_cadastro(nome: str, df: DataFrame) -> None:
    lojas_ok = ler("bronze", "lojas").select(F.trim("store_nbr").alias("_id")).distinct().withColumn("_ok", F.lit(True))
    j = df.join(lojas_ok, F.trim(df.store_nbr) == lojas_ok._id, "left")
    avaliar(nome, j, [("Integridade", "store_nbr", "loja existe no cadastro", F.col("_ok").isNull(), "store_nbr", False)])


b = {nome: ler("bronze", nome) for nome in ARQUIVOS}

# COMMAND ----------

# MAGIC %md ## Completude de todas as colunas

# COMMAND ----------

for nome, (_, cols) in ARQUIVOS.items():
    avaliar(nome, b[nome], [("Completude", c, "campo preenchido", vazio(c), c, False) for c in cols])

# COMMAND ----------

# MAGIC %md ## Lojas (`stores.csv`)

# COMMAND ----------

avaliar("lojas", b["lojas"], [
    ("Validade", "store_nbr", "inteiro", nao_int("store_nbr"), "store_nbr", False),
    ("Validade", "cluster", "inteiro", nao_int("cluster"), "cluster", False),
    ("Domínio", "type", "tipo entre A e E", ~vazio("type") & ~F.upper(F.trim("type")).isin("A", "B", "C", "D", "E"), "type", False),
])
duplicados("lojas", b["lojas"], ["store_nbr"])
cid = b["lojas"].groupBy("city").agg(F.countDistinct("state").alias("n")).where("n > 1")
registrar_regra("lojas", "Integridade", "city, state", "cada cidade em um só estado",
                b["lojas"].select("city").distinct().count(), cid.count(), (cid.first() or [None])[0])

# COMMAND ----------

# MAGIC %md ## Vendas (`train.csv`)

# COMMAND ----------

v = b["vendas"].withColumn("_s", F.col("sales").cast("double")).withColumn("_p", F.col("onpromotion").cast("double"))
p99 = v.groupBy("family").agg(F.expr("percentile_approx(_s, 0.99)").alias("_p99"))
v = v.join(p99, "family", "left")
avaliar("vendas", v, [
    ("Validade", "id", "inteiro", nao_int("id"), "id", False),
    ("Validade", "date", "data yyyy-MM-dd", nao_data("date"), "date", False),
    ("Validade", "store_nbr", "inteiro", nao_int("store_nbr"), "store_nbr", False),
    ("Validade", "sales", "número", nao_num("sales"), "sales", False),
    ("Validade", "onpromotion", "inteiro", nao_int("onpromotion"), "onpromotion", False),
    ("Plausibilidade", "sales", "venda não negativa", F.col("_s") < 0, "sales", False),
    ("Plausibilidade", "onpromotion", "promoção não negativa", F.col("_p") < 0, "onpromotion", False),
    ("Plausibilidade", "sales", "venda até 5× o percentil 99 da família", F.col("_s") > 5 * F.greatest(F.col("_p99"), F.lit(1.0)), "sales", False),
    ("Plausibilidade", "sales", "venda zero", F.col("_s") == 0, "family", True),
    ("Plausibilidade", "sales", "venda fracionada (kg / granel)", (F.col("_s") > 0) & (F.col("_s") != F.floor("_s")), "family", True),
    ("Plausibilidade", "onpromotion", "item em promoção sem venda no dia", (F.col("_p") > 0) & (F.col("_s") == 0), "family", True),
])
duplicados("vendas", b["vendas"], ["id"])
duplicados("vendas", b["vendas"], ["date", "store_nbr", "family"])
sem_cadastro("vendas", b["vendas"])

# COMMAND ----------

# MAGIC %md ## Transações (`transactions.csv`)

# COMMAND ----------

t = b["transacoes"]
avaliar("transacoes", t, [
    ("Validade", "date", "data yyyy-MM-dd", nao_data("date"), "date", False),
    ("Validade", "store_nbr", "inteiro", nao_int("store_nbr"), "store_nbr", False),
    ("Validade", "transactions", "inteiro", nao_int("transactions"), "transactions", False),
    ("Plausibilidade", "transactions", "transações > 0", F.col("transactions").cast("double") <= 0, "transactions", False),
])
duplicados("transacoes", t, ["date", "store_nbr"])
sem_cadastro("transacoes", t)

# coerência com vendas: dia-loja com venda sem transação e o contrário
vd = (b["vendas"].groupBy(F.trim("date").alias("date"), F.trim("store_nbr").alias("store_nbr"))
      .agg(F.sum(F.col("sales").cast("double")).alias("v")))
tt = t.select(F.trim("date").alias("date"), F.trim("store_nbr").alias("store_nbr"), F.lit(True).alias("_t"))
vt = vd.join(tt, ["date", "store_nbr"], "full")
avaliar("transacoes", vt, [
    ("Integridade", "date, store_nbr", "dia-loja com venda tem transações", (F.col("v") > 0) & F.col("_t").isNull(), "date", False),
    ("Integridade", "date, store_nbr", "dia-loja com transações tem venda", F.col("_t") & (F.coalesce("v", F.lit(0)) == 0), "date", False),
])

# COMMAND ----------

# MAGIC %md ## Feriados (`holidays_events.csv`)

# COMMAND ----------

f = b["feriados"]
estados = [r.state for r in b["lojas"].select(F.trim("state").alias("state")).distinct().collect()]
cidades = [r.city for r in b["lojas"].select(F.trim("city").alias("city")).distinct().collect()]
avaliar("feriados", f, [
    ("Validade", "date", "data yyyy-MM-dd", nao_data("date"), "date", False),
    ("Domínio", "type", "tipo conhecido", ~vazio("type") & ~F.trim("type").isin("Holiday", "Transfer", "Additional", "Bridge", "Work Day", "Event"), "type", False),
    ("Domínio", "locale", "National, Regional ou Local", ~vazio("locale") & ~F.trim("locale").isin("National", "Regional", "Local"), "locale", False),
    ("Domínio", "transferred", "True ou False", ~vazio("transferred") & ~F.lower(F.trim("transferred")).isin("true", "false"), "transferred", False),
    ("Integridade", "locale_name", "feriado regional cita um estado com loja",
     (F.trim("locale") == "Regional") & ~F.trim("locale_name").isin(*estados), "locale_name", False),
    ("Integridade", "locale_name", "feriado local cita uma cidade com loja",
     (F.trim("locale") == "Local") & ~F.trim("locale_name").isin(*cidades), "locale_name", False),
])
duplicados("feriados", f, ["date", "type", "locale", "locale_name", "description"])
n_transf = f.where(F.lower(F.trim("transferred")) == "true").count()
n_destino = f.where(F.trim("type") == "Transfer").count()
registrar_regra("feriados", "Integridade", "transferred, type", "todo feriado transferido tem um dia de destino (Transfer)",
                max(n_transf, 1), max(n_transf - n_destino, 0), f"{n_transf} transferidos · {n_destino} destinos")

# COMMAND ----------

# MAGIC %md ## Petróleo (`oil.csv`)

# COMMAND ----------

o = b["petroleo"]
avaliar("petroleo", o, [
    ("Validade", "date", "data yyyy-MM-dd", nao_data("date"), "date", False),
    ("Validade", "dcoilwtico", "número", nao_num("dcoilwtico"), "dcoilwtico", False),
    ("Plausibilidade", "dcoilwtico", "preço > 0", F.col("dcoilwtico").cast("double") <= 0, "dcoilwtico", False),
])
duplicados("petroleo", o, ["date"])
w = Window.orderBy("_d")
salto = (o.select(F.to_date(F.trim("date")).alias("_d"), F.col("dcoilwtico").cast("double").alias("_v"), "date").where("_v IS NOT NULL")
         .withColumn("_var_s", F.col("_v") / F.lag("_v").over(w) - 1).withColumn("_var", F.abs("_var_s")))
avaliar("petroleo", salto, [("Plausibilidade", "dcoilwtico", "variação diária até 10%", F.col("_var") > 0.10, "date", False)])

# COMMAND ----------

# MAGIC %md ## Cobertura temporal
# MAGIC Dias do calendário sem nenhum registro, por tabela. No petróleo, só dias úteis contam (o mercado não abre no fim de semana).

# COMMAND ----------

datas_vendas = b["vendas"].select(F.to_date(F.trim("date")).alias("d")).distinct()
lim = datas_vendas.agg(F.min("d").alias("ini"), F.max("d").alias("fim")).first()
cal = spark.sql(f"SELECT explode(sequence(DATE'{lim.ini}', DATE'{lim.fim}', INTERVAL 1 DAY)) AS d")
for nome, so_uteis in [("vendas", False), ("transacoes", False), ("petroleo", True)]:
    datas = b[nome].select(F.to_date(F.trim("date")).alias("d")).distinct()
    c = cal.where(F.dayofweek("d").between(2, 6)) if so_uteis else cal
    faltando = c.join(datas, "d", "left_anti").orderBy("d")
    exemplos = ", ".join(r.d.strftime("%d/%m/%Y") for r in faltando.limit(4).collect())
    registrar_regra(nome, "Cobertura", "date", "todos os dias" + (" úteis" if so_uteis else "") + f" de {lim.ini} a {lim.fim}",
                    c.count(), faltando.count(), exemplos or None)

# COMMAND ----------

# MAGIC %md ## Placar de qualidade

# COMMAND ----------

cols = "tabela string, dimensao string, coluna string, regra string, linhas_avaliadas long, linhas_com_problema long, pct_ok double, status string, exemplo string"
dq = spark.createDataFrame(resultados, cols)
ordem = F.when(F.col("status") == "FALHA", 0).when(F.col("status") == "ATENÇÃO", 1).when(F.col("status") == "OK", 2).otherwise(3)
print("Regras com algum problema (inclui as informativas):")
display(dq.where("linhas_com_problema > 0").orderBy(ordem, F.desc("linhas_com_problema")))
print("Placar completo:")
display(dq.orderBy(ordem, F.desc("linhas_com_problema"), "tabela", "dimensao"))
salvar(dq.withColumn("id_carga", F.lit(ID_CARGA)).withColumn("avaliado_em", F.current_timestamp()), "controle", "data_quality", modo="append")

# COMMAND ----------

pdq = dq.toPandas()
regras = pdq[pdq.status != "info"]
mapa = regras.pivot_table(index="tabela", columns="dimensao", values="pct_ok", aggfunc="min")
DIMS = [d for d in ["Completude", "Validade", "Unicidade", "Domínio", "Integridade", "Plausibilidade", "Cobertura"] if d in mapa.columns]
mapa = mapa.reindex(columns=DIMS)
cor = lambda p: "#E6E6E6" if np.isnan(p) else ("#0AAC23" if p >= 99.9 else "#FBB315" if p >= 95 else "#F18A59")
fig, ax = plt.subplots(figsize=(1.5 * len(DIMS) + 2, 0.6 * len(mapa) + 1.4))
for i, tab in enumerate(mapa.index):
    for j, dim in enumerate(DIMS):
        p = mapa.loc[tab, dim]
        ax.add_patch(plt.Rectangle((j, i), 0.96, 0.92, color=cor(p)))
        ax.text(j + 0.48, i + 0.46, "—" if np.isnan(p) else f"{p:.2f}%", ha="center", va="center", fontsize=9)
ax.set(xlim=(0, len(DIMS)), ylim=(len(mapa), 0), xticks=np.arange(len(DIMS)) + 0.48, yticks=np.arange(len(mapa)) + 0.46)
ax.set_xticklabels(DIMS); ax.set_yticklabels(mapa.index); ax.tick_params(length=0)
for s in ax.spines.values():
    s.set_visible(False)
ax.set_title("Pior regra de cada tabela × dimensão (% de linhas sem problema) · verde OK · amarelo ATENÇÃO · laranja FALHA", fontsize=10, loc="left")
plt.tight_layout(); plt.show()

print("Contagem por status:")
print(pdq.status.value_counts().to_string())
print("\nRegras informativas (descrevem a base, não são erro):")
print(pdq[pdq.status == "info"][["tabela", "regra", "linhas_com_problema", "pct_ok"]].assign(pct=lambda t: (100 - t.pct_ok).round(2))
      .drop(columns="pct_ok").to_string(index=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Investigação dos achados
# MAGIC O placar diz **quanto**; aqui olhamos **por quê**, para decidir o tratamento.

# COMMAND ----------

# MAGIC %md ### 1. Por que há tantas vendas zero?
# MAGIC Cada linha com venda zero recebe o primeiro motivo que se aplica, nesta ordem:
# MAGIC loja ainda não inaugurada → família ainda não vendida pela loja → loja fechada no dia (venda total zero) → zero de fato.

# COMMAND ----------

vz = b["vendas"].select(F.to_date(F.trim("date")).alias("data"), F.trim("store_nbr").cast("int").alias("id_loja"),
                        F.trim("family").alias("familia"), F.col("sales").cast("double").alias("vendas")).cache()
n_total = vz.count()
inicio_base = vz.agg(F.min("data")).first()[0]
ini_loja = vz.where("vendas > 0").groupBy("id_loja").agg(F.min("data").alias("primeira_venda_loja"))
ini_fam = vz.where("vendas > 0").groupBy("id_loja", "familia").agg(F.min("data").alias("primeira_venda_familia"))
tot_dia = vz.groupBy("data", "id_loja").agg(F.sum("vendas").alias("total_dia"))

motivo = (F.when(F.col("primeira_venda_loja").isNull() | (F.col("data") < F.col("primeira_venda_loja")), "loja ainda não inaugurada")
          .when(F.col("primeira_venda_familia").isNull() | (F.col("data") < F.col("primeira_venda_familia")), "família ainda não vendida pela loja")
          .when(F.col("total_dia") == 0, "loja fechada no dia")
          .otherwise("zero de fato"))
zeros = (vz.where("vendas = 0").join(ini_loja, "id_loja", "left").join(ini_fam, ["id_loja", "familia"], "left")
         .join(tot_dia, ["data", "id_loja"]).withColumn("motivo", motivo).cache())
display(zeros.groupBy("motivo").count().withColumn("pct_da_base", F.round(100 * F.col("count") / n_total, 1)).orderBy(F.desc("count")))

print("Lojas inauguradas depois do início da base:")
display(ini_loja.where(F.col("primeira_venda_loja") > F.date_add(F.lit(inicio_base), 30)).orderBy("primeira_venda_loja"))

print("Famílias que só começam a ter venda registrada depois do início da base (mediana entre as lojas):")
display(ini_fam.groupBy("familia").agg(F.min("primeira_venda_familia").alias("primeira_na_rede"),
                                       F.expr("percentile_approx(datediff(primeira_venda_familia, DATE'%s'), 0.5)" % inicio_base).alias("_dias"))
        .where("_dias > 30").withColumn("mediana_entre_lojas", F.date_add(F.lit(inicio_base), F.col("_dias"))).drop("_dias")
        .orderBy("mediana_entre_lojas"))

print("Dias em que lojas já abertas tiveram venda total zero (dia e mês mais frequentes):")
display(zeros.where("motivo = 'loja fechada no dia'").select("data", "id_loja").distinct()
        .groupBy(F.date_format("data", "dd/MM").alias("dia_mes")).count().orderBy(F.desc("count")).limit(8))

# COMMAND ----------

# MAGIC %md ### 2. Quais são as vendas extremas?

# COMMAND ----------

p99f = vz.groupBy("familia").agg(F.expr("percentile_approx(vendas, 0.99)").alias("p99_familia"))
ext = (vz.join(p99f, "familia").where(F.col("vendas") > 5 * F.greatest("p99_familia", F.lit(1.0)))
       .withColumn("vezes_p99", F.round(F.col("vendas") / F.col("p99_familia"), 1)).cache())
print("As 10 maiores:")
display(ext.orderBy(F.desc("vendas")).limit(10))
print("Famílias com mais vendas extremas:")
display(ext.groupBy("familia").agg(F.count("*").alias("linhas"), F.array_sort(F.collect_set(F.month("data"))).alias("meses")).orderBy(F.desc("linhas")).limit(6))

# COMMAND ----------

# MAGIC %md ### 3. Dias-loja com venda e sem transação: quando?

# COMMAND ----------

sem_trans = vt.where((F.col("v") > 0) & F.col("_t").isNull())
display(sem_trans.groupBy("date").count().orderBy(F.desc("count")).limit(8))

# COMMAND ----------

# MAGIC %md ### 4. Saltos do petróleo acima de 10% em um dia

# COMMAND ----------

display(salto.where("_var > 0.10").select(F.col("_d").alias("data"), F.col("_v").alias("preco"), F.round(100 * F.col("_var_s"), 1).alias("variacao_pct")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Do problema ao tratamento na Silver
# MAGIC
# MAGIC | Problema encontrado | Tratamento no `02_silver` |
# MAGIC |---|---|
# MAGIC | campo vazio, data ou número inválido | linha vai para a quarentena com o motivo |
# MAGIC | chave duplicada | fica a primeira ocorrência; as cópias vão para a quarentena (`duplicado`) |
# MAGIC | tipo de loja, tipo de feriado ou abrangência fora do domínio | quarentena |
# MAGIC | loja sem cadastro (vendas, transações) | quarentena |
# MAGIC | venda ou promoção negativa | quarentena |
# MAGIC | preço do petróleo vazio e dias sem cotação | completados com o último preço conhecido + `preco_preenchido` |
# MAGIC | feriado transferido | `feriado_efetivo = false` no dia original; o dia `Transfer` é a folga |
# MAGIC | venda zero antes da inauguração ou antes de a família ter registro | mantida, marcada com `loja_inaugurada` e `familia_ativa` |
# MAGIC | venda extrema | mantida, marcada com `venda_extrema` |
# MAGIC | venda fracionada | mantida (itens vendidos por kg) |
# MAGIC | dias sem registro (ex.: 25/12) | mantidos sem linha; tratados na agregação mensal e no modelo |
# MAGIC
# MAGIC ## Conclusões (base completa do Kaggle: 3.000.888 linhas de vendas, 54 lojas, 33 famílias, jan/2013 a ago/2017)
# MAGIC
# MAGIC **1. A base é estruturalmente limpa.** 57 das 62 regras ficam em OK, 56 delas com 100%: nenhuma data, número ou chave inválida,
# MAGIC nenhuma duplicata, nenhuma loja fora do cadastro, nenhum valor fora do domínio e nenhuma venda negativa.
# MAGIC Os 12 feriados transferidos têm, todos, o dia de destino. Não há regra em **FALHA**.
# MAGIC
# MAGIC **2. As 5 regras em ATENÇÃO têm explicação:**
# MAGIC - **25/12 não existe** em nenhum ano (4 dias): as lojas fecham no Natal. Em transações faltam também 01/01/2016 e 03/01/2016.
# MAGIC - **118 dias-loja têm venda e não têm transação**, e 109 deles estão em **02 a 04/01/2016**: falha de registro das transações nesses dias, não das vendas.
# MAGIC - **43 dias sem preço do petróleo (3,5%)**: feriados do mercado americano. A Silver completa com o último preço.
# MAGIC - **4 saltos acima de 10% no petróleo**, entre nov/2014 e fev/2016: são reais, do período de queda forte do preço.
# MAGIC
# MAGIC **3. Venda zero é 31,3% da base, mas só 12,2% é zero de fato.** O resto é estrutural:
# MAGIC - **7,4%: loja ainda não inaugurada.** 8 lojas começam a vender depois do início da base; a loja 52 só em 20/04/2017.
# MAGIC - **11,1%: família ainda não vendida pela loja.** Na maioria das lojas, 9 famílias (ex.: CELEBRATION, PET SUPPLIES, HOME CARE, PRODUCE)
# MAGIC   só têm vendas a partir de 01/2014, e SCHOOL AND OFFICE SUPPLIES, BABY CARE e BOOKS, bem depois. Antes disso, o zero é ausência de registro.
# MAGIC - **0,6%: loja fechada no dia**, quase tudo em 01/01.
# MAGIC
# MAGIC **4. Vendas extremas (279 linhas, 0,01%):** a maioria é sazonal e legítima (material escolar em ago–set, congelados em dezembro).
# MAGIC As 4 maiores são anomalias: GROCERY I nas lojas 2, 20 e 45 entre 18/04 e 02/05/2016 (logo após o terremoto, compras para doação)
# MAGIC e MEATS na loja 39 em 07/10/2016 (89.576 unidades, 57× o percentil 99 da família).
# MAGIC
# MAGIC **5. Ajustes feitos na Silver** (nada apagado, só marcado):
# MAGIC - `loja_inaugurada` e `familia_ativa` em `vendas`, para separar o zero estrutural do zero de fato;
# MAGIC - `venda_extrema` para as linhas acima de 5× o percentil 99 da família;
# MAGIC - para o modelo: deixar de fora os meses antes da inauguração de cada loja e a loja 52, que tem só 4 meses de histórico.
