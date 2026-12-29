# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · EDA · Transações (`favorita_silver.transacoes`)
# MAGIC Número de transações (compras) por loja e dia. Só leitura.
# MAGIC 1. A tabela cobre os mesmos dias e lojas que as vendas?
# MAGIC 2. Transações e unidades vendidas andam juntas?
# MAGIC 3. Quantas unidades saem por compra, e isso muda entre tipos de loja?

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt
import pandas as pd

plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": "#E6E6E6", "axes.axisbelow": True, "font.size": 10})
AZUL, CINZA = "#257DE0", "#8A939C"

t = ler("silver", "transacoes")
vd = ler("silver", "vendas").groupBy("data", "id_loja").agg(F.sum("vendas").alias("vendas"))
base = vd.join(t, ["data", "id_loja"], "left").join(ler("silver", "lojas").select("id_loja", "tipo_loja"), "id_loja", "left").cache()

# COMMAND ----------

# MAGIC %md ## 1. Cobertura

# COMMAND ----------

r = t.agg(F.count("*").alias("linhas"), F.min("data").alias("ini"), F.max("data").alias("fim"),
          F.countDistinct("id_loja").alias("lojas")).first()
cob = base.agg(F.sum((F.col("vendas") > 0).cast("int")).alias("dias_loja_com_venda"),
               F.sum(((F.col("vendas") > 0) & F.col("transacoes").isNull()).cast("int")).alias("com_venda_sem_transacao")).first()
print(f"""{r.linhas:,} linhas · {r.ini} a {r.fim} · {r.lojas} lojas
dias-loja com venda: {cob.dias_loja_com_venda:,} · sem registro de transações: {cob.com_venda_sem_transacao:,} ({100 * cob.com_venda_sem_transacao / cob.dias_loja_com_venda:.2f}%)""")

# COMMAND ----------

# MAGIC %md ## 2. Transações × unidades vendidas

# COMMAND ----------

ok = base.where("transacoes IS NOT NULL AND vendas > 0")
corr = ok.stat.corr("transacoes", "vendas")
print(f"correlação entre transações e unidades vendidas (loja × dia): {corr:.2f}")

amostra = ok.sample(fraction=min(1.0, 5000 / max(1, ok.count())), seed=42).toPandas()
fig, ax = plt.subplots(figsize=(7, 5))
ax.scatter(amostra.transacoes, amostra.vendas / 1e3, s=4, alpha=0.3, color=AZUL)
ax.set(title="Transações × unidades vendidas por loja e dia (amostra)", xlabel="transações", ylabel="mil unidades")
plt.tight_layout(); plt.show()

semanal = (t.groupBy(F.dayofweek("data").alias("dia")).agg(F.avg("transacoes").alias("media")).toPandas().sort_values("dia"))
semanal["nome"] = semanal.dia.map({1: "dom", 2: "seg", 3: "ter", 4: "qua", 5: "qui", 6: "sex", 7: "sáb"})
fig, ax = plt.subplots(figsize=(8, 3.3))
ax.bar(semanal.nome, semanal.media / semanal.media.mean(), color=AZUL); ax.axhline(1, color=CINZA, lw=1)
ax.set(title="Transações por dia da semana (1 = média)"); plt.tight_layout(); plt.show()

# COMMAND ----------

# MAGIC %md ## 3. Unidades por transação

# COMMAND ----------

upt = (ok.groupBy("tipo_loja").agg((F.sum("vendas") / F.sum("transacoes")).alias("unidades_por_transacao"),
                                   F.avg("transacoes").alias("transacoes_dia")).orderBy("tipo_loja"))
display(upt)
mensal = (ok.groupBy(F.trunc("data", "month").alias("mes")).agg((F.sum("vendas") / F.sum("transacoes")).alias("upt")).toPandas()
          .sort_values("mes"))
fig, ax = plt.subplots(figsize=(12, 3.3))
ax.plot(pd.to_datetime(mensal.mes), mensal.upt, color=AZUL, marker="o", ms=3)
ax.set(title="Unidades por transação na rede, por mês"); plt.tight_layout(); plt.show()

# COMMAND ----------


