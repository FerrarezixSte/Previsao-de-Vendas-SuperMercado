# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · EDA · Lojas (`favorita_silver.lojas`)
# MAGIC Perfil das lojas e como o perfil se relaciona com o volume de vendas. Só leitura.
# MAGIC 1. Onde ficam as lojas e como se distribuem por tipo e cluster?
# MAGIC 2. Tipo e cluster explicam o volume de vendas?
# MAGIC 3. Toda loja do cadastro tem vendas, e toda loja com vendas está no cadastro?

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt
import pandas as pd

plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": "#E6E6E6", "axes.axisbelow": True, "font.size": 10})
AZUL = "#257DE0"

lojas = ler("silver", "lojas")
vol = (ler("silver", "vendas").groupBy("id_loja")
       .agg(F.sum("vendas").alias("vendas"), F.countDistinct(F.when(F.col("vendas") > 0, F.col("data"))).alias("dias_com_venda"))
       .withColumn("venda_media_dia", F.col("vendas") / F.col("dias_com_venda")))
lj = lojas.join(vol, "id_loja", "left").toPandas()

# COMMAND ----------

# MAGIC %md ## 1. Cadastro

# COMMAND ----------

print(f"{len(lj)} lojas · {lj.cidade.nunique()} cidades · {lj.estado.nunique()} estados · "
      f"{lj.tipo_loja.nunique()} tipos · {lj.cluster.nunique()} clusters")
for col in ["estado", "cidade", "tipo_loja", "cluster"]:
    print(f"\n{col}:"); print(lj[col].value_counts().head(10).to_string())

# COMMAND ----------

# MAGIC %md ## 2. Perfil × volume de vendas

# COMMAND ----------

fig, axs = plt.subplots(1, 2, figsize=(13, 3.8))
for ax, col in zip(axs, ["tipo_loja", "cluster"]):
    g = lj.groupby(col).venda_media_dia.agg(["mean", "count"]).sort_values("mean", ascending=False)
    ax.bar(g.index.astype(str), g["mean"] / 1e3, color=AZUL)
    for i, (m, n) in enumerate(zip(g["mean"], g["count"])):
        ax.text(i, m / 1e3, f"{n} lojas", ha="center", va="bottom", fontsize=7)
    ax.set(title=f"Venda média por dia por loja, por {col} (mil unidades)")
plt.tight_layout(); plt.show()

cidades = lj.groupby("cidade").agg(lojas=("id_loja", "count"), vendas=("vendas", "sum")).sort_values("vendas", ascending=False)
cidades["pct_vendas"] = (100 * cidades.vendas / cidades.vendas.sum()).round(1)
mostrar(cidades.head(10).reset_index())
# COMMAND ----------

# MAGIC %md ## 3. Cadastro × vendas

# COMMAND ----------

sem_venda = lj[lj.vendas.isna() | (lj.vendas == 0)]
ids_venda = {r.id_loja for r in ler("silver", "vendas").select("id_loja").distinct().collect()}
sem_cadastro = sorted(ids_venda - set(lj.id_loja))
print(f"lojas cadastradas sem vendas: {len(sem_venda)} · lojas com vendas sem cadastro: {len(sem_cadastro)}")
q = ler("silver", "_quarentena").where(F.col("tabela").isin("lojas", "vendas")).groupBy("tabela", "motivo").count()
display(q)

# COMMAND ----------


