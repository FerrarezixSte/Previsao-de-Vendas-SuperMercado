# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · EDA · Preço do petróleo (`favorita_silver.petroleo`)
# MAGIC O Equador depende da exportação de petróleo: a queda do preço pode afetar a renda e o consumo. Só leitura.
# MAGIC 1. Como o preço evoluiu e quantos dias foram completados na Silver?
# MAGIC 2. O preço se relaciona com as vendas da rede?

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt
import pandas as pd

plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": "#E6E6E6", "axes.axisbelow": True, "font.size": 10})
AZUL, LARANJA = "#257DE0", "#F47230"
oil = ler("silver", "petroleo").toPandas().assign(data=lambda t: pd.to_datetime(t.data)).set_index("data").sort_index()

# COMMAND ----------

# MAGIC %md ## 1. Série do preço

# COMMAND ----------

print(f"{len(oil)} dias · {100 * oil.preco_preenchido.mean():.1f}% completados (fins de semana e lacunas) · "
      f"de US$ {oil.preco_petroleo.iloc[0]:.2f} para US$ {oil.preco_petroleo.iloc[-1]:.2f}")
print(f"máximo US$ {oil.preco_petroleo.max():.2f} em {oil.preco_petroleo.idxmax():%m/%Y} · mínimo US$ {oil.preco_petroleo.min():.2f} em {oil.preco_petroleo.idxmin():%m/%Y}")
fig, ax = plt.subplots(figsize=(12, 3.8))
ax.plot(oil.index, oil.preco_petroleo, color=AZUL, lw=1.2)
ax.set(title="Preço do petróleo WTI (US$ por barril)"); plt.tight_layout(); plt.show()

# COMMAND ----------

# MAGIC %md ## 2. Petróleo × vendas (mensal)
# MAGIC Duas leituras: nível (preço × vendas) e variação (mudança do preço × mudança das vendas), com defasagem de 0 a 6 meses.
# MAGIC Correlação não é causa: as duas séries podem só ter tendências no mesmo período.

# COMMAND ----------

vendas = (ler("silver", "vendas").groupBy(F.trunc("data", "month").alias("mes")).agg(F.sum("vendas").alias("vendas"))
          .toPandas().assign(mes=lambda t: pd.to_datetime(t.mes)).set_index("mes").vendas.sort_index())
preco = oil.preco_petroleo.resample("MS").mean()
m = pd.concat([vendas, preco], axis=1, join="inner").iloc[:-1]    # tira o último mês (pode ser parcial)
corr = pd.DataFrame([{"defasagem_meses": k,
                      "corr_nivel": m.vendas.corr(m.preco_petroleo.shift(k)),
                      "corr_variacao": m.vendas.pct_change(12).corr(m.preco_petroleo.pct_change(12).shift(k))} for k in range(7)]).round(2)
mostrar(corr)
# as duas séries num mesmo eixo, como índice (1º mês = 100), para não usar dois eixos com escalas diferentes
idx = 100 * m / m.iloc[0]
fig, ax = plt.subplots(figsize=(12, 3.8))
ax.plot(idx.index, idx.vendas, color=AZUL, lw=1.6, label="vendas da rede")
ax.plot(idx.index, idx.preco_petroleo, color=LARANJA, lw=1.6, label="preço do petróleo")
ax.axhline(100, color="#8A939C", lw=1)
ax.set(title=f"Vendas mensais e preço do petróleo (índice, {m.index[0]:%m/%Y} = 100)")
ax.legend(frameon=False); plt.tight_layout(); plt.show()

# COMMAND ----------


