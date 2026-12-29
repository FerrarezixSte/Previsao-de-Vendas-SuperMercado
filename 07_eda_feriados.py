# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · EDA · Feriados e eventos (`favorita_silver.feriados`)
# MAGIC Só leitura. 1. Que tipos de feriado e evento existem? 2. Feriado nacional muda as vendas?
# MAGIC
# MAGIC | Tipo | Significado |
# MAGIC |---|---|
# MAGIC | Holiday | feriado; se `transferido`, a folga foi para outro dia |
# MAGIC | Transfer | dia para onde o feriado foi transferido |
# MAGIC | Bridge / Additional | ponte e dia extra de folga |
# MAGIC | Work Day | dia útil para compensar a ponte |
# MAGIC | Event | acontecimento sem folga (terremoto, Copa, Black Friday...) |

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt
import pandas as pd

plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": "#E6E6E6", "axes.axisbelow": True, "font.size": 10})
AZUL, LARANJA, CINZA = "#257DE0", "#F47230", "#8A939C"
fer = ler("silver", "feriados")

# COMMAND ----------

# MAGIC %md ## 1. Composição

# COMMAND ----------

r = fer.agg(F.count("*").alias("n"), F.min("data").alias("ini"), F.max("data").alias("fim"),
            F.sum(F.col("transferido").cast("int")).alias("transf"), F.sum(F.col("feriado_efetivo").cast("int")).alias("efetivos")).first()
print(f"{r.n} registros · {r.ini} a {r.fim} · {r.transf} transferidos · {r.efetivos} dias de folga efetiva")
display(fer.groupBy("tipo").pivot("abrangencia", ["National", "Regional", "Local"]).count().orderBy("tipo"))
print("Eventos:")
display(fer.where("tipo = 'Event'").groupBy("descricao").agg(F.count("*").alias("dias"), F.min("data").alias("primeiro"),
                                                               F.max("data").alias("ultimo")).orderBy("primeiro"))

# COMMAND ----------

# MAGIC %md ## 2. Efeito do feriado nacional nas vendas
# MAGIC Para cada feriado nacional efetivo, comparamos as vendas da rede com a média do mesmo dia da semana nas 2 semanas antes e depois.

# COMMAND ----------

diario = ler("silver", "vendas").groupBy("data").agg(F.sum("vendas").alias("vendas")).toPandas()
diario["data"] = pd.to_datetime(diario.data)
diario = diario.set_index("data").vendas.sort_index()
nac = (fer.where("abrangencia = 'National' AND feriado_efetivo").select("data", "descricao").distinct().toPandas()
       .assign(data=lambda t: pd.to_datetime(t.data)))
nac = nac[nac.data.isin(diario.index)]


def efeito(dia):
    viz = [dia + pd.Timedelta(weeks=k) for k in (-2, -1, 1, 2)]
    ref = diario.reindex(viz).dropna()
    return 100 * (diario[dia] / ref.mean() - 1) if len(ref) else float("nan")


nac["efeito_pct"] = nac.data.map(efeito)
por_feriado = (nac.assign(desc=nac.descricao.str.replace(r"^(Traslado|Puente)\s+", "", regex=True))
               .groupby("desc").efeito_pct.agg(["mean", "count"]).sort_values("mean"))
mostrar(por_feriado.round(1).reset_index())
fig, ax = plt.subplots(figsize=(10, max(3, 0.32 * len(por_feriado))))
ax.barh(por_feriado.index, por_feriado["mean"], color=[LARANJA if x < 0 else AZUL for x in por_feriado["mean"]])
ax.axvline(0, color=CINZA, lw=1)
ax.set(title="Vendas no feriado nacional × mesmo dia da semana nas semanas vizinhas (%)"); plt.tight_layout(); plt.show()
print(f"efeito médio dos feriados nacionais: {nac.efeito_pct.mean():+.1f}%")

# COMMAND ----------


