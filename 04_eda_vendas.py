# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · EDA · Vendas (`favorita_silver.vendas`)
# MAGIC Análise exploratória da tabela principal, só leitura. Perguntas que guiam a análise:
# MAGIC 1. A série está completa (todas as lojas, famílias e dias)?
# MAGIC 2. Quanto da base é venda zero, e por quê?
# MAGIC 3. Qual o padrão no tempo: tendência, sazonalidade anual, dia da semana e dia do mês?
# MAGIC 4. Como as vendas se dividem entre lojas e famílias de produto?
# MAGIC 5. Promoção e terremoto de abr/2016 aparecem nos dados?
# MAGIC
# MAGIC `vendas` = quantidade vendida (unidades ou kg), não valor em dinheiro.

# COMMAND ----------

# MAGIC %pip install statsmodels --quiet

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

plt.rcParams.update({"axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "grid.color": "#E6E6E6", "axes.axisbelow": True, "figure.figsize": (12, 4), "font.size": 10})
AZUL, LARANJA, CINZA = "#257DE0", "#F47230", "#8A939C"
mil = lambda x: f"{x / 1e3:,.0f} mil".replace(",", ".")

v = ler("silver", "vendas").cache()
diario = v.groupBy("data").agg(F.sum("vendas").alias("vendas"), F.sum("itens_em_promocao").alias("promo")).toPandas()
diario["data"] = pd.to_datetime(diario.data)
diario = diario.set_index("data").sort_index()

# COMMAND ----------

# MAGIC %md ## 1. Estrutura e completude

# COMMAND ----------

r = v.agg(F.count("*").alias("linhas"), F.min("data").alias("inicio"), F.max("data").alias("fim"),
          F.countDistinct("id_loja").alias("lojas"), F.countDistinct("familia").alias("familias"),
          F.countDistinct("data").alias("dias_com_dados")).first()
calendario = pd.date_range(r.inicio, r.fim)
faltando = calendario.difference(diario.index)
esperado = len(calendario) * r.lojas * r.familias
print(f"""{r.linhas:,} linhas · {r.inicio} a {r.fim} ({len(calendario)} dias)
{r.lojas} lojas · {r.familias} famílias · {r.dias_com_dados} dias com dados
linhas esperadas (dias × lojas × famílias): {esperado:,} · cobertura {100 * r.linhas / esperado:.2f}%
dias sem nenhum registro: {len(faltando)} → {', '.join(d.strftime('%d/%m/%Y') for d in faltando)}""")

# COMMAND ----------

# MAGIC %md ## 2. Vendas zero
# MAGIC Zero pode ser loja ainda não inaugurada, família que a loja não vende, ou dia sem venda de fato.

# COMMAND ----------

zeros = v.agg(F.avg((F.col("vendas") == 0).cast("int")).alias("pct")).first().pct
print(f"linhas com venda zero: {100 * zeros:.1f}%")

por_familia = (v.groupBy("familia").agg(F.avg((F.col("vendas") == 0).cast("int")).alias("pct_zero"),
                                        F.sum("vendas").alias("vendas"))
               .toPandas().sort_values("pct_zero", ascending=False))
por_familia["pct_zero"] = (100 * por_familia.pct_zero).round(1)
mostrar(por_familia.head(10))
# combinações loja × família que nunca venderam nada no período todo
nunca = v.groupBy("id_loja", "familia").agg(F.sum("vendas").alias("t")).where("t = 0")
print(f"loja × família que nunca venderam: {nunca.count()} combinações")
display(nunca.groupBy("familia").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md ## 3. Série diária da rede

# COMMAND ----------

fig, ax = plt.subplots()
ax.plot(diario.index, diario.vendas / 1e3, color="#BBBBBB", lw=0.6, label="diário")
ax.plot(diario.index, diario.vendas.rolling(7, center=True).mean() / 1e3, color=AZUL, lw=1.6, label="média móvel de 7 dias")
ax.axvline(pd.Timestamp("2016-04-16"), color=LARANJA, ls="--", lw=1)
ax.text(pd.Timestamp("2016-04-16"), ax.get_ylim()[1] * 0.95, " terremoto", color=LARANJA)
ax.set(title="Vendas diárias da rede (mil unidades)", ylabel="mil unidades")
ax.legend(frameon=False); plt.tight_layout(); plt.show()

dias_baixos = diario.vendas.nsmallest(8).rename("vendas").reset_index()
dias_baixos["data"] = dias_baixos.data.dt.strftime("%d/%m/%Y (%a)")
mostrar(dias_baixos)
# COMMAND ----------

# MAGIC %md ## 4. Mensal: tendência, crescimento e sazonalidade

# COMMAND ----------

mensal = diario.vendas.resample("MS").sum()
completos = mensal[mensal.index < mensal.index.max()] if diario.index.max().day < 28 else mensal  # último mês pode ser parcial
tab = pd.DataFrame({"vendas": completos, "var_mes_pct": 100 * completos.pct_change(), "var_ano_pct": 100 * completos.pct_change(12)}).round(1)

fig, ax = plt.subplots()
ax.bar(completos.index, completos / 1e6, width=20, color=AZUL)
ax.set(title="Vendas mensais da rede (milhões de unidades)", ylabel="milhões"); plt.tight_layout(); plt.show()
mostrar(tab.reset_index().rename(columns={"data": "mes"}).assign(mes=lambda t: t.mes.dt.strftime("%Y-%m")))
anual = completos.groupby(completos.index.year).agg(["sum", "count"])
anual["media_mensal"] = anual["sum"] / anual["count"]
print("média mensal por ano (anos completos e parciais):")
print((anual.media_mensal / 1e6).round(2).to_string())

indice = completos / completos.groupby(completos.index.year).transform("mean")
idx_mes = indice.groupby(indice.index.month).mean()
fig, ax = plt.subplots(figsize=(10, 3.5))
ax.bar(idx_mes.index, idx_mes, color=[LARANJA if v == idx_mes.max() else AZUL for v in idx_mes])
ax.axhline(1, color=CINZA, lw=1)
ax.set(title="Índice sazonal mensal (1 = média do ano)", xticks=range(1, 13)); plt.tight_layout(); plt.show()

# COMMAND ----------

# MAGIC %md ## 5. Dia da semana e dia do mês
# MAGIC No Equador, o salário do setor público sai nos dias 15 e no último dia do mês: o dia do mês pode mostrar isso.

# COMMAND ----------

d = diario.assign(dia_semana=diario.index.dayofweek, dia_mes=diario.index.day)
DS = ["seg", "ter", "qua", "qui", "sex", "sáb", "dom"]
semana = d.groupby("dia_semana").vendas.mean()
mes = d.groupby("dia_mes").vendas.mean()
fig, axs = plt.subplots(1, 2, figsize=(13, 3.6), gridspec_kw={"width_ratios": [1, 2.2]})
axs[0].bar(DS, semana / semana.mean(), color=AZUL); axs[0].axhline(1, color=CINZA, lw=1)
axs[0].set(title="Dia da semana (1 = média)")
axs[1].bar(mes.index, mes / mes.mean(), color=[LARANJA if x in (1, 15, 16, 30, 31) else AZUL for x in mes.index])
axs[1].axhline(1, color=CINZA, lw=1); axs[1].set(title="Dia do mês (1 = média; laranja = 1º, 15, 16 e fim do mês)")
plt.tight_layout(); plt.show()

# COMMAND ----------

# MAGIC %md ## 6. Lojas: inauguração e volume

# COMMAND ----------

lojas = (v.groupBy("id_loja").agg(F.min(F.when(F.col("vendas") > 0, F.col("data"))).alias("primeira_venda"),
                                  F.sum("vendas").alias("vendas"),
                                  F.countDistinct(F.when(F.col("vendas") > 0, F.col("data"))).alias("dias_com_venda"))
         .toPandas().sort_values("vendas", ascending=False))
novas = lojas[pd.to_datetime(lojas.primeira_venda) > pd.Timestamp(r.inicio) + pd.Timedelta(days=30)]
print(f"lojas que começaram a vender depois do início da base: {len(novas)}")
mostrar(novas.sort_values("primeira_venda"))
fig, ax = plt.subplots(figsize=(12, 3.8))
ax.bar(lojas.id_loja.astype(str), lojas.vendas / 1e6, color=AZUL)
ax.set(title="Vendas totais por loja (milhões de unidades)", xlabel="id da loja"); plt.xticks(fontsize=7); plt.tight_layout(); plt.show()
top5 = lojas.head(5).vendas.sum() / lojas.vendas.sum()
print(f"as 5 maiores lojas: {100 * top5:.1f}% das vendas")

# COMMAND ----------

# MAGIC %md ## 7. Famílias de produto

# COMMAND ----------

fam = por_familia.sort_values("vendas", ascending=False)
fam["pct"] = 100 * fam.vendas / fam.vendas.sum()
fig, ax = plt.subplots(figsize=(10, 7))
f15 = fam.head(15).iloc[::-1]
ax.barh(f15.familia, f15.pct, color=AZUL)
for i, p in enumerate(f15.pct):
    ax.text(p + 0.3, i, f"{p:.1f}%", va="center", fontsize=8)
ax.set(title="Participação das 15 maiores famílias nas vendas (%)"); plt.tight_layout(); plt.show()
print(f"as 3 maiores famílias somam {fam.head(3).pct.sum():.1f}% das unidades")

# COMMAND ----------

# MAGIC %md ## 8. Promoções
# MAGIC `itens_em_promocao` = quantos itens da família estavam em promoção na loja naquele dia.

# COMMAND ----------

promo_mes = diario.promo.resample("MS").sum()
fig, ax = plt.subplots(figsize=(12, 3.5))
ax.bar(promo_mes.index, promo_mes / 1e3, width=20, color=AZUL)
ax.set(title="Itens em promoção por mês (mil)"); plt.tight_layout(); plt.show()
inicio_promo = promo_mes[promo_mes > 0].index.min()
print("primeiro mês com promoção registrada:", inicio_promo.strftime("%m/%Y") if pd.notna(inicio_promo) else "nenhum")

# efeito bruto: venda média com e sem promoção, por família (só a partir do 1º mês com promoção)
lift = (v.where(F.col("data") >= F.lit(str(inicio_promo.date())))
        .groupBy("familia").agg(F.avg(F.when(F.col("itens_em_promocao") > 0, F.col("vendas"))).alias("com_promo"),
                                F.avg(F.when(F.col("itens_em_promocao") == 0, F.col("vendas"))).alias("sem_promo"),
                                F.avg((F.col("itens_em_promocao") > 0).cast("int")).alias("pct_dias_promo"))
        .withColumn("razao", F.col("com_promo") / F.col("sem_promo")).orderBy(F.desc("razao")))
display(lift)
print("Atenção: é uma comparação bruta. Promoções acontecem em lojas e épocas de mais venda, então a razão exagera o efeito.")

# COMMAND ----------

# MAGIC %md ## 9. Terremoto de 16/04/2016
# MAGIC Comparação das vendas diárias da rede em mar–mai/2016 com o mesmo período de 2015 (mesmo dia da semana: 364 dias antes).

# COMMAND ----------

janela = diario.loc["2016-03-15":"2016-05-31", "vendas"]
ant = diario.vendas.shift(364, freq="D").reindex(janela.index)
fig, ax = plt.subplots()
ax.plot(janela.index, janela.rolling(7, center=True).mean() / 1e3, color=AZUL, lw=1.8, label="2016")
ax.plot(janela.index, ant.rolling(7, center=True).mean() / 1e3, color=CINZA, lw=1.5, ls="--", label="2015 (mesmo dia da semana)")
ax.axvline(pd.Timestamp("2016-04-16"), color=LARANJA, ls="--", lw=1)
ax.set(title="Vendas diárias em torno do terremoto (média móvel de 7 dias, mil unidades)"); ax.legend(frameon=False)
plt.tight_layout(); plt.show()
pos = janela.loc["2016-04-17":"2016-05-15"].sum() / ant.loc["2016-04-17":"2016-05-15"].sum() - 1
pre = janela.loc["2016-03-15":"2016-04-15"].sum() / ant.loc["2016-03-15":"2016-04-15"].sum() - 1
print(f"variação contra 2015 · 30 dias antes: {100 * pre:+.1f}% · 4 semanas depois: {100 * pos:+.1f}%")

# COMMAND ----------

# MAGIC %md ## 10. Decomposição da série mensal

# COMMAND ----------

from statsmodels.tsa.seasonal import seasonal_decompose

if len(completos) >= 24:
    ad = seasonal_decompose(completos, model="additive", period=12)
    mu = seasonal_decompose(completos, model="multiplicative", period=12)
    forca_ad = max(0.0, 1 - np.nanvar(ad.resid) / np.nanvar(ad.resid + ad.seasonal))
    forca_mu = max(0.0, 1 - np.nanvar(np.log(mu.resid)) / np.nanvar(np.log(mu.resid * mu.seasonal)))
    print(f"aditiva        força da sazonalidade {forca_ad:.2f} · resíduo médio {100 * (ad.resid / completos).abs().mean():.2f}% da série")
    print(f"multiplicativa força da sazonalidade {forca_mu:.2f} · resíduo médio {100 * (mu.resid - 1).abs().mean():.2f}% da série")
    fig = mu.plot(); fig.set_size_inches(12, 7); plt.tight_layout(); plt.show()
else:
    print("menos de 24 meses completos: decomposição não aplicável")

# COMMAND ----------

# MAGIC %md ## 11. Resumo

# COMMAND ----------

print(f"""Resumo · vendas
· {r.linhas:,} linhas, {r.lojas} lojas, {r.familias} famílias, {r.inicio} a {r.fim}; {len(faltando)} dias sem registro
· {100 * zeros:.1f}% das linhas com venda zero; {nunca.count()} combinações loja × família nunca venderam
· {len(novas)} lojas inauguradas durante o período
· 5 maiores lojas = {100 * top5:.1f}% das vendas; 3 maiores famílias = {fam.head(3).pct.sum():.1f}%
· mês mais forte (índice sazonal): {int(idx_mes.idxmax())} ({idx_mes.max():.2f}) · mais fraco: {int(idx_mes.idxmin())} ({idx_mes.min():.2f})
· promoções registradas a partir de {inicio_promo.strftime('%m/%Y') if pd.notna(inicio_promo) else '—'}
· terremoto: {100 * pos:+.1f}% nas 4 semanas seguintes contra 2015 (antes: {100 * pre:+.1f}%)""")

# COMMAND ----------


