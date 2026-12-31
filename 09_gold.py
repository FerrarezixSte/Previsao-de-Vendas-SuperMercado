# Databricks notebook source
# MAGIC %md
# MAGIC # 09 · Gold: regras de negócio e tabelas analíticas
# MAGIC A partir da Silver (somente leitura), monta as tabelas que respondem às perguntas do negócio e alimentam os modelos.
# MAGIC
# MAGIC | Tabela Gold | Grão | Para que serve |
# MAGIC |---|---|---|
# MAGIC | `calendario` | dia | atributos de cada data: dia da semana, dia de pagamento, feriado e evento nacional, petróleo |
# MAGIC | `vendas_loja_dia` | loja × dia | venda diária de cada loja já com transações, promoções e feriados que valem para ela |
# MAGIC | `vendas_loja_mes` | loja × mês | **base dos modelos de previsão**: venda mensal por loja com as marcações de treino |
# MAGIC | `vendas_familia_mes` | família × mês | evolução de cada família de produto |
# MAGIC | `kpi_loja` | loja | indicadores de cada loja: total, últimos 12 meses, crescimento, ranking |
# MAGIC
# MAGIC **Atenção:** `vendas` é quantidade vendida (unidades, ou kg nos itens a granel), não dinheiro.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Regras de negócio
# MAGIC
# MAGIC | Regra | O que diz | Por quê |
# MAGIC |---|---|---|
# MAGIC | RN01 | Uma loja só entra na Gold a partir da sua primeira venda | antes disso as linhas são zero porque a loja não existia (8 lojas abriram durante a base) |
# MAGIC | RN02 | Loja aberta no dia = vendeu alguma coisa em alguma família | dias com venda total zero são loja fechada (quase todos em 1º de janeiro) |
# MAGIC | RN03 | Médias por dia usam só os dias de loja aberta | um dia fechado puxaria a média para baixo sem refletir a demanda |
# MAGIC | RN04 | Feriado da loja = nacional, ou regional do estado da loja, ou local da cidade da loja | um feriado de Guayaquil não muda a venda de Quito |
# MAGIC | RN05 | Só conta feriado efetivo (Holiday, Transfer, Additional, Bridge, não transferido) | um feriado transferido não é folga naquela data |
# MAGIC | RN06 | Dia de pagamento = dia 15 e último dia do mês | o setor público do Equador paga salário nessas datas |
# MAGIC | RN07 | Período do terremoto = 16/04/2016 a 15/05/2016 | compras de doação inflaram as vendas; é um evento atípico |
# MAGIC | RN08 | Venda extrema (Silver) fica no total, mas é contada por dia | é venda real; o modelo decide depois se trata como anomalia |
# MAGIC | RN09 | Transação ausente fica nula, não zero | zero diria que ninguém comprou, e a loja vendeu |
# MAGIC | RN10 | Mês apto para treino = mês inteiro dentro da base e loja vendendo desde o 1º dia do mês (em janeiro, desde o dia 2) | ago/2017 só tem 15 dias e meses de inauguração são parciais; em 1º de janeiro as lojas fecham |

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import Window

INICIO_TERREMOTO, FIM_TERREMOTO = "2016-04-16", "2016-05-15"
FERIADO_EFETIVO = ["Holiday", "Transfer", "Additional", "Bridge"]

vendas = ler("silver", "vendas")
lojas = ler("silver", "lojas")
transacoes = ler("silver", "transacoes")
feriados = ler("silver", "feriados")
petroleo = ler("silver", "petroleo")

lim = vendas.agg(F.min("data").alias("ini"), F.max("data").alias("fim")).first()
print(f"período da base: {lim.ini} a {lim.fim}")

# COMMAND ----------

# MAGIC %md ## 1. Calendário (RN05, RN06, RN07)

# COMMAND ----------

dias = spark.sql(f"SELECT explode(sequence(DATE'{lim.ini}', DATE'{lim.fim}', INTERVAL 1 DAY)) AS data")
nac = feriados.where("abrangencia = 'National'")
feriado_nac = (nac.where("feriado_efetivo").groupBy("data")
               .agg(F.array_join(F.array_sort(F.collect_set("descricao")), " / ").alias("feriado_nacional_nome")))
evento_nac = (nac.where("tipo = 'Event'").groupBy("data")
              .agg(F.array_join(F.array_sort(F.collect_set("descricao")), " / ").alias("evento_nome")))
compensado = nac.where("tipo = 'Work Day'").select("data").distinct().withColumn("dia_util_compensado", F.lit(True))

calendario = (dias
    .withColumn("ano", F.year("data")).withColumn("mes", F.trunc("data", "month"))
    .withColumn("dia_mes", F.dayofmonth("data"))
    .withColumn("dia_semana", F.dayofweek("data"))                     # 1 = domingo
    .withColumn("nome_dia", F.element_at(F.array(*[F.lit(d) for d in ["dom", "seg", "ter", "qua", "qui", "sex", "sáb"]]), F.dayofweek("data")))
    .withColumn("fim_de_semana", F.dayofweek("data").isin(1, 7))
    .withColumn("dia_pagamento", (F.dayofmonth("data") == 15) | (F.col("data") == F.last_day("data")))
    .withColumn("periodo_terremoto", F.col("data").between(INICIO_TERREMOTO, FIM_TERREMOTO))
    .join(feriado_nac, "data", "left").withColumn("feriado_nacional", F.col("feriado_nacional_nome").isNotNull())
    .join(evento_nac, "data", "left").withColumn("evento_nacional", F.col("evento_nome").isNotNull())
    .join(compensado, "data", "left").fillna({"dia_util_compensado": False})
    .join(petroleo.select("data", "preco_petroleo", F.col("preco_preenchido").alias("petroleo_preenchido")), "data", "left"))
n_cal = salvar(calendario, "gold", "calendario")
registrar("gold", "calendario", n_cal)

# COMMAND ----------

# MAGIC %md ## 2. Venda por loja e dia (RN01 a RN05, RN08, RN09)

# COMMAND ----------

# feriados que valem para cada loja
ef = feriados.where("feriado_efetivo")
fer_loja = (lojas.select("id_loja", "cidade", "estado")
            .join(ef, (ef.abrangencia == "National")
                      | ((ef.abrangencia == "Regional") & (ef.local == F.col("estado")))
                      | ((ef.abrangencia == "Local") & (ef.local == F.col("cidade"))))
            .groupBy("data", "id_loja")
            .agg(F.array_join(F.array_sort(F.collect_set("abrangencia")), ", ").alias("abrangencia_feriado"),
                 F.array_join(F.array_sort(F.collect_set("descricao")), " / ").alias("feriado_nome")))

# feriados regionais e locais sem nenhuma loja correspondente (informativo)
sem_loja = (ef.where("abrangencia <> 'National'")
            .join(lojas.select(F.col("estado").alias("local")).union(lojas.select(F.col("cidade").alias("local"))).distinct(), "local", "left_anti")
            .select("abrangencia", "local").distinct())
print(f"locais de feriados regionais/locais sem loja: {sem_loja.count()}")

dia = (vendas.where("loja_inaugurada")                                         # RN01
       .groupBy("data", "id_loja")
       .agg(F.sum("vendas").alias("vendas"),
            F.sum("itens_em_promocao").alias("itens_em_promocao"),
            F.sum((F.col("itens_em_promocao") > 0).cast("int")).alias("familias_em_promocao"),
            F.sum(F.col("familia_ativa").cast("int")).alias("familias_ativas"),
            F.sum(F.col("venda_extrema").cast("int")).alias("vendas_extremas"))  # RN08
       .withColumn("loja_aberta", F.col("vendas") > 0)                          # RN02
       .join(transacoes, ["data", "id_loja"], "left")                           # RN09: sem transação fica nulo
       .withColumn("unidades_por_transacao", F.when(F.col("transacoes") > 0, F.col("vendas") / F.col("transacoes")))
       .join(fer_loja, ["data", "id_loja"], "left")
       .withColumn("feriado_loja", F.col("feriado_nome").isNotNull())            # RN04, RN05
       .join(lojas, "id_loja")
       .join(calendario.select("data", "ano", "mes", "dia_semana", "nome_dia", "fim_de_semana", "dia_pagamento",
                               "periodo_terremoto", "evento_nacional", "dia_util_compensado", "preco_petroleo"), "data"))
n_dia = salvar(dia, "gold", "vendas_loja_dia")
registrar("gold", "vendas_loja_dia", n_dia)

# COMMAND ----------

# MAGIC %md ## 3. Venda por loja e mês — base dos modelos (RN03, RN10)

# COMMAND ----------

vd = ler("gold", "vendas_loja_dia")
primeira = vd.groupBy("id_loja").agg(F.min("data").alias("primeira_venda"))

mes = (vd.groupBy("id_loja", "cidade", "estado", "tipo_loja", "cluster", "mes")
       .agg(F.sum("vendas").alias("vendas"),
            F.count("*").alias("dias_com_registro"),
            F.sum(F.col("loja_aberta").cast("int")).alias("dias_abertos"),
            F.sum("itens_em_promocao").alias("itens_em_promocao"),
            F.avg((F.col("familias_em_promocao") > 0).cast("int")).alias("pct_dias_com_promocao"),
            F.sum("transacoes").alias("transacoes"),
            F.sum(F.when(F.col("transacoes").isNotNull(), F.col("vendas"))).alias("_vendas_com_transacao"),
            F.sum(F.col("feriado_loja").cast("int")).alias("dias_feriado"),
            F.sum(F.col("dia_pagamento").cast("int")).alias("dias_pagamento"),
            F.sum(F.col("fim_de_semana").cast("int")).alias("dias_fim_de_semana"),
            F.avg("preco_petroleo").alias("preco_petroleo_medio"),
            F.sum("vendas_extremas").alias("vendas_extremas"),
            F.max(F.col("periodo_terremoto").cast("int")).cast("boolean").alias("periodo_terremoto"))
       .withColumn("dias_no_mes", F.dayofmonth(F.last_day("mes")))
       .withColumn("venda_media_dia_aberto", F.when(F.col("dias_abertos") > 0, F.col("vendas") / F.col("dias_abertos")))   # RN03
       .withColumn("unidades_por_transacao", F.when(F.col("transacoes") > 0, F.col("_vendas_com_transacao") / F.col("transacoes")))
       .drop("_vendas_com_transacao")
       .withColumn("pct_dias_com_promocao", F.round(100 * F.col("pct_dias_com_promocao"), 1))
       .join(primeira, "id_loja")
       .withColumn("mes_completo", F.last_day("mes") <= F.lit(str(lim.fim)))                                   # RN10
       # 1º de janeiro não conta: quase todas as lojas fecham nesse dia, então a 1ª venda de 2013 caiu no dia 2
       .withColumn("loja_mes_inteiro", F.col("primeira_venda") <= F.date_add("mes", F.when(F.month("mes") == 1, 1).otherwise(0)))
       .withColumn("apto_treino", F.col("mes_completo") & F.col("loja_mes_inteiro"))
       .drop("primeira_venda"))
n_mes = salvar(mes, "gold", "vendas_loja_mes")
registrar("gold", "vendas_loja_mes", n_mes)

# COMMAND ----------

# MAGIC %md ## 4. Venda por família e mês

# COMMAND ----------

fam = (vendas.where("loja_inaugurada")
       .withColumn("mes", F.trunc("data", "month"))
       .groupBy("familia", "mes")
       .agg(F.sum("vendas").alias("vendas"),
            F.countDistinct(F.when(F.col("vendas") > 0, F.col("id_loja"))).alias("lojas_que_venderam"),
            F.round(100 * F.avg((F.col("itens_em_promocao") > 0).cast("int")), 1).alias("pct_linhas_em_promocao"))
       .withColumn("mes_completo", F.last_day("mes") <= F.lit(str(lim.fim))))
n_fam = salvar(fam, "gold", "vendas_familia_mes")
registrar("gold", "vendas_familia_mes", n_fam)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Indicadores por loja
# MAGIC Últimos 12 meses = os 12 meses completos mais recentes da base; comparados com os 12 anteriores.

# COMMAND ----------

vm = ler("gold", "vendas_loja_mes")
ult = vm.where("mes_completo").agg(F.max("mes")).first()[0]
ini12 = F.add_months(F.lit(ult), -11)
ini24 = F.add_months(F.lit(ult), -23)

w_rank = Window.orderBy(F.desc("vendas_12m"))
top_fam = (vendas.where("loja_inaugurada").groupBy("id_loja", "familia").agg(F.sum("vendas").alias("v"))
           .withColumn("_r", F.row_number().over(Window.partitionBy("id_loja").orderBy(F.desc("v"))))
           .where("_r = 1").select("id_loja", F.col("familia").alias("familia_principal")))
kpi = (vd.groupBy("id_loja", "cidade", "estado", "tipo_loja", "cluster")
       .agg(F.min("data").alias("primeira_venda"),
            F.sum("vendas").alias("vendas_total"),
            F.sum(F.when(F.col("mes").between(ini12, F.lit(ult)), F.col("vendas"))).alias("vendas_12m"),
            F.sum(F.when(F.col("mes").between(ini24, F.add_months(F.lit(ult), -12)), F.col("vendas"))).alias("vendas_12m_anterior"),
            (F.sum("vendas") / F.sum(F.col("loja_aberta").cast("int"))).alias("venda_media_dia_aberto"),
            (F.sum(F.when(F.col("transacoes").isNotNull(), F.col("vendas"))) / F.sum("transacoes")).alias("unidades_por_transacao"),
            F.round(100 * F.avg((~F.col("loja_aberta")).cast("int")), 2).alias("pct_dias_fechada"))
       .withColumn("crescimento_12m_pct",
                   F.when(F.col("primeira_venda") <= F.add_months(F.lit(ult), -23), F.round(100 * (F.col("vendas_12m") / F.col("vendas_12m_anterior") - 1), 1)))
       .withColumn("participacao_12m_pct", F.round(100 * F.col("vendas_12m") / F.sum("vendas_12m").over(Window.partitionBy()), 2))
       .withColumn("ranking_12m", F.rank().over(w_rank))
       .join(top_fam, "id_loja"))
n_kpi = salvar(kpi, "gold", "kpi_loja")
registrar("gold", "kpi_loja", n_kpi, detalhe=f"últimos 12 meses até {ult}")

# COMMAND ----------

# MAGIC %md ## 6. Conferências
# MAGIC Se alguma falhar, o notebook para com a mensagem.

# COMMAND ----------

tot_silver = vendas.agg(F.sum("vendas")).first()[0]
tot_dia = ler("gold", "vendas_loja_dia").agg(F.sum("vendas")).first()[0]
tot_mes = ler("gold", "vendas_loja_mes").agg(F.sum("vendas")).first()[0]
tot_fam = ler("gold", "vendas_familia_mes").agg(F.sum("vendas")).first()[0]
conf = [
    ("soma da Gold diária = soma da Silver", abs(float(tot_dia) - float(tot_silver)) < 1),
    ("soma da Gold mensal = soma da Gold diária", abs(float(tot_mes) - float(tot_dia)) < 1),
    ("soma por família = soma da Silver", abs(float(tot_fam) - float(tot_silver)) < 1),
    ("uma linha por loja e dia", ler("gold", "vendas_loja_dia").groupBy("id_loja", "data").count().where("count > 1").count() == 0),
    ("uma linha por loja e mês", ler("gold", "vendas_loja_mes").groupBy("id_loja", "mes").count().where("count > 1").count() == 0),
    ("nenhuma loja-dia antes da primeira venda", ler("gold", "vendas_loja_dia").join(primeira, "id_loja").where("data < primeira_venda").count() == 0),
    ("54 lojas no kpi_loja", ler("gold", "kpi_loja").count() == lojas.count()),
]
for nome, ok in conf:
    print(("ok    " if ok else "FALHOU") + " · " + nome)
assert all(ok for _, ok in conf), "conferência da Gold falhou"

# COMMAND ----------

# MAGIC %md ## 7. Resumo

# COMMAND ----------

r = ler("gold", "vendas_loja_mes").agg(
    F.count("*").alias("lojas_meses"), F.sum(F.col("apto_treino").cast("int")).alias("aptos_treino"),
    F.countDistinct("mes").alias("meses")).first()
d = ler("gold", "vendas_loja_dia").agg(
    F.sum((~F.col("loja_aberta")).cast("int")).alias("fechados"), F.sum(F.col("feriado_loja").cast("int")).alias("feriados"),
    F.sum(F.col("transacoes").isNull().cast("int")).alias("sem_transacao")).first()
print(f"""Resumo · Gold
· vendas_loja_dia: {n_dia:,} linhas · {d.fechados:,} dias de loja fechada · {d.feriados:,} dias de feriado da loja · {d.sem_transacao:,} sem transação
· vendas_loja_mes: {r.lojas_meses:,} lojas-meses em {r.meses} meses · {r.aptos_treino:,} aptos para treino
· vendas_familia_mes: {n_fam:,} linhas · calendario: {n_cal:,} dias · kpi_loja: {n_kpi} lojas (12 meses até {ult:%m/%Y})""")
display(ler("gold", "kpi_loja").orderBy("ranking_12m").limit(10))
