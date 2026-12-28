# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: tipagem, qualidade e quarentena
# MAGIC A partir da Bronze (somente leitura), cada tabela recebe tipos corretos, nomes em português e regras de qualidade.
# MAGIC Linhas que quebram uma regra **não são apagadas**: vão para `favorita_silver._quarentena` com o motivo.
# MAGIC
# MAGIC | Tabela Silver | Origem | Chave | Regras de qualidade |
# MAGIC |---|---|---|---|
# MAGIC | `lojas` | stores.csv | `id_loja` | id e tipo preenchidos; tipo entre A e E |
# MAGIC | `vendas` | train.csv | `data`, `id_loja`, `familia` | data válida; loja cadastrada; vendas e itens em promoção ≥ 0; marcações `loja_inaugurada`, `familia_ativa` e `venda_extrema` |
# MAGIC | `transacoes` | transactions.csv | `data`, `id_loja` | data válida; loja cadastrada; transações ≥ 0 |
# MAGIC | `feriados` | holidays_events.csv | — | data válida; tipo e abrangência conhecidos |
# MAGIC | `petroleo` | oil.csv | `data` | completado para todos os dias (fins de semana e lacunas) |
# MAGIC
# MAGIC Em todas: linhas repetidas na chave ficam só uma vez; as cópias vão para a quarentena como `duplicado`.
# MAGIC
# MAGIC **Atenção:** na base Favorita, `sales` é **quantidade vendida** (unidades, ou kg nos itens a granel), não valor em dinheiro.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import Window

quarentena = {}          # tabela → DataFrame rejeitado, gravados juntos no fim
qualidade = []           # (tabela, linhas_bronze, rejeitadas, linhas_silver)


def aplicar(nome: str, df: DataFrame, regras: dict, chave: list[str] | None = None) -> DataFrame:
    """Aplica as regras (motivo → condição de linha inválida); separa válidas e rejeitadas."""
    motivos = [F.when(cond, F.lit(motivo)) for motivo, cond in regras.items()]
    df = df.withColumn("_motivos", F.filter(F.array(*motivos), lambda m: m.isNotNull()))
    validas = df.where(F.size("_motivos") == 0).drop("_motivos")
    rejeitadas = df.where(F.size("_motivos") > 0).withColumn("motivo", F.array_join("_motivos", "; ")).drop("_motivos")
    if chave:
        w = Window.partitionBy(*chave).orderBy(F.monotonically_increasing_id())
        validas = validas.withColumn("_n", F.row_number().over(w))
        rejeitadas = rejeitadas.unionByName(validas.where("_n > 1").drop("_n").withColumn("motivo", F.lit("duplicado")))
        validas = validas.where("_n = 1").drop("_n")
    quarentena[nome] = rejeitadas.select(F.lit(nome).alias("tabela"), "motivo",
                                         F.to_json(F.struct(*[c for c in rejeitadas.columns if c != "motivo"])).alias("registro"))
    return validas


def gravar(nome: str, df: DataFrame, origem: DataFrame) -> None:
    n_bronze, rej = origem.count(), quarentena[nome].count()
    n = salvar(df, "silver", nome)
    qualidade.append((nome, n_bronze, rej, n))
    registrar("silver", nome, n, f"bronze={n_bronze}")


data = lambda c: F.to_date(F.col(c), "yyyy-MM-dd")
inteiro = lambda c: F.col(c).cast("int")
decimal = lambda c: F.col(c).cast("double")

# COMMAND ----------

# MAGIC %md ## Lojas

# COMMAND ----------

b = ler("bronze", "lojas")
lojas = b.select(inteiro("store_nbr").alias("id_loja"), F.trim("city").alias("cidade"), F.trim("state").alias("estado"),
                 F.upper(F.trim("type")).alias("tipo_loja"), inteiro("cluster").alias("cluster"))
lojas = aplicar("lojas", lojas, {
    "id_loja inválido": F.col("id_loja").isNull(),
    "tipo inválido": ~F.col("tipo_loja").isin("A", "B", "C", "D", "E") | F.col("tipo_loja").isNull(),
}, chave=["id_loja"])
gravar("lojas", lojas, b)
ids_lojas = ler("silver", "lojas").select("id_loja")

# COMMAND ----------

# MAGIC %md ## Vendas
# MAGIC Além da tipagem e das regras, três marcações vindas do data quality (`03_data_quality`). Nenhuma linha é apagada.
# MAGIC
# MAGIC | Coluna | Verdadeira quando | Por quê |
# MAGIC |---|---|---|
# MAGIC | `loja_inaugurada` | a data é igual ou posterior à primeira venda da loja | antes disso o zero é loja ainda fechada (7,4% da base) |
# MAGIC | `familia_ativa` | a data é igual ou posterior à primeira venda da família naquela loja | antes disso o zero é ausência de registro (11,1% da base) |
# MAGIC | `venda_extrema` | a venda passa de 5× o percentil 99 da família | anomalias, como as compras logo após o terremoto de 2016 |

# COMMAND ----------

b = ler("bronze", "vendas")
vendas = b.select(data("date").alias("data"), inteiro("store_nbr").alias("id_loja"), F.trim("family").alias("familia"),
                  decimal("sales").alias("vendas"), inteiro("onpromotion").alias("itens_em_promocao"))
vendas = vendas.join(ids_lojas.withColumn("_loja_ok", F.lit(True)), "id_loja", "left")
vendas = aplicar("vendas", vendas, {
    "data inválida": F.col("data").isNull(),
    "loja sem cadastro": F.col("_loja_ok").isNull(),
    "família vazia": F.col("familia").isNull() | (F.col("familia") == ""),
    "vendas inválidas": F.col("vendas").isNull() | (F.col("vendas") < 0),
    "promoção inválida": F.col("itens_em_promocao").isNull() | (F.col("itens_em_promocao") < 0),
}, chave=["data", "id_loja", "familia"])
ini_loja = vendas.where("vendas > 0").groupBy("id_loja").agg(F.min("data").alias("_ini_loja"))
ini_fam = vendas.where("vendas > 0").groupBy("id_loja", "familia").agg(F.min("data").alias("_ini_fam"))
p99 = vendas.groupBy("familia").agg(F.expr("percentile_approx(vendas, 0.99)").alias("_p99"))
vendas = (vendas.join(ini_loja, "id_loja", "left").join(ini_fam, ["id_loja", "familia"], "left").join(p99, "familia", "left")
          .select("data", "id_loja", "familia", "vendas", "itens_em_promocao", F.date_format("data", "yyyy-MM").alias("ano_mes"),
                  F.coalesce(F.col("data") >= F.col("_ini_loja"), F.lit(False)).alias("loja_inaugurada"),
                  F.coalesce(F.col("data") >= F.col("_ini_fam"), F.lit(False)).alias("familia_ativa"),
                  (F.col("vendas") > 5 * F.greatest(F.col("_p99"), F.lit(1.0))).alias("venda_extrema")))
gravar("vendas", vendas, b)
display(ler("silver", "vendas").agg(
    F.count("*").alias("linhas"),
    F.sum((~F.col("loja_inaugurada")).cast("int")).alias("antes_da_inauguracao"),
    F.sum((F.col("loja_inaugurada") & ~F.col("familia_ativa")).cast("int")).alias("familia_ainda_inativa"),
    F.sum(F.col("venda_extrema").cast("int")).alias("vendas_extremas")))

# COMMAND ----------

# MAGIC %md ## Transações

# COMMAND ----------

b = ler("bronze", "transacoes")
trans = b.select(data("date").alias("data"), inteiro("store_nbr").alias("id_loja"), inteiro("transactions").alias("transacoes"))
trans = trans.join(ids_lojas.withColumn("_loja_ok", F.lit(True)), "id_loja", "left")
trans = aplicar("transacoes", trans, {
    "data inválida": F.col("data").isNull(),
    "loja sem cadastro": F.col("_loja_ok").isNull(),
    "transações inválidas": F.col("transacoes").isNull() | (F.col("transacoes") < 0),
}, chave=["data", "id_loja"]).select("data", "id_loja", "transacoes")
gravar("transacoes", trans, b)

# COMMAND ----------

# MAGIC %md ## Feriados e eventos
# MAGIC `feriado_efetivo` = o dia foi de fato folga: tipos Holiday, Transfer, Additional e Bridge, desde que não transferido.
# MAGIC `Work Day` é dia útil compensatório e `Event` é um acontecimento (ex.: terremoto, Copa), não folga.

# COMMAND ----------

b = ler("bronze", "feriados")
TIPOS = ["Holiday", "Transfer", "Additional", "Bridge", "Work Day", "Event"]
fer = b.select(data("date").alias("data"), F.trim("type").alias("tipo"), F.trim("locale").alias("abrangencia"),
               F.trim("locale_name").alias("local"), F.trim("description").alias("descricao"),
               (F.lower(F.trim("transferred")) == "true").alias("transferido"))
fer = aplicar("feriados", fer, {
    "data inválida": F.col("data").isNull(),
    "tipo desconhecido": ~F.col("tipo").isin(*TIPOS) | F.col("tipo").isNull(),
    "abrangência desconhecida": ~F.col("abrangencia").isin("National", "Regional", "Local") | F.col("abrangencia").isNull(),
}, chave=["data", "tipo", "abrangencia", "local", "descricao"])
fer = fer.withColumn("feriado_efetivo", F.col("tipo").isin("Holiday", "Transfer", "Additional", "Bridge") & ~F.col("transferido"))
gravar("feriados", fer, b)

# COMMAND ----------

# MAGIC %md ## Petróleo
# MAGIC O preço só existe em dias úteis do mercado. Completamos todos os dias do período das vendas repetindo o último preço
# MAGIC conhecido (e o primeiro, para o início da série). `preco_preenchido` marca os dias completados.

# COMMAND ----------

b = ler("bronze", "petroleo")
oil = b.select(data("date").alias("data"), decimal("dcoilwtico").alias("preco_petroleo"))
oil = aplicar("petroleo", oil, {"data inválida": F.col("data").isNull()}, chave=["data"])
lim = ler("silver", "vendas").agg(F.min("data").alias("ini"), F.max("data").alias("fim")).first()
dias = spark.sql(f"SELECT explode(sequence(DATE'{lim.ini}', DATE'{lim.fim}', INTERVAL 1 DAY)) AS data")
w_ant = Window.orderBy("data").rowsBetween(Window.unboundedPreceding, 0)
w_pos = Window.orderBy("data").rowsBetween(0, Window.unboundedFollowing)
oil = (dias.join(oil, "data", "left")
       .withColumn("preco_preenchido", F.col("preco_petroleo").isNull())
       .withColumn("preco_petroleo", F.coalesce(F.last("preco_petroleo", True).over(w_ant), F.first("preco_petroleo", True).over(w_pos))))
gravar("petroleo", oil, b)

# COMMAND ----------

# MAGIC %md ## Quarentena e relatório de qualidade

# COMMAND ----------

from functools import reduce
q = reduce(DataFrame.unionByName, quarentena.values())
q = q.withColumn("_id_carga", F.lit(ID_CARGA)).withColumn("_data", F.current_timestamp())
salvar(q, "silver", "_quarentena")

rel = spark.createDataFrame(qualidade, "tabela string, linhas_bronze long, rejeitadas long, linhas_silver long")
# no petróleo, linhas_silver > bronze porque os dias sem cotação são completados
display(rel)
display(ler("silver", "_quarentena").groupBy("tabela", "motivo").count().orderBy("tabela", F.desc("count")))
salvar(rel.withColumn("id_carga", F.lit(ID_CARGA)).withColumn("executado_em", F.current_timestamp()),
       "controle", "qualidade_silver", modo="append")
