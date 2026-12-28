# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingestão fiel dos arquivos
# MAGIC Cada CSV vira uma tabela Delta **sem nenhuma transformação de conteúdo**: todas as colunas como texto, exatamente como vieram.
# MAGIC Só são acrescentadas colunas técnicas de rastreio.
# MAGIC
# MAGIC | Coluna técnica | Conteúdo |
# MAGIC |---|---|
# MAGIC | `_arquivo_origem` | caminho do CSV no Volume |
# MAGIC | `_data_ingestao` | quando a linha foi carregada (UTC) |
# MAGIC | `_id_carga` | identificador da execução (liga a linha ao log) |
# MAGIC
# MAGIC Checagens antes de gravar: o arquivo existe, tem as colunas esperadas e não está vazio. Se algo falhar, o notebook para.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

def ingerir(nome: str, arquivo: str, colunas: list[str]) -> int:
    caminho = f"{VOLUME_RAW}/{arquivo}"
    df = (spark.read.option("header", True).option("inferSchema", False).option("encoding", "UTF-8").csv(caminho)
          .select("*", F.col("_metadata.file_path").alias("_arquivo_origem")))
    faltando = set(colunas) - set(df.columns)
    assert not faltando, f"{arquivo}: colunas ausentes {sorted(faltando)}"
    df = df.select(*colunas, "_arquivo_origem",
                   F.current_timestamp().alias("_data_ingestao"), F.lit(ID_CARGA).alias("_id_carga"))
    n = salvar(df, "bronze", nome)
    assert n > 0, f"{arquivo} está vazio"
    registrar("bronze", nome, n, arquivo)
    return n


resumo = {nome: ingerir(nome, arquivo, cols) for nome, (arquivo, cols) in ARQUIVOS.items()}

# COMMAND ----------

# MAGIC %md ## Resumo da carga

# COMMAND ----------

display(spark.createDataFrame([(k, v) for k, v in resumo.items()], "tabela string, linhas long"))
display(ler("controle", "log_execucoes").where(F.col("id_carga") == ID_CARGA))
