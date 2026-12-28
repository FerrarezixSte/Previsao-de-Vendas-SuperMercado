# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup (rodar uma vez)
# MAGIC Cria os schemas das camadas e o Volume onde ficam os CSVs originais do Kaggle.
# MAGIC
# MAGIC **Depois de rodar:** em *Catalog → workspace → favorita_bronze → Volumes → raw*, clique em **Upload to this volume** e envie
# MAGIC `train.csv`, `stores.csv`, `transactions.csv`, `holidays_events.csv` e `oil.csv`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

for camada in CAMADAS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema(camada)}")
    print("schema:", schema(camada))

if not LOCAL:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema('bronze')}.raw")
    print("volume:", VOLUME_RAW)

# COMMAND ----------

# MAGIC %md ## Conferir os arquivos no Volume

# COMMAND ----------

presentes = {os.path.basename(p) for p in os.listdir(VOLUME_RAW)} if os.path.isdir(VOLUME_RAW) else set()
for nome, (arquivo, _) in ARQUIVOS.items():
    print(f"{'ok ' if arquivo in presentes else 'FALTA'}  {arquivo:22s} → {nome}")
