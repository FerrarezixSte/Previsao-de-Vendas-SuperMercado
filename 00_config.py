# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Configuração do projeto
# MAGIC Lido no início de cada notebook com `%run ./00_config`. Tudo que muda de ambiente fica aqui.
# MAGIC
# MAGIC | Item | Valor |
# MAGIC |---|---|
# MAGIC | Catálogo (Unity Catalog) | `workspace` (padrão do Databricks Free Edition) |
# MAGIC | Schemas | `favorita_bronze`, `favorita_silver`, `favorita_gold`, `favorita_ml`, `favorita_controle` |
# MAGIC | Arquivos originais | Volume `/Volumes/workspace/favorita_bronze/raw` |
# MAGIC | Formato das tabelas | Delta (tabelas gerenciadas do Unity Catalog) |

# COMMAND ----------

import os
import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame, functions as F

LOCAL = os.environ.get("FAVORITA_LOCAL") == "1"       # só para testes fora do Databricks

CATALOGO = "" if LOCAL else "workspace"
PREFIXO = "favorita"
CAMADAS = ["bronze", "silver", "gold", "ml", "controle"]
VOLUME_RAW = os.environ.get("FAVORITA_RAW", "/Volumes/workspace/favorita_bronze/raw")
FORMATO = "parquet" if LOCAL else "delta"

ARQUIVOS = {                      # tabela → arquivo CSV do Kaggle e colunas esperadas
    "vendas":     ("train.csv",           ["id", "date", "store_nbr", "family", "sales", "onpromotion"]),
    "lojas":      ("stores.csv",          ["store_nbr", "city", "state", "type", "cluster"]),
    "transacoes": ("transactions.csv",    ["date", "store_nbr", "transactions"]),
    "feriados":   ("holidays_events.csv", ["date", "type", "locale", "locale_name", "description", "transferred"]),
    "petroleo":   ("oil.csv",             ["date", "dcoilwtico"]),
}


def schema(camada: str) -> str:
    nome = f"{PREFIXO}_{camada}"
    return f"{CATALOGO}.{nome}" if CATALOGO else nome


def tabela(camada: str, nome: str) -> str:
    return f"{schema(camada)}.{nome}"


def salvar(df: DataFrame, camada: str, nome: str, modo: str = "overwrite", particao: str | None = None) -> int:
    """Grava uma tabela da camada e devolve o número de linhas."""
    w = df.write.format(FORMATO).mode(modo).option("overwriteSchema", "true")
    if particao:
        w = w.partitionBy(particao)
    w.saveAsTable(tabela(camada, nome))
    n = spark.table(tabela(camada, nome)).count()
    print(f"gravado: {tabela(camada, nome)} · {n:,} linhas")
    return n


def ler(camada: str, nome: str) -> DataFrame:
    return spark.table(tabela(camada, nome))


def registrar(etapa: str, nome: str, linhas: int, detalhe: str = "", id_carga: str = "") -> None:
    """Log de execução em favorita_controle.log_execucoes."""
    linha = [(id_carga or ID_CARGA, etapa, nome, int(linhas), detalhe, datetime.now(timezone.utc).replace(tzinfo=None))]
    cols = "id_carga string, etapa string, tabela string, linhas long, detalhe string, executado_em timestamp"
    spark.createDataFrame(linha, cols).write.format(FORMATO).mode("append").saveAsTable(tabela("controle", "log_execucoes"))


def mostrar(pdf) -> None:
    """Mostra um DataFrame pandas (tabelas pequenas da EDA); avisa quando está vazio."""
    if len(pdf):
        display(spark.createDataFrame(pdf.reset_index(drop=True)))
    else:
        print("(nenhuma linha)")


ID_CARGA = uuid.uuid4().hex[:12]
print(f"catálogo: {CATALOGO or '(local)'} · raw: {VOLUME_RAW} · formato: {FORMATO} · carga: {ID_CARGA}")
