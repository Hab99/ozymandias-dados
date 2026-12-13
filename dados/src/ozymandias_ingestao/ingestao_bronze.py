# Databricks notebook source
# MAGIC %md
# MAGIC # Ingestao da bronze
# MAGIC
# MAGIC Primeira tarefa do Job "Pipeline Ozymandias": ingestao -> pipeline -> testes.
# MAGIC
# MAGIC **Por que esta no bundle.** A bronze nasceu de um notebook de aula solto no workspace, com a
# MAGIC chave do storage escrita no codigo. Ninguem conseguia recriar a bronze do zero a partir do
# MAGIC repositorio. Agora o codigo e versionado e roda antes do pipeline em toda execucao do Job.
# MAGIC
# MAGIC **Duas fontes, o mesmo caminho** (buscar na origem, virar DataFrame, gravar na bronze):
# MAGIC
# MAGIC | Fonte | Tabelas |
# MAGIC |---|---|
# MAGIC | Storage do Supabase (protocolo S3), bucket `DatalakeEcommerce` | clientes, servicos, projetos, precos_concorrentes, eventos |
# MAGIC | API de localidades do IBGE | estados_ibge |
# MAGIC
# MAGIC **Chaves so no secret scope `ozymandias`.** Nunca no codigo, no `databricks.yml` ou em arquivo do
# MAGIC repositorio: o repositorio vai ser publico.
# MAGIC
# MAGIC **Toda tabela ganha `_arquivo_origem` e `_carregado_em`** (o README pede): quando um numero da
# MAGIC silver parecer errado, a primeira pergunta e "de que arquivo veio e quando foi carregado".
# MAGIC
# MAGIC **Sobrescrita, nao append.** A fonte e um conjunto fixo de Parquet com o estado completo; cada
# MAGIC carga substitui a anterior. Por isso a silver le em batch e deduplica por id.

# COMMAND ----------

dbutils.widgets.text("catalogo", "ozymandias_v1", "Catalogo")
dbutils.widgets.text("schema_destino", "bronze", "Schema de destino")
catalogo = dbutils.widgets.get("catalogo")
schema_destino = dbutils.widgets.get("schema_destino")

# schema_destino existe para validar a ingestao numa copia (bronze_teste) antes de sobrescrever a
# bronze de verdade. No Job ele e sempre "bronze".
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema_destino}")

print("destino.........: " + catalogo + "." + schema_destino)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conexao com o storage
# MAGIC
# MAGIC boto3 e nao `spark.read.parquet("s3a://...")`: o serverless nao deixa configurar `s3a` para um
# MAGIC endpoint que nao e da AWS. Por isso `_arquivo_origem` e o URI do objeto montado aqui, e nao
# MAGIC `_metadata.file_path`.
# MAGIC
# MAGIC Endpoint, regiao e bucket nao sao segredo; as chaves sao.

# COMMAND ----------

import io
from datetime import datetime, timezone

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from pyspark.sql import functions as F
from pyspark.sql.pandas.types import from_arrow_schema

S3_ENDPOINT = "https://kiqlanahmbfdwugbpuvq.storage.supabase.co/storage/v1/s3"
S3_REGION = "us-west-2"
BUCKET = "DatalakeEcommerce"
URL_IBGE = "https://servicodados.ibge.gov.br/api/v1/localidades/estados"

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    region_name=S3_REGION,
    aws_access_key_id=dbutils.secrets.get("ozymandias", "supabase_s3_access_key"),
    aws_secret_access_key=dbutils.secrets.get("ozymandias", "supabase_s3_secret_key"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravacao
# MAGIC
# MAGIC `overwriteSchema` porque a carga acrescenta as colunas de linhagem a tabelas que ja existiam sem
# MAGIC elas. A tabela e substituida em conteudo, nunca apagada.

# COMMAND ----------


def gravar(df, tabela, origem):
    (
        df.withColumn("_arquivo_origem", F.lit(origem))
        .withColumn("_carregado_em", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalogo}.{schema_destino}.{tabela}")
    )
    print(f"{tabela}: gravada a partir de {origem}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Fonte 1: Parquet do data lake
# MAGIC
# MAGIC **Por que pyarrow e schema explicito, e nao so `pd.read_parquet`.** O pandas converte coluna
# MAGIC inteira com nulo em float: `projetos.valor_proposta_centavos` tem um nulo e viraria `DOUBLE`,
# MAGIC dinheiro em ponto flutuante. Lendo com pyarrow, mantendo inteiro anulavel e passando ao Spark o
# MAGIC schema do proprio arquivo, cada coluna chega na bronze com o tipo que o Parquet declara.
# MAGIC
# MAGIC **`clientes.municipio_ibge` vira bigint.** No Parquet ele e texto; a bronze sempre o guardou como
# MAGIC numero e a silver le assim. O cast aqui preserva esse contrato sem mexer na silver.

# COMMAND ----------

TABELAS_PARQUET = ["clientes", "servicos", "projetos", "precos_concorrentes", "eventos"]


def ingerir_parquet(tabela):
    chave = f"{tabela}.parquet"
    corpo = s3.get_object(Bucket=BUCKET, Key=chave)["Body"].read()
    arrow = pq.read_table(io.BytesIO(corpo))
    pdf = arrow.to_pandas(types_mapper={pa.int64(): pd.Int64Dtype(), pa.bool_(): pd.BooleanDtype()}.get)
    df = spark.createDataFrame(pdf, schema=from_arrow_schema(arrow.schema))
    if tabela == "clientes":
        df = df.withColumn("municipio_ibge", F.col("municipio_ibge").cast("bigint"))
    gravar(df, tabela, f"s3://{BUCKET}/{chave}")


for tabela in TABELAS_PARQUET:
    ingerir_parquet(tabela)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fonte 2: API do IBGE
# MAGIC
# MAGIC O cadastro de clientes so tem a UF; a regiao vem daqui. O JSON aninha `regiao`, e o
# MAGIC `json_normalize` achata em `regiao_id`, `regiao_sigla`, `regiao_nome`.

# COMMAND ----------


def ingerir_ibge():
    estados = requests.get(URL_IBGE, timeout=60).json()
    pdf = pd.json_normalize(estados)
    pdf.columns = [coluna.replace(".", "_") for coluna in pdf.columns]
    gravar(spark.createDataFrame(pdf), "estados_ibge", URL_IBGE)


ingerir_ibge()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferencia
# MAGIC
# MAGIC Esperado: clientes 50, servicos 20, projetos 600, precos_concorrentes 660, eventos 6.644,
# MAGIC estados_ibge 27.

# COMMAND ----------

for tabela in TABELAS_PARQUET + ["estados_ibge"]:
    linhas = spark.table(f"{catalogo}.{schema_destino}.{tabela}").count()
    print(f"{tabela:<22}{linhas:>6}")
print("concluido em " + datetime.now(timezone.utc).isoformat())
