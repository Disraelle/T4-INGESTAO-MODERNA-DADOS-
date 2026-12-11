# Databricks notebook source
# Célula 1: Definição dos parâmetros de entrada via Widgets
dbutils.widgets.text("database", "", "1. Database Origem")
dbutils.widgets.text("collection", "", "2. Collection/Tabela Origem")
dbutils.widgets.dropdown("modo_carga", "full", ["full", "incremental"], "3. Modo de Carga")
dbutils.widgets.text("campo_watermark", "", "4. Campo Watermark (Se incremental)")
dbutils.widgets.text("destino", "", "5. Tabela de Destino (Catalog.Schema.Tabela)")


# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE meu_catalog.bronze.filmes (
# MAGIC   _id STRING,
# MAGIC   title STRING,
# MAGIC   plot STRING,
# MAGIC   fullplot STRING,
# MAGIC   year INT,
# MAGIC   runtime INT,
# MAGIC   released TIMESTAMP,
# MAGIC   type STRING,
# MAGIC   poster STRING,
# MAGIC   num_mflix_comments INT,
# MAGIC   lastupdated TIMESTAMP,
# MAGIC   genres ARRAY<STRING>,
# MAGIC   cast ARRAY<STRING>,
# MAGIC   languages ARRAY<STRING>,
# MAGIC   directors ARRAY<STRING>,
# MAGIC   writers ARRAY<STRING>,
# MAGIC   countries ARRAY<STRING>,
# MAGIC   awards STRUCT<
# MAGIC     wins INT, 
# MAGIC     nominations INT, 
# MAGIC     text STRING
# MAGIC   >,
# MAGIC   imdb STRUCT<
# MAGIC     id INT, 
# MAGIC     rating DOUBLE, 
# MAGIC     votes INT
# MAGIC   >,
# MAGIC   tomatoes STRUCT<
# MAGIC     viewer STRUCT<
# MAGIC       rating DOUBLE, 
# MAGIC       numReviews INT, 
# MAGIC       meter INT
# MAGIC     >, 
# MAGIC     lastUpdated TIMESTAMP
# MAGIC   >,
# MAGIC   data_ingestao TIMESTAMP,
# MAGIC   data_atualizacao TIMESTAMP,
# MAGIC    modo_carga STRING,
# MAGIC    origem STRING
# MAGIC ) USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE meu_catalog.bronze.filmes;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS meu_catalog.bronze.controle_execucoes (
# MAGIC     id_execucao BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     pipeline STRING,
# MAGIC     collection STRING,
# MAGIC     origem STRING,
# MAGIC     destino STRING,
# MAGIC     modo_carga STRING,
# MAGIC     inicio_execucao TIMESTAMP,
# MAGIC     fim_execucao TIMESTAMP,
# MAGIC     status STRING,
# MAGIC     registros_lidos BIGINT,
# MAGIC     registros_processados BIGINT,
# MAGIC     mensagem_erro STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE meu_catalog.bronze.controle_execucoes;

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, LongType
from delta.tables import DeltaTable
from pyspark.sql.functions import (
    col,
    max as spark_max,
    to_timestamp,
    struct,
    current_timestamp,
    lit,
    trim,
    size
)
from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.utils import AnalysisException
from delta.tables import DeltaTable
import sys


class MongoReader:

    def read(
        self,
        colecao: str,
        formato: str = "json",
        infer: bool = True
    ) -> DataFrame:

        formatos_suportados = {
            "delta": {},
            "parquet": {},
            "json": {
                "inferSchema": str(infer).lower(),
                "multiLine": "true"
            },
            "csv": {
                "inferSchema": str(infer).lower(),
                "header": "true"
            }
        }

        if formato not in formatos_suportados:
            raise ValueError(
                f"Formato '{formato}' não suportado. "
                f"Formatos disponíveis: {', '.join(formatos_suportados.keys())}"
            )

        try:
            reader = spark.read.format(formato)

            for chave, valor in formatos_suportados[formato].items():
                reader = reader.option(chave, valor)

            df = reader.load(colecao)

            if df.limit(1).count() == 0:
                print("[MongoReader] Origem sem registros.")
            else:
                print(
                    f"[MongoReader] Leitura {formato.upper()} realizada com sucesso."
                )

            return df

        except Exception as e:
            erro_msg = str(e).split("\n")[0]

            raise RuntimeError(
                f"Erro ao ler '{colecao}' no formato '{formato}': {erro_msg}"
            ) from e


class PipelineConfig:

    def __init__(self):

        self.database = dbutils.widgets.get("database").strip()
        self.collection = dbutils.widgets.get("collection").strip()
        self.modo_carga = dbutils.widgets.get("modo_carga").strip().lower()
        self.campo_watermark = dbutils.widgets.get("campo_watermark").strip()
        self.destino = dbutils.widgets.get("destino").strip()
        self.formato = dbutils.widgets.get("formato").strip().lower()

        self._validar_config()

    def _validar_config(self):

        if not self.collection:
            raise ValueError(
                "O parâmetro 'collection' é obrigatório."
            )

        if not self.destino:
            raise ValueError(
                "O parâmetro 'destino' é obrigatório."
            )

        if self.modo_carga not in ("full", "incremental"):
            raise ValueError(
                "O parâmetro 'modo_carga' deve ser 'full' ou 'incremental'."
            )

        if self.modo_carga == "incremental" and not self.campo_watermark:
            raise ValueError(
                "O modo 'incremental' exige 'campo_watermark'."
            )

        formatos_validos = ("delta", "parquet", "json", "csv")

        if self.formato not in formatos_validos:
            raise ValueError(
                f"Formato inválido: '{self.formato}'. "
                f"Utilize: {', '.join(formatos_validos)}."
            )


class ExecutionLogger:

    def __init__(self, config):
        self.config = config
        self.tabela = "meu_catalog.bronze.controle_execucoes"

    def iniciar(self):

        inicio = spark.sql(
            "SELECT current_timestamp() AS ts"
        ).first()["ts"]

        df = spark.createDataFrame(
            [(
                "IngestionPipeline",
                self.config.collection,
                "MongoDB",
                self.config.destino,
                self.config.modo_carga,
                inicio,
                None,
                "INICIADO",
                None,
                None,
                None
            )],
            StructType([
                StructField("pipeline", StringType(), True),
                StructField("collection", StringType(), True),
                StructField("origem", StringType(), True),
                StructField("destino", StringType(), True),
                StructField("modo_carga", StringType(), True),
                StructField("inicio_execucao", TimestampType(), True),
                StructField("fim_execucao", TimestampType(), True),
                StructField("status", StringType(), True),
                StructField("registros_lidos", LongType(), True),
                StructField("registros_processados", LongType(), True),
                StructField("mensagem_erro", StringType(), True)
            ])
        )

        df.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(self.tabela)

        return inicio

    def finalizar(
        self,
        inicio,
        status,
        registros_lidos=None,
        registros_processados=None,
        mensagem_erro=None
    ):

        tabela = DeltaTable.forName(
            spark,
            self.tabela
        )

        tabela.update(
            condition=(
                (col("pipeline") == "IngestionPipeline") &
                (col("collection") == self.config.collection) &
                (col("inicio_execucao") == inicio) &
                (col("status") == "INICIADO")
            ),
            set={
                "fim_execucao": "current_timestamp()",
                "status": f"'{status}'",
                "registros_lidos": (
                    str(registros_lidos)
                    if registros_lidos is not None
                    else "NULL"
                ),
                "registros_processados": (
                    str(registros_processados)
                    if registros_processados is not None
                    else "NULL"
                ),
                "mensagem_erro": (
                    f"'{mensagem_erro.replace(chr(39), chr(39) + chr(39))}'"
                    if mensagem_erro
                    else "NULL"
                )
            }
        )

class DataExtractor:

    def __init__(self, config: PipelineConfig):
        self.config = config

    def _obter_ultimo_watermark(self):

        try:
            df_destino = spark.read.table(
                self.config.destino
            )

            max_val = (
                df_destino
                .select(
                    spark_max(
                        col(self.config.campo_watermark)
                    )
                )
                .collect()[0][0]
            )

            return max_val

        except Exception:
            return None

    def extrair(self) -> DataFrame:

        df = MongoReader().read(
            colecao=self.config.collection,
            infer=True
        )

        if "poster" in df.columns:
            df = df.filter(
                col("poster").isNotNull() &
                (trim(col("poster")) != "")
            )

        if "fullplot" in df.columns:
            df = df.filter(
                col("fullplot").isNotNull() &
                (trim(col("fullplot")) != "")
            )

        if "num_mflix_comments" in df.columns:
            df = df.filter(
                col("num_mflix_comments").isNotNull() &
                (trim(col("num_mflix_comments")) != "")
            )

        if "languages" in df.columns:
            df = df.filter(
                col("languages").isNotNull() &
                (size(col("languages")) > 0)
            )

        if "writers" in df.columns:
            df = df.filter(
                col("writers").isNotNull() &
                (size(col("writers")) > 0)
            )

        if self.config.modo_carga == "incremental":

            ultimo_watermark = self._obter_ultimo_watermark()

            if ultimo_watermark is not None:
                df = df.filter(
                    col(self.config.campo_watermark)
                    > ultimo_watermark
                )

        return df


class DataTransformer:

    TARGET_COLUMNS = [
        "_id",
        "title",
        "plot",
        "fullplot",
        "year",
        "runtime",
        "released",
        "type",
        "poster",
        "num_mflix_comments",
        "lastupdated",
        "genres",
        "cast",
        "languages",
        "directors",
        "writers",
        "countries",
        "awards",
        "imdb",
        "tomatoes"
    ]

    def __init__(self, config: PipelineConfig):
        self.config = config

    def transformar(self, df: DataFrame) -> DataFrame:

        if "year" in df.columns:
            df = df.withColumn(
                "year",
                col("year").cast("int")
            )

        if "runtime" in df.columns:
            df = df.withColumn(
                "runtime",
                col("runtime").cast("int")
            )

        if "num_mflix_comments" in df.columns:
            df = df.withColumn(
                "num_mflix_comments",
                col("num_mflix_comments").cast("int")
            )

        if "released" in df.columns:
            df = df.withColumn(
                "released",
                to_timestamp(col("released"))
            )

        if "lastupdated" in df.columns:
            df = df.withColumn(
                "lastupdated",
                to_timestamp(col("lastupdated"))
            )

        if "awards" in df.columns:
            df = df.withColumn(
                "awards",
                struct(
                    col("awards.wins")
                    .cast("int")
                    .alias("wins"),

                    col("awards.nominations")
                    .cast("int")
                    .alias("nominations"),

                    col("awards.text")
                    .alias("text")
                )
            )

        if "imdb" in df.columns:
            df = df.withColumn(
                "imdb",
                struct(
                    col("imdb.id")
                    .cast("int")
                    .alias("id"),

                    col("imdb.rating")
                    .alias("rating"),

                    col("imdb.votes")
                    .cast("int")
                    .alias("votes")
                )
            )

        if "tomatoes" in df.columns:
            df = df.withColumn(
                "tomatoes",
                struct(
                    struct(
                        col("tomatoes.viewer.rating")
                        .alias("rating"),

                        col("tomatoes.viewer.numReviews")
                        .cast("int")
                        .alias("numReviews"),

                        col("tomatoes.viewer.meter")
                        .cast("int")
                        .alias("meter")
                    ).alias("viewer"),

                    to_timestamp(
                        col("tomatoes.lastUpdated")
                    ).alias("lastUpdated")
                )
            )

        colunas_existentes = [
            c
            for c in self.TARGET_COLUMNS
            if c in df.columns
        ]

        df = df.select(colunas_existentes)

        df = (
            df
            .withColumn(
                "data_ingestao",
                current_timestamp()
            )
            .withColumn(
                "data_atualizacao",
                current_timestamp()
            )
            .withColumn(
                "modo_carga",
                lit(self.config.modo_carga)
            )
            .withColumn(
                "origem",
                lit("MongoDB")
            )
        )

        return df


class DataLoader:

    DATA_COLUMNS = [
        "_id",
        "title",
        "plot",
        "fullplot",
        "year",
        "runtime",
        "released",
        "type",
        "poster",
        "num_mflix_comments",
        "lastupdated",
        "genres",
        "cast",
        "languages",
        "directors",
        "writers",
        "countries",
        "awards",
        "imdb",
        "tomatoes"
    ]

    def __init__(self, config: PipelineConfig):
        self.config = config

    def carregar(self, df: DataFrame) -> None:

        if df.limit(1).count() == 0:

            return

        if "_id" not in df.columns:

            raise ValueError(
                "A coluna '_id' é obrigatória para garantir idempotência."
            )

        if self.config.modo_carga == "full":

            (
                df.write
                .format("delta")
                .mode("overwrite")
                .saveAsTable(self.config.destino)
            )
            return

        if not spark.catalog.tableExists(
            self.config.destino
        ):

            (
                df.write
                .format("delta")
                .mode("overwrite")
                .saveAsTable(self.config.destino)
            )

            return

        tabela_delta = DeltaTable.forName(
            spark,
            self.config.destino
        )

        update_columns = {
            coluna: f"origem.{coluna}"
            for coluna in self.DATA_COLUMNS
            if coluna != "_id" and coluna in df.columns
        }

        update_columns.update({
            "data_atualizacao": "origem.data_atualizacao",
            "modo_carga": "origem.modo_carga",
            "origem": "origem.origem"
        })

        insert_columns = {
            coluna: f"origem.{coluna}"
            for coluna in df.columns
        }

        (
            tabela_delta.alias("destino")
            .merge(
                df.alias("origem"),
                "destino._id = origem._id"
            )
            .whenMatchedUpdate(
                set=update_columns
            )
            .whenNotMatchedInsert(
                values=insert_columns
            )
            .execute()
        )

class IngestionPipeline:

    def __init__(self):

        self.config = PipelineConfig()

        self.extractor = DataExtractor(
            self.config
        )

        self.transformer = DataTransformer(
            self.config
        )

        self.loader = DataLoader(
            self.config
        )

        self.logger = ExecutionLogger(
            self.config
        )

    def executar(self):

        inicio = self.logger.iniciar()

        try:

            df_dados = self.extractor.extrair()

            registros_lidos = df_dados.count()

            df_processado = (
                self.transformer
                .transformar(df_dados)
            )

            registros_processados = df_processado.count()

            self.loader.carregar(
                df_processado
            )

            self.logger.finalizar(
    inicio=inicio,
    status="SUCESSO",
    registros_lidos=registros_lidos,
    registros_processados=registros_processados
)


            return df_processado

        except Exception as e:

            self.logger.finalizar(
        inicio=inicio,
        status="ERRO",
        registros_lidos=locals().get(
            "registros_lidos"
        ),
        registros_processados=locals().get(
            "registros_processados"
        ),
        mensagem_erro=str(e)
    )

            raise

# COMMAND ----------


dbutils.widgets.dropdown("formato", "json", ["delta", "parquet", "json", "csv"], "6. Formato")

pipeline = IngestionPipeline()
pipeline.executar()


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from meu_catalog.bronze.filmes 
# MAGIC where _id like '573a1390f29313caabcd4803'
# MAGIC limit 20

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from meu_catalog.bronze.filmes 

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from meu_catalog.bronze.filmes 
# MAGIC
# MAGIC