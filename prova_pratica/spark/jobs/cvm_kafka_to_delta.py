"""Job PySpark em lote: Kafka (cvm_blc_4 JSON) + Cadastro CVM -> MinIO Delta Lake (Silver e 3 Golds).

Principais funcionalidades:
- Trata a mudança de esquema da Resolução CVM 175 (`CNPJ_FUNDO_CLASSE` e `CNPJ_FUNDO`).
- Enriquece os dados via JOIN Fato x Dimensão com o Cadastro CVM (`registro_classe.csv` +
  `registro_fundo.csv`), trazendo `classe_cvm`, `publico_alvo`, `exclusivo`, `gestor` e flags
  de negócio (`eh_bancao`, `eh_master`, `eh_previdencia`, `eh_fmp_fgts`).
- Camada Silver: tabela Delta Lake particionada por `(ano, mes)` com sobrescrita dinâmica.
- Camada Gold (3 data marts analíticos enriquecidos com MERGE ACID e Delta Time Travel):
  1. `gold_ranking_ativos`: volume, nº de fundos, fluxo líquido e empréstimo por ativo e segmento.
  2. `gold_carteira_fundos`: perfil, gestora, alocação, concentração Top-1 (bruta) e emissor ligado.
  3. `gold_alocacao_mercado`: visão macro por classe CVM, tipo de aplicação, tipo de ativo e negociação.
"""

from __future__ import annotations

import argparse
import logging
import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("cvm_kafka_to_delta")

DEFAULT_TOPIC = "cvm_blc_4"
DEFAULT_SILVER_PATH = "s3a://cvm-silver/cda/blc_4_delta/"
DEFAULT_GOLD_BASE_PATH = "s3a://cvm-gold/cda"
DEFAULT_CADASTRO_BASE_PATH = "s3a://cvm-bronze/cad"

GOLD_TABLES = {
    "ranking_ativos": "gold_ranking_ativos_delta",
    "carteira_fundos": "gold_carteira_fundos_delta",
    "alocacao_mercado": "gold_alocacao_mercado_delta",
}

# Padrão regex para identificar assets de grandes bancos de varejo ("bancões")
BANCAO_REGEX = (
    r"(ITAU|ITAÚ|BRADESCO|BB GESTAO|BB GESTÃO|BB ASSET|BANCO DO BRASIL|"
    r"CAIXA DISTRIBUIDORA|CAIXA ECONOMICA|CAIXA ECONÔMICA|SANTANDER|"
    r"BANRISUL|BRASILPREV|SAFRA ASSET|BANCO SAFRA)"
)

SPARK_PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8",
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
        "io.delta:delta-spark_2.12:3.2.1",
    ]
)

# Esquema dos campos JSON recebidos do Kafka (suporta nomes pré e pós Resolução CVM 175)
BLC4_SCHEMA = StructType(
    [
        StructField("TP_FUNDO_CLASSE", StringType(), True),
        StructField("TP_FUNDO", StringType(), True),
        StructField("CNPJ_FUNDO_CLASSE", StringType(), True),
        StructField("CNPJ_FUNDO", StringType(), True),
        StructField("DENOM_SOCIAL", StringType(), True),
        StructField("DT_COMPTC", StringType(), True),
        StructField("TP_APLIC", StringType(), True),
        StructField("TP_ATIVO", StringType(), True),
        StructField("EMISSOR_LIGADO", StringType(), True),
        StructField("TP_NEGOC", StringType(), True),
        StructField("QT_VENDA_NEGOC", StringType(), True),
        StructField("VL_VENDA_NEGOC", StringType(), True),
        StructField("QT_AQUIS_NEGOC", StringType(), True),
        StructField("VL_AQUIS_NEGOC", StringType(), True),
        StructField("QT_POS_FINAL", StringType(), True),
        StructField("VL_MERC_POS_FINAL", StringType(), True),
        StructField("VL_CUSTO_POS_FINAL", StringType(), True),
        StructField("DT_CONFID_APLIC", StringType(), True),
        StructField("CD_ATIVO", StringType(), True),
        StructField("DS_ATIVO", StringType(), True),
        StructField("CD_ISIN", StringType(), True),
        StructField("DT_INI_VIGENCIA", StringType(), True),
        StructField("DT_FIM_VIGENCIA", StringType(), True),
        StructField("_source_key", StringType(), True),
    ]
)


def build_spark_session(app_name: str = "CVM-BLC4-Kafka-To-Delta") -> SparkSession:
    """Cria a SparkSession configurada para Delta Lake, Kafka e MinIO (S3A)."""
    minio_endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    minio_user = os.environ["MINIO_USER"]
    minio_pass = os.environ["MINIO_PASS"]

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_pass)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .getOrCreate()
    )


def _load_dim_fundos(spark: SparkSession, cadastro_base_path: str) -> DataFrame:
    """Monta a dimensão de fundos CVM cruzando registro_classe.csv e registro_fundo.csv."""
    base = cadastro_base_path.rstrip("/")
    df_classe = (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        .csv(f"{base}/registro_classe.csv")
    )
    df_fundo = (
        spark.read.option("header", True)
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        .csv(f"{base}/registro_fundo.csv")
    )

    df_joined = df_classe.alias("c").join(
        df_fundo.alias("f"),
        F.col("c.ID_Registro_Fundo") == F.col("f.ID_Registro_Fundo"),
        how="left",
    )

    # Normaliza CNPJ (14 dígitos sem pontuação) para bater com o formato do BLC_4
    df_dim = df_joined.select(
        F.regexp_replace(F.coalesce(F.col("c.CNPJ_Classe"), F.col("f.CNPJ_Fundo")), "[^0-9]", "").alias("cnpj_limpo"),
        F.when(F.trim(F.col("c.Classificacao")) == "", F.lit(None))
        .otherwise(F.trim(F.col("c.Classificacao")))
        .alias("classe_cvm"),
        F.when(F.trim(F.col("c.Publico_Alvo")) == "", F.lit(None))
        .otherwise(F.trim(F.col("c.Publico_Alvo")))
        .alias("publico_alvo"),
        F.when(F.trim(F.col("c.Exclusivo")) == "", F.lit(None))
        .otherwise(F.trim(F.col("c.Exclusivo")))
        .alias("exclusivo"),
        F.when(F.trim(F.col("c.Classe_Cotas")) == "", F.lit(None))
        .otherwise(F.trim(F.col("c.Classe_Cotas")))
        .alias("classe_cotas"),
        F.when(F.trim(F.col("f.Gestor")) == "", F.lit(None))
        .otherwise(F.trim(F.col("f.Gestor")))
        .alias("gestor"),
        F.when(F.trim(F.col("f.Administrador")) == "", F.lit(None))
        .otherwise(F.trim(F.col("f.Administrador")))
        .alias("administrador"),
        F.col("c.Situacao").alias("situacao_cvm"),
    ).filter(F.length(F.col("cnpj_limpo")) == 14)

    # Prioriza registros "Em Funcionamento Normal" caso haja mais de uma entrada para o mesmo CNPJ
    w_dedup = Window.partitionBy("cnpj_limpo").orderBy(
        F.when(F.col("situacao_cvm") == "Em Funcionamento Normal", F.lit(0)).otherwise(F.lit(1)),
        F.when(F.col("classe_cvm").isNotNull(), F.lit(0)).otherwise(F.lit(1)),
    )
    return (
        df_dim.withColumn("_rn", F.row_number().over(w_dedup))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "situacao_cvm")
    )


def _enrich_with_cadastro(df_silver: DataFrame, df_dim: DataFrame) -> DataFrame:
    """Enriquece as posições BLC_4 com os atributos cadastrais e flags de negócio."""
    df_with_key = df_silver.withColumn("cnpj_limpo", F.regexp_replace(F.col("cnpj_fundo"), "[^0-9]", ""))
    df_enr = df_with_key.join(F.broadcast(df_dim), on="cnpj_limpo", how="left").drop("cnpj_limpo")

    nome_upper = F.upper(F.coalesce(F.col("denom_social"), F.lit("")))
    gestor_upper = F.upper(F.coalesce(F.col("gestor"), F.lit("")))

    return (
        df_enr.withColumn("classe_cvm", F.coalesce(F.col("classe_cvm"), F.lit("Não informado")))
        .withColumn("publico_alvo", F.coalesce(F.col("publico_alvo"), F.lit("Não informado")))
        .withColumn("exclusivo", F.coalesce(F.col("exclusivo"), F.lit("N")))
        .withColumn("classe_cotas", F.coalesce(F.col("classe_cotas"), F.lit("N")))
        .withColumn("gestor", F.coalesce(F.col("gestor"), F.lit("Não informado")))
        .withColumn("eh_bancao", gestor_upper.rlike(BANCAO_REGEX) | nome_upper.rlike(r"^(BB |ITAU |ITAÚ |CAIXA |BRADESCO |SANTANDER |BANRISUL )"))
        .withColumn("eh_master", nome_upper.contains("MASTER") | nome_upper.contains("ESPELHO"))
        .withColumn("eh_previdencia", nome_upper.contains("PREV") | gestor_upper.contains("PREV"))
        .withColumn(
            "eh_fmp_fgts",
            (F.col("classe_cvm") == "FMP-FGTS") | nome_upper.contains("PRIVATIZ") | nome_upper.contains("FGTS"),
        )
    )


def _upsert_delta(spark: SparkSession, df: DataFrame, path: str, merge_cond: str) -> int:
    """Cria ou atualiza uma tabela Delta Lake usando MERGE ACID."""
    row_count = df.count()
    if DeltaTable.isDeltaTable(spark, path):
        logger.info("Tabela Delta já existe em %s — executando MERGE ACID", path)
        target = DeltaTable.forPath(spark, path)
        (
            target.alias("t")
            .merge(df.alias("s"), merge_cond)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        logger.info("Criando tabela Delta em %s", path)
        (
            df.write.format("delta")
            .mode("overwrite")
            .partitionBy("ano", "mes")
            .save(path)
        )
    logger.info("Tabela Delta gravada (%d linhas) em %s", row_count, path)
    return row_count


def _build_gold_ranking_ativos(df_enr: DataFrame) -> DataFrame:
    """Gold 1: Visão por ativo enriquecida com segmento de fundo (classe, público-alvo, bancão, master)."""
    df_prep = df_enr.withColumn(
        "cd_ativo_norm",
        F.when(F.col("cd_ativo").isNull() | (F.col("cd_ativo") == ""), F.lit("NAO_CODIFICADO"))
        .otherwise(F.col("cd_ativo")),
    )
    is_emprestimo = F.lower(F.coalesce(F.col("tp_aplic"), F.lit(""))).contains("empr")

    return (
        df_prep.groupBy(
            "ano",
            "mes",
            "dt_comptc",
            F.col("cd_ativo_norm").alias("cd_ativo"),
            "tp_ativo",
            "classe_cvm",
            "publico_alvo",
            "exclusivo",
            "eh_bancao",
            "eh_master",
            "eh_previdencia",
            "eh_fmp_fgts",
        )
        .agg(
            F.first("ds_ativo", ignorenulls=True).alias("ds_ativo"),
            F.first("tp_aplic", ignorenulls=True).alias("tp_aplic"),
            F.countDistinct("cnpj_fundo").alias("qtd_fundos"),
            F.count("*").alias("qtd_posicoes"),
            F.sum(F.coalesce(F.col("vl_merc_pos_final"), F.lit(0.0))).alias("vl_merc_total"),
            F.sum(F.coalesce(F.col("vl_custo_pos_final"), F.lit(0.0))).alias("vl_custo_total"),
            F.sum(F.coalesce(F.col("vl_aquis_negoc"), F.lit(0.0))).alias("vl_aquis_total"),
            F.sum(F.coalesce(F.col("vl_venda_negoc"), F.lit(0.0))).alias("vl_venda_total"),
            F.sum(
                F.when(is_emprestimo, F.coalesce(F.col("vl_merc_pos_final"), F.lit(0.0)))
                .otherwise(F.lit(0.0))
            ).alias("vl_emprestado"),
        )
        .withColumn("fluxo_liquido", F.col("vl_aquis_total") - F.col("vl_venda_total"))
        .withColumn("resultado_nao_realizado", F.col("vl_merc_total") - F.col("vl_custo_total"))
        .withColumn(
            "retorno_nao_realizado_pct",
            F.when(
                F.col("vl_custo_total") > 0,
                F.round((F.col("resultado_nao_realizado") / F.col("vl_custo_total")) * 100.0, 2),
            ).otherwise(F.lit(None).cast("double")),
        )
    )


def _build_gold_carteira_fundos(df_enr: DataFrame) -> DataFrame:
    """Gold 2: Raio-X por fundo enriquecido com gestora, classe CVM, público-alvo e risco."""
    tp_aplic_lower = F.lower(F.coalesce(F.col("tp_aplic"), F.lit("")))
    tp_ativo_lower = F.lower(F.coalesce(F.col("tp_ativo"), F.lit("")))

    is_debenture = tp_aplic_lower.contains("deb") | tp_ativo_lower.contains("deb")
    is_emprestimo = tp_aplic_lower.contains("empr")
    is_derivativo = (
        tp_aplic_lower.contains("futuro")
        | tp_aplic_lower.contains("opç")
        | tp_aplic_lower.contains("opc")
        | tp_ativo_lower.contains("futuro")
        | tp_ativo_lower.contains("opç")
    )
    is_acao = (tp_aplic_lower.contains("aç") | tp_ativo_lower.contains("aç")) & (~is_emprestimo)

    vl = F.coalesce(F.col("vl_merc_pos_final"), F.lit(0.0))
    vl_abs = F.abs(vl)

    return (
        df_enr.groupBy("ano", "mes", "dt_comptc", "cnpj_fundo")
        .agg(
            F.first("denom_social", ignorenulls=True).alias("denom_social"),
            F.first("classe_cvm", ignorenulls=True).alias("classe_cvm"),
            F.first("publico_alvo", ignorenulls=True).alias("publico_alvo"),
            F.first("exclusivo", ignorenulls=True).alias("exclusivo"),
            F.first("gestor", ignorenulls=True).alias("gestor"),
            F.first("eh_bancao", ignorenulls=True).alias("eh_bancao"),
            F.first("eh_master", ignorenulls=True).alias("eh_master"),
            F.first("eh_previdencia", ignorenulls=True).alias("eh_previdencia"),
            F.first("eh_fmp_fgts", ignorenulls=True).alias("eh_fmp_fgts"),
            F.count("*").alias("qtd_posicoes"),
            F.countDistinct(
                F.when(F.col("cd_ativo").isNotNull() & (F.col("cd_ativo") != ""), F.col("cd_ativo"))
            ).alias("qtd_ativos_distintos"),
            F.sum(vl).alias("vl_merc_total"),
            F.sum(vl_abs).alias("vl_exposicao_bruta"),
            F.sum(F.coalesce(F.col("vl_custo_pos_final"), F.lit(0.0))).alias("vl_custo_total"),
            F.sum(F.coalesce(F.col("vl_aquis_negoc"), F.lit(0.0))).alias("vl_aquis_total"),
            F.sum(F.coalesce(F.col("vl_venda_negoc"), F.lit(0.0))).alias("vl_venda_total"),
            F.sum(F.when(is_acao, vl).otherwise(F.lit(0.0))).alias("vl_acoes"),
            F.sum(F.when(is_debenture, vl).otherwise(F.lit(0.0))).alias("vl_debentures"),
            F.sum(F.when(is_derivativo, vl).otherwise(F.lit(0.0))).alias("vl_derivativos"),
            F.sum(F.when(is_emprestimo, vl).otherwise(F.lit(0.0))).alias("vl_emprestimo"),
            F.sum(F.when(F.col("emissor_ligado") == "S", vl_abs).otherwise(F.lit(0.0))).alias(
                "vl_merc_emissor_ligado"
            ),
            F.max(vl_abs).alias("maior_posicao_vl"),
        )
        .withColumn("fluxo_liquido_mes", F.col("vl_aquis_total") - F.col("vl_venda_total"))
        .withColumn("resultado_nao_realizado", F.col("vl_merc_total") - F.col("vl_custo_total"))
        .withColumn(
            "pct_acoes",
            F.when(
                F.col("vl_exposicao_bruta") > 0,
                F.round((F.abs(F.col("vl_acoes")) / F.col("vl_exposicao_bruta")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "pct_debentures",
            F.when(
                F.col("vl_exposicao_bruta") > 0,
                F.round((F.abs(F.col("vl_debentures")) / F.col("vl_exposicao_bruta")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "pct_derivativos",
            F.when(
                F.col("vl_exposicao_bruta") > 0,
                F.round((F.abs(F.col("vl_derivativos")) / F.col("vl_exposicao_bruta")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "pct_emissor_ligado",
            F.when(
                F.col("vl_exposicao_bruta") > 0,
                F.round((F.col("vl_merc_emissor_ligado") / F.col("vl_exposicao_bruta")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "concentracao_top1_pct",
            F.when(
                F.col("vl_exposicao_bruta") > 0,
                F.round((F.col("maior_posicao_vl") / F.col("vl_exposicao_bruta")) * 100.0, 2),
            ).otherwise(F.lit(0.0)),
        )
    )


def _build_gold_alocacao_mercado(df_enr: DataFrame) -> DataFrame:
    """Gold 3: Visão macro de alocação enriquecida com classe CVM, público-alvo e flags."""
    w_comp = Window.partitionBy("dt_comptc")

    df_grouped = (
        df_enr.withColumn(
            "tp_aplic_norm",
            F.when(F.col("tp_aplic").isNull() | (F.col("tp_aplic") == ""), F.lit("N/A"))
            .otherwise(F.col("tp_aplic")),
        )
        .withColumn(
            "tp_negoc_norm",
            F.when(F.col("tp_negoc").isNull() | (F.col("tp_negoc") == ""), F.lit("N/A"))
            .otherwise(F.col("tp_negoc")),
        )
        .groupBy(
            "ano",
            "mes",
            "dt_comptc",
            "classe_cvm",
            "publico_alvo",
            "exclusivo",
            "eh_bancao",
            "eh_master",
            "eh_previdencia",
            "eh_fmp_fgts",
            F.col("tp_aplic_norm").alias("tp_aplic"),
            "tp_ativo",
            F.col("tp_negoc_norm").alias("tp_negoc"),
        )
        .agg(
            F.countDistinct("cnpj_fundo").alias("qtd_fundos"),
            F.count("*").alias("qtd_posicoes"),
            F.sum(F.coalesce(F.col("vl_merc_pos_final"), F.lit(0.0))).alias("vl_merc_total"),
            F.sum(F.coalesce(F.col("vl_custo_pos_final"), F.lit(0.0))).alias("vl_custo_total"),
            F.sum(
                F.coalesce(F.col("vl_aquis_negoc"), F.lit(0.0))
                - F.coalesce(F.col("vl_venda_negoc"), F.lit(0.0))
            ).alias("fluxo_liquido"),
            F.sum(
                F.when(F.col("emissor_ligado") == "S", F.abs(F.coalesce(F.col("vl_merc_pos_final"), F.lit(0.0))))
                .otherwise(F.lit(0.0))
            ).alias("vl_merc_emissor_ligado"),
        )
    )

    total_comp = F.sum("vl_merc_total").over(w_comp)
    return df_grouped.withColumn(
        "share_mercado_pct",
        F.when(total_comp > 0, F.round((F.col("vl_merc_total") / total_comp) * 100.0, 2))
        .otherwise(F.lit(0.0)),
    )


def run_spark_job(
    topic: str = DEFAULT_TOPIC,
    silver_path: str = DEFAULT_SILVER_PATH,
    gold_base_path: str = DEFAULT_GOLD_BASE_PATH,
    cadastro_base_path: str = DEFAULT_CADASTRO_BASE_PATH,
) -> dict:
    """Consome mensagens JSON do Kafka, enriquece com Cadastro CVM e grava Silver + 3 Golds em Delta."""
    bootstrap_servers = os.environ.get(
        "KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093"
    )
    gold_base = gold_base_path.rstrip("/")

    spark = build_spark_session()
    try:
        logger.info("Lendo tópico Kafka '%s' em %s", topic, bootstrap_servers)
        df_kafka = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
        )

        # Converte o payload JSON do Kafka para colunas estruturadas
        df_parsed = df_kafka.select(
            F.from_json(F.col("value").cast("string"), BLC4_SCHEMA).alias("d"),
            F.col("timestamp").alias("kafka_ingested_at"),
        ).select("d.*", "kafka_ingested_at")

        # Camada Silver: padronização de colunas, conversão de datas/números e deduplicação
        df_silver = (
            df_parsed.select(
                F.coalesce(F.col("TP_FUNDO_CLASSE"), F.col("TP_FUNDO")).alias("tp_fundo"),
                F.coalesce(F.col("CNPJ_FUNDO_CLASSE"), F.col("CNPJ_FUNDO")).alias("cnpj_fundo"),
                F.trim(F.col("DENOM_SOCIAL")).alias("denom_social"),
                F.to_date(F.col("DT_COMPTC"), "yyyy-MM-dd").alias("dt_comptc"),
                F.trim(F.col("TP_APLIC")).alias("tp_aplic"),
                F.coalesce(F.trim(F.col("TP_ATIVO")), F.lit("N/A")).alias("tp_ativo"),
                F.trim(F.col("EMISSOR_LIGADO")).alias("emissor_ligado"),
                F.trim(F.col("TP_NEGOC")).alias("tp_negoc"),
                F.trim(F.col("CD_ATIVO")).alias("cd_ativo"),
                F.trim(F.col("DS_ATIVO")).alias("ds_ativo"),
                F.trim(F.col("CD_ISIN")).alias("cd_isin"),
                F.col("QT_VENDA_NEGOC").cast("double").alias("qt_venda_negoc"),
                F.col("VL_VENDA_NEGOC").cast("double").alias("vl_venda_negoc"),
                F.col("QT_AQUIS_NEGOC").cast("double").alias("qt_aquis_negoc"),
                F.col("VL_AQUIS_NEGOC").cast("double").alias("vl_aquis_negoc"),
                F.col("QT_POS_FINAL").cast("double").alias("qt_pos_final"),
                F.col("VL_MERC_POS_FINAL").cast("double").alias("vl_merc_pos_final"),
                F.col("VL_CUSTO_POS_FINAL").cast("double").alias("vl_custo_pos_final"),
                F.to_date(F.col("DT_CONFID_APLIC"), "yyyy-MM-dd").alias("dt_confid_aplic"),
                F.to_date(F.col("DT_INI_VIGENCIA"), "yyyy-MM-dd").alias("dt_ini_vigencia"),
                F.to_date(F.col("DT_FIM_VIGENCIA"), "yyyy-MM-dd").alias("dt_fim_vigencia"),
                F.col("_source_key").alias("source_key"),
                F.col("kafka_ingested_at"),
            )
            .filter(F.col("cnpj_fundo").isNotNull() & F.col("dt_comptc").isNotNull())
            .withColumn("ano", F.year(F.col("dt_comptc")))
            .withColumn("mes", F.month(F.col("dt_comptc")))
            .dropDuplicates(
                ["cnpj_fundo", "dt_comptc", "tp_ativo", "cd_ativo", "cd_isin", "vl_merc_pos_final"]
            )
        )

        # Carrega dimensão de cadastro CVM e enriquece o fato BLC_4
        logger.info("Carregando dimensão de Cadastro CVM em %s", cadastro_base_path)
        df_dim = _load_dim_fundos(spark, cadastro_base_path)
        df_enr = _enrich_with_cadastro(df_silver, df_dim)
        df_enr.cache()

        silver_count = df_enr.count()
        matched_cad = df_enr.filter(F.col("classe_cvm") != "Não informado").count()
        logger.info(
            "Silver enriquecida: %d registros (%d com match no Cadastro CVM)",
            silver_count,
            matched_cad,
        )

        (
            df_enr.write.format("delta")
            .mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .partitionBy("ano", "mes")
            .save(silver_path)
        )
        logger.info("Camada Silver Delta gravada em %s", silver_path)

        # Camada Gold: 3 tabelas analíticas enriquecidas gravadas com MERGE ACID
        p_ativos = f"{gold_base}/{GOLD_TABLES['ranking_ativos']}/"
        p_fundos = f"{gold_base}/{GOLD_TABLES['carteira_fundos']}/"
        p_aloc = f"{gold_base}/{GOLD_TABLES['alocacao_mercado']}/"

        n_ativos = _upsert_delta(
            spark,
            _build_gold_ranking_ativos(df_enr),
            p_ativos,
            (
                "t.dt_comptc = s.dt_comptc AND t.cd_ativo = s.cd_ativo AND t.tp_ativo = s.tp_ativo "
                "AND t.classe_cvm = s.classe_cvm AND t.publico_alvo = s.publico_alvo "
                "AND t.exclusivo = s.exclusivo AND t.eh_bancao = s.eh_bancao "
                "AND t.eh_master = s.eh_master AND t.eh_previdencia = s.eh_previdencia "
                "AND t.eh_fmp_fgts = s.eh_fmp_fgts"
            ),
        )
        n_fundos = _upsert_delta(
            spark,
            _build_gold_carteira_fundos(df_enr),
            p_fundos,
            "t.dt_comptc = s.dt_comptc AND t.cnpj_fundo = s.cnpj_fundo",
        )
        n_aloc = _upsert_delta(
            spark,
            _build_gold_alocacao_mercado(df_enr),
            p_aloc,
            (
                "t.dt_comptc = s.dt_comptc AND t.classe_cvm = s.classe_cvm "
                "AND t.publico_alvo = s.publico_alvo AND t.exclusivo = s.exclusivo "
                "AND t.eh_bancao = s.eh_bancao AND t.eh_master = s.eh_master "
                "AND t.eh_previdencia = s.eh_previdencia AND t.eh_fmp_fgts = s.eh_fmp_fgts "
                "AND t.tp_aplic = s.tp_aplic AND t.tp_ativo = s.tp_ativo AND t.tp_negoc = s.tp_negoc"
            ),
        )

        return {
            "silver_path": silver_path,
            "silver_rows": silver_count,
            "silver_cadastro_matched": matched_cad,
            "gold": {
                "gold_ranking_ativos": {"path": p_ativos, "rows": n_ativos},
                "gold_carteira_fundos": {"path": p_fundos, "rows": n_fundos},
                "gold_alocacao_mercado": {"path": p_aloc, "rows": n_aloc},
            },
        }
    finally:
        spark.stop()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Job Spark Kafka + Cadastro -> MinIO Delta Lake.")
    parser.add_argument("--topic", default=DEFAULT_TOPIC, help="Tópico Kafka de origem.")
    parser.add_argument("--silver-path", default=DEFAULT_SILVER_PATH, help="Caminho S3A da camada Silver Delta.")
    parser.add_argument("--gold-base-path", default=DEFAULT_GOLD_BASE_PATH, help="Caminho S3A base da camada Gold Delta.")
    parser.add_argument("--cadastro-base-path", default=DEFAULT_CADASTRO_BASE_PATH, help="Caminho S3A do Cadastro CVM.")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_spark_job(
        topic=args.topic,
        silver_path=args.silver_path,
        gold_base_path=args.gold_base_path,
        cadastro_base_path=args.cadastro_base_path,
    )
