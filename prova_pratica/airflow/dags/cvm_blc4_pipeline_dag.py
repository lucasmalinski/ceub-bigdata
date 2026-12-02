"""DAG do Airflow: Pipeline Lakehouse CVM CDA (BLC_4) + MongoDB.

Fluxo de execução:
    criar_topico_kafka
      >> ingerir_cvm_para_minio
      >> publicar_csv_minio_para_kafka
      >> processar_spark_kafka_para_delta
      >> carregar_gold_para_mongodb
      >> validar_saida

Todas as etapas usam PythonOperator com passagem de metadados via XCom.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from cvm_kafka.cvm_kafka_producer import ensure_kafka_topic, produce_blc4_to_kafka
from cvm_minio.cvm_ingest_minio import run_ingestion
from cvm_mongo.cvm_gold_to_mongo import load_gold_delta_to_mongo, validate_delta_and_mongo
from cvm_spark.cvm_kafka_to_delta import run_spark_job


def _criar_topico_kafka(**context) -> str:
    topico = context["params"]["topico_kafka"]
    return ensure_kafka_topic(topic=topico)


def _ingerir_cvm_para_minio(**context) -> list[str]:
    params = context["params"]
    return run_ingestion(
        bucket=params["bucket_bronze"],
        target_block=params["bloco"],
        months=params["competencias"] or None,
        include_hist=params["incluir_historico"],
        force=params["forcar_download"],
    )


def _publicar_csv_minio_para_kafka(**context) -> dict:
    params = context["params"]
    chaves = context["ti"].xcom_pull(task_ids="ingerir_cvm_para_minio")
    if not chaves:
        raise ValueError(
            "Nenhuma chave CSV recebida da etapa 'ingerir_cvm_para_minio'. "
            "Verifique as competências informadas."
        )
    return produce_blc4_to_kafka(
        keys=chaves,
        bucket=params["bucket_bronze"],
        topic=params["topico_kafka"],
        max_rows_per_file=params["limite_linhas_por_arquivo"],
    )


def _processar_spark_kafka_para_delta(**context) -> dict:
    params = context["params"]
    return run_spark_job(
        topic=params["topico_kafka"],
        silver_path=f"s3a://{params['bucket_silver']}/cda/blc_4_delta/",
        gold_base_path=f"s3a://{params['bucket_gold']}/cda",
    )


def _carregar_gold_para_mongodb(**context) -> dict:
    params = context["params"]
    return load_gold_delta_to_mongo(
        gold_base_uri=f"s3://{params['bucket_gold']}/cda",
        db_name=params["banco_mongo"],
    )


def _validar_saida(**context) -> dict:
    params = context["params"]
    return validate_delta_and_mongo(
        silver_uri=f"s3://{params['bucket_silver']}/cda/blc_4_delta",
        gold_base_uri=f"s3://{params['bucket_gold']}/cda",
        db_name=params["banco_mongo"],
    )


default_args = {
    "owner": "ceub_bigdata",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="pipeline_cvm_blc4_medalhao",
    description="Pipeline CVM CDA (BLC_4): MinIO Bronze -> Kafka JSON -> Spark Delta Lake (Silver + 3 Golds) -> MongoDB",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=[],
    params={
        "bloco": Param(
            "BLC_4",
            type="string",
            title="Bloco CVM CDA",
            description="Bloco de ativos a extrair dos arquivos ZIP da CVM (ex.: BLC_4).",
        ),
        "competencias": Param(
            ["202610"],
            type="array",
            title="Competências (AAAAMM)",
            description="Competências no formato AAAAMM — uma por linha ou separadas por vírgula (ex.: 202501, 202502).",
        ),
        "incluir_historico": Param(
            False,
            type="boolean",
            title="Incluir histórico (HIST/)",
            description="Quando verdadeiro, inclui os arquivos anuais pré-2023 da pasta HIST/.",
        ),
        "forcar_download": Param(
            False,
            type="boolean",
            title="Forçar reenvio",
            description="Ignora o cache de ETag e reenvia os CSVs para o MinIO Bronze.",
        ),
        "limite_linhas_por_arquivo": Param(
            5000,
            type=["integer", "null"],
            title="Limite de linhas por CSV",
            description="Cap opcional para testes rápidos (use null para carga completa do mês).",
        ),
        "bucket_bronze": Param("cvm-bronze", type="string", title="Bucket Bronze"),
        "bucket_silver": Param("cvm-silver", type="string", title="Bucket Silver"),
        "bucket_gold": Param("cvm-gold", type="string", title="Bucket Gold"),
        "topico_kafka": Param("cvm_blc_4", type="string", title="Tópico Kafka"),
        "banco_mongo": Param("cvm", type="string", title="Banco MongoDB"),
    },
) as dag:
    criar_topico_kafka = PythonOperator(
        task_id="criar_topico_kafka",
        python_callable=_criar_topico_kafka,
    )

    ingerir_cvm_para_minio = PythonOperator(
        task_id="ingerir_cvm_para_minio",
        python_callable=_ingerir_cvm_para_minio,
    )

    publicar_csv_minio_para_kafka = PythonOperator(
        task_id="publicar_csv_minio_para_kafka",
        python_callable=_publicar_csv_minio_para_kafka,
    )

    processar_spark_kafka_para_delta = PythonOperator(
        task_id="processar_spark_kafka_para_delta",
        python_callable=_processar_spark_kafka_para_delta,
    )

    carregar_gold_para_mongodb = PythonOperator(
        task_id="carregar_gold_para_mongodb",
        python_callable=_carregar_gold_para_mongodb,
    )

    validar_saida = PythonOperator(
        task_id="validar_saida",
        python_callable=_validar_saida,
    )

    (
        criar_topico_kafka
        >> ingerir_cvm_para_minio
        >> publicar_csv_minio_para_kafka
        >> processar_spark_kafka_para_delta
        >> carregar_gold_para_mongodb
        >> validar_saida
    )
