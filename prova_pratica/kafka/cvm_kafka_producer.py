"""Producer em lote: MinIO (CSV Bronze) -> Kafka (JSON) para dados CVM CDA BLC_4.

Módulo pronto para o Airflow:
- `ensure_kafka_topic(...)` cria o tópico Kafka caso ele ainda não exista.
- `produce_blc4_to_kafka(...)` lê os CSVs do bloco 4 no MinIO via boto3 em streaming
  e publica cada linha como JSON UTF-8 no Kafka usando `kafka-python`.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
from typing import Iterable

import boto3
from botocore.client import Config
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("cvm_kafka_producer")

DEFAULT_TOPIC = "cvm_blc_4"
DEFAULT_BUCKET = "cvm-bronze"
DEFAULT_PREFIX = "cda/block=BLC_4/"


def get_bootstrap_servers() -> list[str]:
    """Lê a lista de brokers Kafka da variável de ambiente KAFKA_BOOTSTRAP_SERVERS."""
    raw = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka1:9092,kafka2:9093")
    return [s.strip() for s in raw.split(",") if s.strip()]


def get_s3_client():
    """Cria o cliente boto3 apontando para o MinIO na rede Docker."""
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_USER"],
        aws_secret_access_key=os.environ["MINIO_PASS"],
        region_name=os.environ.get("MINIO_REGION", "us-east-1"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_kafka_topic(
    topic: str = DEFAULT_TOPIC,
    num_partitions: int = 2,
    replication_factor: int = 2,
) -> str:
    """Garante que o tópico de destino exista no cluster Kafka (idempotente)."""
    servers = get_bootstrap_servers()
    admin = KafkaAdminClient(bootstrap_servers=servers, client_id="cvm-airflow-admin")
    try:
        existing = set(admin.list_topics())
        if topic in existing:
            logger.info("Tópico Kafka já existente: %s", topic)
            return topic

        new_topic = NewTopic(
            name=topic,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
        )
        try:
            admin.create_topics([new_topic])
            logger.info(
                "Tópico Kafka criado: %s (partições=%d, replicação=%d)",
                topic,
                num_partitions,
                replication_factor,
            )
        except TopicAlreadyExistsError:
            logger.info("Tópico Kafka já existente: %s", topic)
    finally:
        admin.close()

    return topic


def list_bronze_keys(
    s3,
    bucket: str = DEFAULT_BUCKET,
    prefix: str = DEFAULT_PREFIX,
) -> list[str]:
    """Lista todas as chaves CSV disponíveis sob o prefixo informado no bucket Bronze."""
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].lower().endswith(".csv"):
                keys.append(obj["Key"])
    return sorted(keys)


def produce_blc4_to_kafka(
    keys: Iterable[str] | None = None,
    bucket: str = DEFAULT_BUCKET,
    prefix: str = DEFAULT_PREFIX,
    topic: str = DEFAULT_TOPIC,
    max_rows_per_file: int | None = None,
) -> dict:
    """Lê os CSVs do MinIO em streaming e publica cada registro em JSON no Kafka."""
    s3 = get_s3_client()
    target_keys = list(keys) if keys else list_bronze_keys(s3, bucket=bucket, prefix=prefix)
    if not target_keys:
        raise ValueError(f"Nenhum arquivo CSV encontrado em s3://{bucket}/{prefix}")

    producer = KafkaProducer(
        bootstrap_servers=get_bootstrap_servers(),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        compression_type="gzip",
        linger_ms=20,
        batch_size=65536,
    )

    total_sent = 0
    try:
        for key in target_keys:
            logger.info("Enviando s3://%s/%s -> tópico Kafka '%s'", bucket, key, topic)
            resp = s3.get_object(Bucket=bucket, Key=key)
            body = resp["Body"]
            file_sent = 0
            try:
                # Decodifica linha a linha em iso-8859-1 sem carregar o CSV inteiro na RAM
                lines = (
                    line.decode("iso-8859-1") + "\n"
                    for line in body.iter_lines(chunk_size=65536)
                )
                reader = csv.DictReader(lines, delimiter=";")

                for row in reader:
                    row["_source_key"] = key
                    # Particiona pelo CNPJ do fundo para manter a ordenação por fundo
                    partition_key = (
                        row.get("CNPJ_FUNDO_CLASSE") or row.get("CNPJ_FUNDO") or ""
                    )
                    producer.send(topic, key=partition_key, value=row)
                    file_sent += 1
                    total_sent += 1

                    if max_rows_per_file and file_sent >= max_rows_per_file:
                        logger.info(
                            "Limite de %d linhas atingido para %s",
                            max_rows_per_file,
                            key,
                        )
                        break
            finally:
                body.close()

            producer.flush()
            logger.info("Publicadas %d linhas de %s", file_sent, key)
    finally:
        producer.flush()
        producer.close()

    summary = {"topic": topic, "files": len(target_keys), "messages_sent": total_sent}
    logger.info("Publicação no Kafka concluída: %s", summary)
    return summary


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publica CSVs CVM BLC_4 do MinIO no Kafka.")
    parser.add_argument("--bucket", default=DEFAULT_BUCKET, help="Bucket de origem no MinIO.")
    parser.add_argument("--prefix", default=DEFAULT_PREFIX, help="Prefixo dos CSVs no bucket.")
    parser.add_argument("--topic", default=DEFAULT_TOPIC, help="Tópico Kafka de destino.")
    parser.add_argument("--keys", nargs="+", help="Chaves específicas do MinIO para publicar.")
    parser.add_argument(
        "--max-rows-per-file",
        type=int,
        default=None,
        help="Limite opcional de linhas por arquivo para testes rápidos.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    ensure_kafka_topic(topic=args.topic)
    produce_blc4_to_kafka(
        keys=args.keys,
        bucket=args.bucket,
        prefix=args.prefix,
        topic=args.topic,
        max_rows_per_file=args.max_rows_per_file,
    )
