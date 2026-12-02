"""Módulo de ingestão CVM CDA (BLC_4) + Cadastro de Fundos -> MinIO (camada Bronze).

- Pode ser chamado pelo Airflow via PythonOperator (`run_ingestion`) ou via CLI.
- Lê as credenciais do MinIO por variáveis de ambiente (sem senhas fixas no código).
- Garante a criação dos buckets da arquitetura Medalhão (`cvm-bronze`, `cvm-silver`, `cvm-gold`).
- Envia os CSVs do bloco alvo (CDA) e a tabela dimensão de cadastro (`registro_fundo_classe.zip`)
  diretamente para o MinIO em streaming, com controle idempotente por ETag.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import tempfile
import zipfile
from typing import Iterable
from urllib.parse import urljoin

import boto3
import requests
from botocore.client import Config
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("cvm_ingest_minio")

DADOS_URL = "https://dados.cvm.gov.br/dados/FI/DOC/CDA/DADOS/"
HIST_URL = "https://dados.cvm.gov.br/dados/FI/DOC/CDA/DADOS/HIST/"
CADASTRO_URL = "https://dados.cvm.gov.br/dados/FI/CAD/DADOS/registro_fundo_classe.zip"
CADASTRO_FILES = ("registro_classe.csv", "registro_fundo.csv")

MEDALLION_BUCKETS = ("cvm-bronze", "cvm-silver", "cvm-gold")
DEFAULT_BRONZE_BUCKET = "cvm-bronze"
DEFAULT_BLOCK = "BLC_4"

ZIP_RE = re.compile(r'href="(cda_fi_(\d{4,6})\.zip)"')
CSV_RE = re.compile(r"cda_fi_([A-Z0-9_]+?)_(\d{6})\.csv$", re.IGNORECASE)


def get_s3_client():
    """Cria um cliente boto3 S3 configurado para o MinIO via variáveis de ambiente."""
    endpoint_url = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    access_key = os.environ["MINIO_USER"]
    secret_key = os.environ["MINIO_PASS"]
    region = os.environ.get("MINIO_REGION", "us-east-1")

    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


def ensure_buckets(s3=None, buckets: Iterable[str] = MEDALLION_BUCKETS) -> list[str]:
    """Cria os buckets da arquitetura Medalhão no MinIO caso ainda não existam."""
    s3 = s3 or get_s3_client()
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    created: list[str] = []

    for bucket in buckets:
        if bucket not in existing:
            s3.create_bucket(Bucket=bucket)
            created.append(bucket)
            logger.info("Bucket criado: %s", bucket)
        else:
            logger.info("Bucket já existente: %s", bucket)

    return created


def _http_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0"})
    return session


def normalize_months(months: Iterable[str] | str | None, include_hist: bool = False) -> list[str] | None:
    """Normaliza e valida competências aceitas em qualquer formato (lista, vírgula ou colchetes).

    Aceita:
    - Uma por linha na UI do Airflow: ["202501", "202502"]
    - Separadas por vírgula/espaço: ["202501, 202502"] ou "202501, 202502"
    - Lista colada como texto: ["['202501', '202502']"]
    """
    if months is None:
        return None

    raw_items = [months] if isinstance(months, str) else list(months)
    cleaned: list[str] = []
    for item in raw_items:
        text = str(item).strip()
        if not text:
            continue
        # Remove colchetes/aspas e divide por vírgula, ponto-e-vírgula ou espaços
        text = re.sub(r"[\[\]'\"()]", " ", text)
        for token in re.split(r"[,;\s]+", text):
            token = token.strip()
            if not token:
                continue
            if re.fullmatch(r"\d{6}", token):
                mes = int(token[4:6])
                if not 1 <= mes <= 12:
                    raise ValueError(
                        f"Competência inválida '{token}': o mês deve estar entre 01 e 12 (formato AAAAMM)."
                    )
                cleaned.append(token)
            elif include_hist and re.fullmatch(r"\d{4}", token):
                cleaned.append(token)
            else:
                raise ValueError(
                    f"Competência inválida '{token}'. Use o formato AAAAMM (ex.: 202501, 202502)."
                )

    return sorted(set(cleaned)) if cleaned else None


def list_zip_urls(
    session: requests.Session,
    include_hist: bool = False,
    months: Iterable[str] | str | None = None,
    since: str | None = None,
) -> list[str]:
    """Lista as URLs dos arquivos ZIP disponíveis no diretório público da CVM."""
    base_urls = [DADOS_URL] + ([HIST_URL] if include_hist else [])
    normalized_months = normalize_months(months, include_hist=include_hist)
    month_filter = set(normalized_months) if normalized_months else None
    found_periods: set[str] = set()
    urls: list[str] = []

    for base in base_urls:
        resp = session.get(base, timeout=30)
        resp.raise_for_status()
        matches = sorted(set(ZIP_RE.findall(resp.text)), key=lambda m: m[1])
        for fname, period in matches:
            if month_filter and period not in month_filter:
                continue
            if since and len(period) == 6 and period < since:
                continue
            found_periods.add(period)
            urls.append(urljoin(base, fname))

    if month_filter:
        missing = sorted(month_filter - found_periods)
        if missing:
            raise ValueError(
                f"Competência(s) não encontrada(s) no portal da CVM: {missing}. "
                "Para anos anteriores a 2023, marque 'incluir_historico=true' e informe AAAA."
            )

    if not urls:
        raise ValueError("Nenhum arquivo ZIP da CVM encontrado para os parâmetros informados.")

    return urls


def _object_is_current(s3, bucket: str, key: str, source_etag: str) -> bool:
    """Retorna True se o objeto já existe no MinIO com o mesmo ETag de origem."""
    if not source_etag:
        return False
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError:
        return False
    return head.get("Metadata", {}).get("source-etag") == source_etag


def ingest_cadastro(
    s3,
    session: requests.Session,
    bucket: str = DEFAULT_BRONZE_BUCKET,
    force: bool = False,
) -> list[str]:
    """Baixa registro_fundo_classe.zip da CVM e envia os CSVs de cadastro para cvm-bronze/cad/."""
    head_resp = session.head(CADASTRO_URL, timeout=30)
    head_resp.raise_for_status()
    source_etag = head_resp.headers.get("ETag", "").strip('"')

    expected_keys = [f"cad/{fname}" for fname in CADASTRO_FILES]
    if not force and all(_object_is_current(s3, bucket, k, source_etag) for k in expected_keys):
        logger.info("Cadastro CVM já está atualizado no MinIO (ETag=%s)", source_etag)
        return expected_keys

    logger.info("Baixando Cadastro CVM: %s", CADASTRO_URL)
    uploaded: list[str] = []
    with tempfile.TemporaryFile() as tmp:
        with session.get(CADASTRO_URL, stream=True, timeout=120) as resp:
            resp.raise_for_status()
            source_etag = resp.headers.get("ETag", source_etag).strip('"')
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    tmp.write(chunk)

        tmp.seek(0)
        with zipfile.ZipFile(tmp) as zf:
            for info in zf.infolist():
                fname = info.filename.split("/")[-1]
                if fname not in CADASTRO_FILES:
                    continue
                key = f"cad/{fname}"
                with zf.open(info) as csv_stream:
                    s3.upload_fileobj(
                        Fileobj=csv_stream,
                        Bucket=bucket,
                        Key=key,
                        ExtraArgs={
                            "ContentType": "text/csv",
                            "Metadata": {
                                "source-url": CADASTRO_URL,
                                "source-etag": source_etag,
                            },
                        },
                    )
                uploaded.append(key)
                logger.info("Enviado cadastro s3://%s/%s (%d bytes)", bucket, key, info.file_size)

    return uploaded


def ingest_zip(
    url: str,
    s3,
    session: requests.Session,
    bucket: str = DEFAULT_BRONZE_BUCKET,
    target_block: str = DEFAULT_BLOCK,
    force: bool = False,
) -> list[str]:
    """Baixa um arquivo ZIP da CVM e envia os CSVs do bloco alvo direto para o MinIO.

    Retorna todas as chaves cobertas por este ZIP (enviadas ou já atualizadas)
    para que a próxima tarefa do Airflow receba a lista completa via XCom.
    """
    resolved_keys: list[str] = []

    head_resp = session.head(url, timeout=30)
    head_resp.raise_for_status()
    source_etag = head_resp.headers.get("ETag", "").strip('"')

    # Atalho: evita baixar ZIPs mensais (cda_fi_AAAAMM.zip) que já estão atualizados no MinIO
    zip_match = re.search(r"cda_fi_(\d{6})\.zip$", url)
    if not force and zip_match:
        yyyymm = zip_match.group(1)
        expected_key = (
            f"cda/block={target_block.upper()}/year={yyyymm[:4]}/month={yyyymm[4:6]}/"
            f"cda_fi_{target_block.upper()}_{yyyymm}.csv"
        )
        if _object_is_current(s3, bucket, expected_key, source_etag):
            logger.info("Pulando arquivo já atualizado: %s (ETag=%s)", expected_key, source_etag)
            resolved_keys.append(expected_key)
            return resolved_keys

    logger.info("Baixando arquivo ZIP: %s", url)
    with tempfile.TemporaryFile() as tmp:
        with session.get(url, stream=True, timeout=180) as resp:
            resp.raise_for_status()
            source_etag = resp.headers.get("ETag", source_etag).strip('"')
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    tmp.write(chunk)

        tmp.seek(0)
        with zipfile.ZipFile(tmp) as zf:
            for info in zf.infolist():
                if info.is_dir() or not info.filename.lower().endswith(".csv"):
                    continue

                csv_name = info.filename.split("/")[-1]
                match = CSV_RE.search(csv_name)
                if not match or match.group(1).upper() != target_block.upper():
                    continue

                yyyymm = match.group(2)
                key = (
                    f"cda/block={target_block.upper()}/"
                    f"year={yyyymm[:4]}/month={yyyymm[4:6]}/{csv_name}"
                )

                if not force and _object_is_current(s3, bucket, key, source_etag):
                    logger.info("Pulando arquivo já atualizado: %s", key)
                    resolved_keys.append(key)
                    continue

                # Envia o CSV descompactado em streaming direto para o MinIO (memória constante)
                with zf.open(info) as csv_stream:
                    s3.upload_fileobj(
                        Fileobj=csv_stream,
                        Bucket=bucket,
                        Key=key,
                        ExtraArgs={
                            "ContentType": "text/csv",
                            "Metadata": {
                                "source-url": url,
                                "source-etag": source_etag,
                            },
                        },
                    )
                resolved_keys.append(key)
                logger.info("Enviado s3://%s/%s (%d bytes)", bucket, key, info.file_size)

    return resolved_keys


def run_ingestion(
    bucket: str = DEFAULT_BRONZE_BUCKET,
    target_block: str = DEFAULT_BLOCK,
    months: list[str] | None = None,
    since: str | None = None,
    include_hist: bool = False,
    force: bool = False,
) -> list[str]:
    """Ponto de entrada para o PythonOperator do Airflow (retorna a lista de chaves CDA no MinIO)."""
    s3 = get_s3_client()
    ensure_buckets(s3, dict.fromkeys((*MEDALLION_BUCKETS, bucket)))

    session = _http_session()

    # Atualiza a tabela dimensão de Cadastro CVM (classe, gestor, público-alvo) na camada Bronze
    ingest_cadastro(s3=s3, session=session, bucket=bucket, force=force)

    zip_urls = list_zip_urls(
        session=session,
        include_hist=include_hist,
        months=months,
        since=since,
    )
    logger.info("Encontrados %d arquivo(s) ZIP CDA para verificação", len(zip_urls))

    all_uploaded: list[str] = []
    for url in zip_urls:
        all_uploaded.extend(
            ingest_zip(
                url=url,
                s3=s3,
                session=session,
                bucket=bucket,
                target_block=target_block,
                force=force,
            )
        )

    logger.info("Ingestão concluída: %d arquivo(s) CDA processado(s)", len(all_uploaded))
    return all_uploaded


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingere CSVs da CVM (CDA + Cadastro) no MinIO (camada Bronze)."
    )
    parser.add_argument("--bucket", default=DEFAULT_BRONZE_BUCKET, help="Bucket de destino no MinIO.")
    parser.add_argument("--block", default=DEFAULT_BLOCK, help="Bloco CDA a extrair (ex.: BLC_4).")
    parser.add_argument(
        "--months",
        nargs="+",
        help="Competências específicas no formato AAAAMM (ex.: --months 202609 202610).",
    )
    parser.add_argument(
        "--since",
        help="Ingere apenas arquivos mensais a partir da competência AAAAMM (ex.: --since 202501).",
    )
    parser.add_argument(
        "--include-hist",
        action="store_true",
        help="Inclui arquivos anuais anteriores a 2023 da pasta HIST/.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Força o reenvio mesmo quando o ETag já coincide com o MinIO.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run_ingestion(
        bucket=args.bucket,
        target_block=args.block,
        months=args.months,
        since=args.since,
        include_hist=args.include_hist,
        force=args.force,
    )
