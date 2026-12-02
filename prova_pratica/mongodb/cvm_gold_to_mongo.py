"""Carga das 3 tabelas Gold (Delta Lake no MinIO) para o MongoDB com upserts idempotentes.

Tabelas carregadas no banco `cvm`:
- `gold_ranking_ativos`: ranking de ativos, fluxo líquido e empréstimo enriquecido por segmento.
- `gold_carteira_fundos`: carteira, gestora, classe CVM, público-alvo, concentração e emissor ligado.
- `gold_alocacao_mercado`: distribuição macro por classe CVM, tipo de aplicação, ativo e negociação.

Também fornece a validação final das camadas Silver Delta, Gold Delta e MongoDB para o Airflow.
"""

from __future__ import annotations

import datetime as dt
import logging
import math
import os
from urllib.parse import quote_plus

from deltalake import DeltaTable
from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("cvm_gold_to_mongo")

DEFAULT_SILVER_URI = "s3://cvm-silver/cda/blc_4_delta"
DEFAULT_GOLD_BASE_URI = "s3://cvm-gold/cda"
DEFAULT_MONGO_DB = "cvm"

# Mapeamento: coleção MongoDB -> pasta Delta, chaves do _id determinístico e índices
GOLD_COLLECTIONS = {
    "gold_ranking_ativos": {
        "delta_folder": "gold_ranking_ativos_delta",
        "key_fields": (
            "dt_comptc",
            "cd_ativo",
            "tp_ativo",
            "classe_cvm",
            "publico_alvo",
            "exclusivo",
            "eh_bancao",
            "eh_master",
            "eh_previdencia",
            "eh_fmp_fgts",
        ),
        "indexes": [
            [("dt_comptc", DESCENDING), ("classe_cvm", ASCENDING), ("publico_alvo", ASCENDING)],
            [("dt_comptc", DESCENDING), ("vl_merc_total", DESCENDING)],
            [("cd_ativo", ASCENDING)],
        ],
    },
    "gold_carteira_fundos": {
        "delta_folder": "gold_carteira_fundos_delta",
        "key_fields": ("dt_comptc", "cnpj_fundo"),
        "indexes": [
            [("dt_comptc", DESCENDING), ("classe_cvm", ASCENDING), ("publico_alvo", ASCENDING)],
            [("dt_comptc", DESCENDING), ("vl_merc_total", DESCENDING)],
            [("gestor", ASCENDING)],
            [("pct_emissor_ligado", DESCENDING)],
        ],
    },
    "gold_alocacao_mercado": {
        "delta_folder": "gold_alocacao_mercado_delta",
        "key_fields": (
            "dt_comptc",
            "classe_cvm",
            "publico_alvo",
            "exclusivo",
            "eh_bancao",
            "eh_master",
            "eh_previdencia",
            "eh_fmp_fgts",
            "tp_aplic",
            "tp_ativo",
            "tp_negoc",
        ),
        "indexes": [
            [("dt_comptc", DESCENDING), ("classe_cvm", ASCENDING), ("publico_alvo", ASCENDING)],
            [("tp_aplic", ASCENDING)],
        ],
    },
}


def get_delta_storage_options() -> dict[str, str]:
    """Configurações de acesso S3/HTTP para a biblioteca deltalake conectar ao MinIO."""
    return {
        "AWS_ENDPOINT_URL": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        "AWS_ACCESS_KEY_ID": os.environ["MINIO_USER"],
        "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_PASS"],
        "AWS_REGION": os.environ.get("MINIO_REGION", "us-east-1"),
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def get_mongo_client() -> MongoClient:
    """Cria a conexão autenticada com o MongoDB usando variáveis de ambiente."""
    host = os.environ.get("MONGO_HOST", "cvm-mongo")
    port = os.environ.get("MONGO_PORT", "27017")
    user = quote_plus(os.environ["MONGO_USER"])
    password = quote_plus(os.environ["MONGO_PASS"])
    uri = f"mongodb://{user}:{password}@{host}:{port}/?authSource=admin"
    return MongoClient(uri, serverSelectionTimeoutMS=10000)


def _normalize_doc(row: dict, key_fields: tuple[str, ...]) -> dict:
    """Converte tipos Python/Arrow (date, NaN) para BSON e gera _id determinístico."""
    clean = {}
    for k, v in row.items():
        if isinstance(v, dt.datetime):
            clean[k] = v
        elif isinstance(v, dt.date):
            clean[k] = v.isoformat()
        elif isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
            clean[k] = None
        else:
            clean[k] = v

    clean["_id"] = "|".join(str(clean.get(f, "")) for f in key_fields)
    clean["loaded_at"] = dt.datetime.now(dt.timezone.utc)
    return clean


def _sync_docs_to_cosmos(col_name: str, docs: list[dict], db_name: str) -> None:
    """Sincroniza opcionalmente os documentos Gold no Azure Cosmos DB (quando COSMOS_MONGO_URI está definido)."""
    import time
    from pymongo.errors import BulkWriteError, OperationFailure

    cosmos_uri = os.environ.get("COSMOS_MONGO_URI")
    if not cosmos_uri or not docs:
        return

    c = MongoClient(cosmos_uri, retryWrites=False, serverSelectionTimeoutMS=10000)
    try:
        col = c[db_name][col_name]
        for start in range(0, len(docs), 50):
            ops = [UpdateOne({"_id": d["_id"]}, {"$set": d}, upsert=True) for d in docs[start : start + 50]]
            for attempt in range(15):
                try:
                    col.bulk_write(ops, ordered=False)
                    break
                except (BulkWriteError, OperationFailure) as exc:
                    if getattr(exc, "code", None) == 16500 or "16500" in str(exc) or "429" in str(exc):
                        time.sleep(0.5 * min(attempt + 1, 6))
                    else:
                        raise
    finally:
        c.close()


def load_gold_delta_to_mongo(
    gold_base_uri: str = DEFAULT_GOLD_BASE_URI,
    db_name: str | None = None,
    batch_size: int = 1000,
) -> dict:
    """Lê o snapshot ativo de cada tabela Gold Delta no MinIO e faz upsert no MongoDB."""
    db_name = db_name or os.environ.get("MONGO_DB", DEFAULT_MONGO_DB)
    base_uri = gold_base_uri.rstrip("/")
    storage_opts = get_delta_storage_options()

    client = get_mongo_client()
    results = {}
    try:
        db = client[db_name]
        for col_name, cfg in GOLD_COLLECTIONS.items():
            uri = f"{base_uri}/{cfg['delta_folder']}"
            delta_table = DeltaTable(uri, storage_options=storage_opts)
            delta_version = delta_table.version()
            rows = delta_table.to_pyarrow_table().to_pylist()

            if not rows:
                raise ValueError(f"A tabela Gold Delta {uri} (v{delta_version}) está vazia")

            collection = db[col_name]
            for idx in cfg["indexes"]:
                collection.create_index(idx)

            upserted = 0
            modified = 0
            matched = 0
            for start in range(0, len(rows), batch_size):
                batch = rows[start : start + batch_size]
                docs = [_normalize_doc(row, cfg["key_fields"]) for row in batch]
                ops = [UpdateOne({"_id": doc["_id"]}, {"$set": doc}, upsert=True) for doc in docs]
                res = collection.bulk_write(ops, ordered=False)
                _sync_docs_to_cosmos(col_name, docs, db_name)
                upserted += res.upserted_count
                modified += res.modified_count
                matched += res.matched_count

            total_docs = collection.count_documents({})
            results[col_name] = {
                "delta_version": delta_version,
                "rows_read": len(rows),
                "upserted": upserted,
                "modified": modified,
                "matched": matched,
                "mongo_total_docs": total_docs,
            }
            logger.info("Gold '%s' (v%d) carregada no MongoDB: %s", col_name, delta_version, results[col_name])

        return results
    finally:
        client.close()


def validate_delta_and_mongo(
    silver_uri: str = DEFAULT_SILVER_URI,
    gold_base_uri: str = DEFAULT_GOLD_BASE_URI,
    db_name: str | None = None,
) -> dict:
    """Valida Silver Delta, todas as 3 tabelas Gold Delta e suas coleções no MongoDB."""
    db_name = db_name or os.environ.get("MONGO_DB", DEFAULT_MONGO_DB)
    base_uri = gold_base_uri.rstrip("/")
    storage_opts = get_delta_storage_options()

    dt_silver = DeltaTable(silver_uri, storage_options=storage_opts)
    silver_files = dt_silver.file_uris()
    silver_rows = dt_silver.to_pyarrow_table().num_rows
    if not silver_files or silver_rows == 0:
        raise ValueError(f"Falha na validação da camada Silver Delta em {silver_uri}")

    results: dict = {
        "silver": {
            "delta_version": dt_silver.version(),
            "active_files": len(silver_files),
            "rows": silver_rows,
        },
        "gold_delta": {},
        "mongodb": {},
    }
    logger.info("Camada Silver Delta validada: %s", results["silver"])

    client = get_mongo_client()
    try:
        db = client[db_name]
        for col_name, cfg in GOLD_COLLECTIONS.items():
            uri = f"{base_uri}/{cfg['delta_folder']}"
            dt_gold = DeltaTable(uri, storage_options=storage_opts)
            g_files = dt_gold.file_uris()
            g_rows = dt_gold.to_pyarrow_table().num_rows
            if not g_files or g_rows == 0:
                raise ValueError(f"Falha na validação da tabela Gold Delta '{col_name}' em {uri}")

            results["gold_delta"][col_name] = {
                "delta_version": dt_gold.version(),
                "active_files": len(g_files),
                "rows": g_rows,
            }

            mongo_count = db[col_name].count_documents({})
            if mongo_count == 0:
                raise ValueError(f"Falha na validação: 0 documentos em {db_name}.{col_name}")

            results["mongodb"][col_name] = {"documents": mongo_count}
            logger.info(
                "Gold '%s' validada — Delta v%d (%d linhas) | MongoDB (%d docs)",
                col_name,
                dt_gold.version(),
                g_rows,
                mongo_count,
            )

        return results
    finally:
        client.close()


if __name__ == "__main__":
    load_gold_delta_to_mongo()
    validate_delta_and_mongo()
