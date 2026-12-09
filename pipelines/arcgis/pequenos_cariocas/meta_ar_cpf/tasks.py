import json

import pandas as pd
import prefect
from prefect import task
import requests

from pipelines.arcgis.constants import settings
from pipelines.arcgis.pequenos_cariocas.meta_ar_cpf.constants import (
    CREATE_TABLE,
    DATASET,
    DRY_RUN,
    IS_PROD,
)
from pipelines.arcgis.pequenos_cariocas.tasks import (
    _DATE_CLASSIC_COLUMNS,
    _to_arcgis_value,
)
from pipelines.arcgis.utils import _get_arcgis_token, bq_client, resolve_arcgis_url

CW_TABLE_NAME = "crosswalk_meta_acordo_resultados_cpf" if IS_PROD else "crosswalk_meta_ar_cpf"


@task
def ensure_crosswalk_table():
    """Cria a tabela crosswalk caso não exista."""
    client = bq_client()
    project = settings.GCP_PROJECT
    dataset = DATASET
    table_id = f"{project}.{dataset}.{CW_TABLE_NAME}"

    try:
        client.get_table(table_id)
    except Exception:
        query = f"""
        CREATE TABLE IF NOT EXISTS `{table_id}` (
            id_membro_familia STRING NOT NULL,
            objectid_arcgis INT64 NOT NULL,
            data_ultima_sinc TIMESTAMP
        )
        """
        client.query(query).result()
        logger = prefect.get_run_logger()
        logger.info(f"Crosswalk table created: {table_id}")


@task
def apply_arcgis_adds(item_id: str, layer_idx: int = 0):
    """
    Insere features novas no ArcGIS e registra os objectid na crosswalk.
    Pessoas elegíveis: data_saida IS NULL (monitoradas) sem objectid na crosswalk.
    """
    logger = prefect.get_run_logger()
    client = bq_client()
    project = settings.GCP_PROJECT
    create_table = f"{project}.{DATASET}.{CREATE_TABLE}"
    cw_table = f"{project}.{DATASET}.{CW_TABLE_NAME}"

    # 1. Garantir que crosswalk existe
    ensure_crosswalk_table()

    # 2. Candidatos a create já vêm resolvidos pelo dbt (mart × crosswalk)
    query = f"SELECT * FROM `{create_table}`"  # noqa: S608
    rows = client.query(query).to_dataframe()

    if rows.empty:
        logger.info("Nenhum novo ingresso para adicionar no ArcGIS.")
        return 0

    logger.info(f"Adicionando {len(rows)} novas pessoas ao ArcGIS...")

    # 3. Resolver URL e token
    service_url = resolve_arcgis_url(item_id, layer_idx)
    token = _get_arcgis_token()
    edits_url = f"{service_url}/applyEdits"

    # 4. Montar payload de adds
    adds = []
    for _, row in rows.iterrows():
        attrs = {}
        for col in row.index:
            value = row[col]
            # Tratar nulos e valores especiais (mesmo padrão do apply_arcgis_feedback)
            # Colunas internas do BQ que não existem no layer ArcGIS:
            # bairro desativado [2026-08-25] — redundante com bairro_cadun; campo
            # removido do layer. Reversível: tirar da lista + recriar campo no layer.
            if col.lower() in ("objectid", "data_particao", "bairro"):
                continue
            # Campos Date clássicos (esriFieldTypeDate) rejeitam string ISO e
            # esperam epoch ms — mesma conversão do apply_arcgis_feedback.
            if col in _DATE_CLASSIC_COLUMNS:
                if value is None or pd.isna(value):
                    attrs[col] = None
                else:
                    attrs[col] = _to_arcgis_value(
                        col, pd.Timestamp(value).strftime("%Y-%m-%d")
                    )
                continue
            # Converte date/datetime para string ISO (json.dumps não serializa date nativo)
            if hasattr(value, 'isoformat'):
                value = value.isoformat()
            clean = value
            if str(value).strip().lower() in ["none", "nan", "null", "", "nat", "<na>"]:
                clean = None
            attrs[col] = clean
        adds.append({"attributes": attrs})

    # 5. Enviar em lotes
    logger.info(f"Preparados {len(adds)} adds para o ArcGIS.")
    if DRY_RUN:
        logger.info(f"[DRY_RUN] {len(adds)} adds prontos; nenhum applyEdits executado.")
        return 0

    batch_size = 100
    total_added = 0
    inserted = []

    for i in range(0, len(adds), batch_size):
        batch = adds[i : i + batch_size]
        payload = {
            "f": "json",
            "token": token,
            "adds": json.dumps(batch),
        }
        try:
            response = requests.post(edits_url, data=payload, timeout=120)
            response.raise_for_status()
            result = response.json()
            add_results = result.get("addResults", [])
            for idx, r_ in enumerate(add_results):
                if r_.get("success"):
                    total_added += 1
                    batch_idx = r_.get("addParam", idx)
                    id_membro = batch[batch_idx]["attributes"].get("id_membro_familia", "")
                    inserted.append({
                        "objectid_arcgis": int(r_["objectId"]),
                        "id_membro_familia": id_membro,
                    })
                else:
                    logger.warning(f"Falha ao adicionar (indice {idx}): {r_}")
        except Exception as e:
            logger.error(f"Erro no lote {i} (batch size {len(batch)}): {e}")
            try:
                logger.error(f"HTTP status: {response.status_code}, body: {response.text[:500]}")
            except Exception:  # noqa: S110 (log secundário opcional)
                pass

    # 6. Registrar objectids na crosswalk
    if inserted:
        import datetime
        now = datetime.datetime.now(tz=datetime.UTC)
        query_insert = f"""
            INSERT INTO `{cw_table}` (id_membro_familia, objectid_arcgis, data_ultima_sinc)
            VALUES {', '.join(
                f"('{r['id_membro_familia']}', {r['objectid_arcgis']}, TIMESTAMP('{now.isoformat()}'))"
                for r in inserted
            )}
        """  # noqa: S608 (nomes de tabela vêm de constantes internas)
        try:
            client.query(query_insert).result()
            logger.info(f"Registrados {len(inserted)} objectids na crosswalk.")
        except Exception as e:
            logger.error(f"Erro ao atualizar crosswalk: {e}")

    logger.info(f"Total adicionado: {total_added}")
    return total_added
