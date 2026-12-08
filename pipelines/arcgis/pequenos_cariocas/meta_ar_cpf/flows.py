from prefect import flow
from prefect_dbt.cli.commands import trigger_dbt_cli_command
from pipelines.arcgis.tasks import load_arcgis_to_bigquery
from pipelines.arcgis.pequenos_cariocas.tasks import apply_arcgis_feedback
from pipelines.arcgis.pequenos_cariocas.meta_ar_cpf.tasks import apply_arcgis_adds
from pipelines.arcgis.pequenos_cariocas.meta_ar_cpf.constants import (
    DATASET,
    ITEM_ID,
    LAYER_IDX,
    UPDATES_TABLE,
)
import os

# --- Subflows ---


@flow(name="Meta AR CPF | Extract")
def flow_extract_meta_ar_cpf():
    """Baixa dados do layer pic_meta_ar_cpf do ArcGIS."""
    return load_arcgis_to_bigquery(
        job_name="meta_ar_cpf",
        item_id=ITEM_ID,
        layer_idx=LAYER_IDX,
    )


@flow(name="Meta AR CPF | Transform (dbt)")
def flow_transform_meta_ar_cpf():
    """Executa modelos dbt do meta_ar_cpf."""
    dbt_target = os.getenv("MODE", "staging")
    return trigger_dbt_cli_command(
        command=f"dbt run --select tag:meta_ar_cpf --target {dbt_target}",
        project_dir="queries",
        profiles_dir="queries",
    )


# --- Subflow: Write-back ---


@flow(name="Meta AR CPF | Write-back")
def flow_feedback_meta_ar_cpf():
    """Envia atualizações de volta para o ArcGIS."""
    creates = apply_arcgis_adds(item_id=ITEM_ID, layer_idx=LAYER_IDX)

    updates = apply_arcgis_feedback(
        item_id=ITEM_ID,
        delta_table=UPDATES_TABLE,
        layer_idx=LAYER_IDX,
        dataset=DATASET,
    )

    return {"create": creates, "updates": updates}


# --- Flows Públicos ---


@flow(name="Meta AR CPF | Operador Sync")
def meta_ar_cpf_operador_sync():
    """
    Sincroniza dados do operador do ArcGIS para o BQ (raw).
    Horário em prod (1x/h). Em staging: manual.
    """
    return flow_extract_meta_ar_cpf()


@flow(name="Meta AR CPF | IPlan Sync")
def meta_ar_cpf_iplan_sync():
    """
    Atualiza o estado a partir do iplan/PIC e sincroniza com o ArcGIS.
    Diário em prod.
    Etapas:
      1. Extract: ArcGIS → BQ (arcgis_raw.meta_ar_cpf_raw), baseline do diff
      2. Transform: dbt models (composição, estado, delta, create/updates)
      3. Write-back: create + updates no ArcGIS
    """
    flow_extract_meta_ar_cpf()
    flow_transform_meta_ar_cpf()
    flow_feedback_meta_ar_cpf()


@flow(name="Meta AR CPF | Cadúnico Sync")
def meta_ar_cpf_cadunico_sync():
    """
    Atualiza dados do CadÚnico e sincroniza com ArcGIS.
    Execução manual / mensal.
    Etapas:
      1. Extract: ArcGIS → BQ (arcgis_raw.meta_ar_cpf_raw)
      2. Transform: dbt models (delta_feedback)
      3. Write-back: adds, updates e sync no ArcGIS
    """
    flow_extract_meta_ar_cpf()
    flow_transform_meta_ar_cpf()
    flow_feedback_meta_ar_cpf()


if __name__ == "__main__":
    import sys
    print("Use 'prefect deployment run ...' para executar os flows.")
    print("  Meta AR CPF | Operador Sync  (extract only, horário)")
    print("  Meta AR CPF | Cadúnico Sync  (ciclo completo, manual)")
