import os

from pipelines.arcgis.constants import settings

ITEM_ID = "66155d9b7ccf47d89af31a2bc8ddc5eb"
LAYER_IDX = 0
UPDATES_TABLE = "meta_ar_cpf__updates"
CREATE_TABLE = "meta_ar_cpf__create"

IS_PROD = settings.GCP_PROJECT == "rj-smas"
DATASET = "pequenos_cariocas" if IS_PROD else "pic"
DRY_RUN = os.getenv("DRY_RUN", "false").strip().lower() in ("1", "true", "yes")
