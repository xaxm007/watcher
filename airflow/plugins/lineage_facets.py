from attrs import define
from openlineage.client.generated.base import DatasetFacet, RunFacet

SCHEMA_BASE = "https://example.com/data-lineage/facets/1-0-0"

STAGES = {"ingest": "ingestion", "map_customers": "transformation", "export": "export"}


@define
class PipelineContextRunFacet(RunFacet):
    stage: str
    tenant: str
    projectId: str

    @staticmethod
    def _get_schema() -> str:
        return f"{SCHEMA_BASE}/PipelineContextRunFacet.json"

@define
class FileSourceDatasetFacet(DatasetFacet):
    uploadedBy: str
    sourceSystem: str
    sizeBytes: int
    sha256: str

    @staticmethod
    def _get_schema() -> str:
        return f"{SCHEMA_BASE}/FileSourceDatasetFacet.json"

def pipeline_context(ti, ti_state):
    params = ti.get_template_context()["params"]
    return {
        "pipelineContext": PipelineContextRunFacet(
            stage=STAGES.get(ti.task_id, "unknown"),
            tenant=params["tenant"],
            projectId=params["project_id"],
        )
    }
