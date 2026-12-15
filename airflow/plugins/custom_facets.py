"""Custom OpenLineage run facets, wired in via AIRFLOW__OPENLINEAGE__CUSTOM_RUN_FACETS."""

import os

from attrs import define
from openlineage.client.facet_v2 import RunFacet


@define
class PipelineInfoRunFacet(RunFacet):
    team: str
    environment: str
    owner: str
    try_number: int
    state: str

    @staticmethod
    def _get_schema() -> str:
        # Facet is identified by this URL; it need not resolve for Marquez to store it.
        return "https://example.com/schemas/PipelineInfoRunFacet.json"


def pipeline_info(ti, ti_state) -> dict[str, RunFacet]:
    """Called by the provider on every task start, success and failure event."""
    return {
        "pipelineInfo": PipelineInfoRunFacet(
            team="data-platform",
            environment=os.getenv("LINEAGE_ENV", "local"),
            owner=ti.task.owner,
            try_number=ti.try_number,
            state=str(ti_state),
        )
    }
