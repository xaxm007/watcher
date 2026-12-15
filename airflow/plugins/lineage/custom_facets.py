from attrs import define
from openlineage.client.generated.base import RunFacet


PRODUCER = "https://github.com/you/lineage-poc"
SCHEMA = "https://github.com/you/lineage-poc/blob/main/facets/PocPipelineContextRunFacet.json"


@define
class PocPipelineContextRunFacet(RunFacet):
    pipelineStage: str
    ruleSetVersion: str
    sourceSystem: str

    @staticmethod
    def _get_schema() -> str:
        return SCHEMA


def poc_facet(task_instance, ti_state=None):
    stage = {
        "map_customers": "mapper",
    }.get(task_instance.task_id, "unknown")

    return {
        "pocPipelineContext": PocPipelineContextRunFacet(
            pipelineStage=stage,
            ruleSetVersion="v1",
            sourceSystem="crm"
        )
    }