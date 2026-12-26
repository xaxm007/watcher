"""
Attach pocTransformRules (and optionally an authoritative columnLineage) to the
event the OpenLineage Spark listener already emitted.

The listener generates the runId for the SQL job that writes the target dataset
inside the JVM, so we cannot post as that run ahead of time. Instead we read the
event back from the file transport, inject our facets, and POST it again under the
SAME job name and runId. Marquez merges it onto the existing run.
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

import yaml

PRODUCER = "https://github.com/you/lineage-poc"
FACET_SCHEMA = f"{PRODUCER}/facets/PocTransformRulesDatasetFacet.json"
CL_SCHEMA = "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json"

RULE_SUBTYPE = {"passthrough": "IDENTITY"}

DEFAULT_EVENTS = "/opt/events/spark-events.jsonl"
DEFAULT_RULES = "/opt/spark-app/configs/mapper_rules.yaml"
DEFAULT_MARQUEZ = "http://marquez-api:9000/api/v1/lineage"
DEFAULT_NS = "postgres://warehouse:5432"
DEFAULT_DATASET = "warehouse.public.customers_mapped"


def load_events(path):
    events = []
    with open(path) as fh:
        for n, line in enumerate(fh, 1):
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError as e:
                print(f"  skipping bad JSON at line {n}: {e}", file=sys.stderr)
    return events


def root_run_id_of(event):
    parent = (event.get("run", {}).get("facets") or {}).get("parent") or {}
    return ((parent.get("root") or {}).get("run") or {}).get("runId")


def find_output_event(events, namespace, name, root_run_id=None, event_type="COMPLETE"):
    """Newest event of event_type that writes the given dataset. Scoped to one DAG
    run when root_run_id is given, since the JSONL accumulates across runs."""
    matches = []
    for ev in events:
        if ev.get("eventType") != event_type:
            continue
        if root_run_id and root_run_id_of(ev) != root_run_id:
            continue
        for ds in ev.get("outputs") or []:
            if ds.get("namespace") == namespace and ds.get("name") == name:
                matches.append(ev)
                break
    if not matches:
        return None
    return max(matches, key=lambda e: e.get("eventTime", ""))


def build_facet(cfg):
    return {
        "_producer": PRODUCER,
        "_schemaURL": FACET_SCHEMA,
        "ruleSetVersion": cfg["version"],
        "sourceSystem": cfg["source_system"],
        "columns": cfg["columns"],
    }


def build_column_lineage(cfg, input_ns, input_name):
    """columnLineage built from mapper_rules.yaml instead of Spark's guess."""
    fields = {}
    for target, rule in cfg["columns"].items():
        subtype = RULE_SUBTYPE.get(rule.get("rule"), "TRANSFORMATION")
        fields[target] = {
            "inputFields": [
                {
                    "namespace": input_ns,
                    "name": input_name,
                    "field": src,
                    "transformations": [{
                        "type": "DIRECT",
                        "subtype": subtype,
                        "description": rule["expression"],
                        "masking": bool(rule.get("masking", False)),
                    }],
                }
                for src in rule["inputs"]
            ]
        }
    return {"_producer": PRODUCER, "_schemaURL": CL_SCHEMA, "fields": fields}

def output_facets(event, namespace, name):
    for ds in event.get("outputs") or []:
        if ds.get("namespace") == namespace and ds.get("name") == name:
            return ds.get("facets") or {}
    return {}


def merge_column_lineage(existing, cfg, input_ns, input_name):
    """Overwrite the columns the rules describe, keep whatever else Spark found.
    Returns (facet, rules_only, spark_only)."""
    ours = build_column_lineage(cfg, input_ns, input_name)
    spark_fields = ((existing or {}).get("fields") or {})
    rule_fields = ours["fields"]

    merged = dict(spark_fields)
    merged.update(rule_fields)

    rules_only = sorted(set(rule_fields) - set(spark_fields))
    spark_only = sorted(set(spark_fields) - set(rule_fields))
    return ({"_producer": PRODUCER, "_schemaURL": CL_SCHEMA, "fields": merged},
            rules_only, spark_only)

def inject(event, namespace, name, facet_name, facet):
    hit = False
    for ds in event.get("outputs") or []:
        if ds.get("namespace") == namespace and ds.get("name") == name:
            ds.setdefault("facets", {})[facet_name] = facet
            hit = True
    if not hit:
        raise RuntimeError(f"no output matched {namespace}:{name}")
    return event


def post(event, url):
    req = urllib.request.Request(
        url,
        data=json.dumps(event).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        return resp.status


def run(root_run_id=None, events_path=None, rules_path=None, marquez_url=None,
        namespace=DEFAULT_NS, dataset=DEFAULT_DATASET,
        with_column_lineage=True, dry_run=False, verbose=False):
    """Single code path. map.py calls this after spark.stop(); so does main()."""
    events_path = events_path or os.environ.get("LINEAGE_EVENTS", DEFAULT_EVENTS)
    rules_path = rules_path or DEFAULT_RULES
    marquez_url = marquez_url or os.environ.get("MARQUEZ_LINEAGE_URL", DEFAULT_MARQUEZ)

    events = load_events(events_path)
    if verbose:
        print(f"read {len(events)} events from {events_path}")

    ev = find_output_event(events, namespace, dataset, root_run_id)
    if ev is None:
        print(f"[lineage] no COMPLETE event for {dataset} (root={root_run_id})",
              file=sys.stderr)
        return False

    if verbose:
        print(f"matched job   {ev['job']['namespace']}/{ev['job']['name']}")
        print(f"        runId {ev['run']['runId']}")
        print(f"        time  {ev.get('eventTime')}")

    cfg = yaml.safe_load(open(rules_path))

    # --- build every facet first, post once at the end ---
    ev = inject(ev, namespace, dataset, "pocTransformRules", build_facet(cfg))

    if with_column_lineage:
        src = (ev.get("inputs") or [{}])[0]
        if src.get("name") and src.get("namespace"):
            existing = output_facets(ev, namespace, dataset).get("columnLineage")
            cl, rules_only, spark_only = merge_column_lineage(
                existing, cfg, src["namespace"], src["name"])
            ev = inject(ev, namespace, dataset, "columnLineage", cl)
            print(f"[lineage] columnLineage merged: "
                  f"{len(cl['fields'])} columns, "
                  f"{len(rules_only)} rules-only, {len(spark_only)} spark-only")
            if spark_only:
                print(f"[lineage] not described by rules, left as Spark emitted: "
                      f"{spark_only}", file=sys.stderr)
        else:
            print("[lineage] no input dataset on the event; columnLineage left as-is",
                  file=sys.stderr)

    if verbose:
        print(f"output facets after inject: {sorted(ev['outputs'][0].get('facets', {}))}")

    if dry_run:
        print(json.dumps(ev, indent=2))
        return True

    try:
        code = post(ev, marquez_url)
    except urllib.error.HTTPError as e:
        print(f"[lineage] HTTP {e.code}: {e.read().decode()[:500]}", file=sys.stderr)
        return False
    except urllib.error.URLError as e:
        print(f"[lineage] could not reach {marquez_url}: {e.reason}", file=sys.stderr)
        return False

    print(f"[lineage] enriched run {ev['run']['runId']} -> HTTP {code}")
    return True


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--events", default=os.environ.get("LINEAGE_EVENTS", DEFAULT_EVENTS))
    p.add_argument("--rules", default=DEFAULT_RULES)
    p.add_argument("--marquez", default=os.environ.get("MARQUEZ_LINEAGE_URL",
                                                       DEFAULT_MARQUEZ))
    p.add_argument("--namespace", default=DEFAULT_NS)
    p.add_argument("--dataset", default=DEFAULT_DATASET)
    p.add_argument("--root-run-id", default=None,
                   help="scope to one DAG run; omit to take the newest match")
    p.add_argument("--dry-run", action="store_true",
                   help="print the enriched event, post nothing")
    p.add_argument("--with-column-lineage", action="store_true",
                   help="leave Spark's columnLineage untouched (degraded; for A/B only)")
    a = p.parse_args()

    ok = run(root_run_id=a.root_run_id, events_path=a.events, rules_path=a.rules,
             marquez_url=a.marquez, namespace=a.namespace, dataset=a.dataset,
             with_column_lineage=not a.no_column_lineage, dry_run=a.dry_run,
             verbose=True)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())