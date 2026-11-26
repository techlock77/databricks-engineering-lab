# Databricks notebook source
import re

for key in ("event_table", "root_id", "child_run_id", "grandchild_state"):
    dbutils.widgets.text(key, "")

# COMMAND ----------

table = dbutils.widgets.get("event_table")
root_id = dbutils.widgets.get("root_id")
child_run_id = dbutils.widgets.get("child_run_id")
state = dbutils.widgets.get("grandchild_state")

if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", table):
    raise ValueError("Set event_table to a simple catalog.schema.table name")
if not root_id.isdecimal() or not child_run_id.isdecimal():
    raise ValueError("Expected resolved Jobs run IDs")
if state not in {"success", "failed", "excluded", "canceled", "evicted", "timedout",
                 "upstream_canceled", "upstream_evicted", "upstream_failed"}:
    raise ValueError(f"Unexpected grandchild result state: {state!r}")

print(f"Lakeflow grandchild result: {state}")
if state == "upstream_failed":
    # A synthetic ID identifies this scheduler event, not a notebook execution.
    spark.sql(f"""
        MERGE INTO {table} AS target
        USING (SELECT :root AS root_id, :outcome_id AS invocation_id,
                      :child AS parent_id) AS source
        ON target.root_id = source.root_id
           AND target.invocation_id = source.invocation_id
           AND target.event = 'UPSTREAM_FAILED'
        WHEN NOT MATCHED THEN INSERT (
            root_id, invocation_id, parent_id, notebook_role,
            event_order, event_time, event, detail
        ) VALUES (
            source.root_id, source.invocation_id, source.parent_id, 'grandchild',
            1, current_timestamp(), 'UPSTREAM_FAILED',
            'Lakeflow blocked the grandchild because its child dependency failed'
        )
    """, args={"root": root_id, "outcome_id": f"scheduler:grandchild:{child_run_id}",
                 "child": child_run_id}).collect()
