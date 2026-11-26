# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import uuid

dbutils.widgets.text("event_table", "")
dbutils.widgets.text("child_path", "")
dbutils.widgets.text("grandchild_path", "")
dbutils.widgets.dropdown("fail_grandchild", "false", ["false", "true"])

# COMMAND ----------

import json
import re

table = dbutils.widgets.get("event_table").strip()
child_path = dbutils.widgets.get("child_path").strip()
grandchild_path = dbutils.widgets.get("grandchild_path").strip()
fail = dbutils.widgets.get("fail_grandchild")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", table):
    raise ValueError("Set event_table to a simple catalog.schema.table name")
if not all(path.startswith("/") for path in (child_path, grandchild_path)) or child_path == grandchild_path:
    raise ValueError("Set two distinct absolute notebook paths")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {table} (
    root_id STRING, invocation_id STRING, parent_id STRING, notebook_role STRING,
    event_order INT, event_time TIMESTAMP, event STRING, detail STRING
) USING DELTA
""")

root_id = uuid.uuid4().hex
print(f"root_id={root_id}")

# COMMAND ----------

try:
    result = json.loads(dbutils.notebook.run(child_path, 1200, {
        "event_table": table, "root_id": root_id,
        "invocation_id": uuid.uuid4().hex, "parent_id": root_id,
        "role": "child", "next_path": grandchild_path,
        "fail_grandchild": fail,
    }))
    assert result["child_rows"] == 2 and result["grandchild"]["rows"] == 3
    print(json.dumps(result, indent=2))
finally:
    display(spark.sql(f"""
        SELECT invocation_id, parent_id, notebook_role, event_time, event, detail
        FROM {table} WHERE root_id = :root_id
        ORDER BY event_time, invocation_id, event_order
    """, args={"root_id": root_id}))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT notebook_role, invocation_id, parent_id, event_time, event, detail
# MAGIC FROM workspace.default.nested_notebook_events_demo
# MAGIC WHERE root_id = '4bf1939d16c14266ad56bf04a0137a34' --fail:false
# MAGIC ORDER BY event_time, invocation_id, event_order;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT root_id,notebook_role, invocation_id, parent_id, event_time, event, detail
# MAGIC FROM workspace.default.nested_notebook_events_demo
# MAGIC WHERE root_id in ( '774569647091121' )--fail:true
# MAGIC ORDER BY root_id,event_time, invocation_id, event_order;
# MAGIC
# MAGIC
# MAGIC -- truncate table workspace.default.nested_notebook_events_demo
# MAGIC --  truncate table system.lakeflow.job_run_timeline

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Task-level results
# MAGIC SELECT *
# MAGIC FROM system.lakeflow.job_task_run_timeline
# MAGIC WHERE workspace_id = '7474654986343565'
# MAGIC   AND job_id= '195649859173387'
# MAGIC   and job_run_id = '774569647091121'
# MAGIC ORDER BY period_end_time, task_key;

# COMMAND ----------

from databricks.sdk import WorkspaceClient

workspace = WorkspaceClient()
run = workspace.jobs.get_run(run_id=774569647091121)

print(f"Job run ID: {run.run_id}")
for task in run.tasks or []:
    state = task.state.result_state if task.state else None
    print(
        f"{task.task_key}: "
        f"run_id={task.run_id}, "
        f"result={state.value if state else 'unavailable'}"
    )
