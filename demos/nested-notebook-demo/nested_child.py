# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import json
import re
import uuid

for key in ("event_table", "root_id", "invocation_id", "parent_id", "role",
            "next_path", "fail_grandchild", "fail_child"):
    dbutils.widgets.text(key, "")

# COMMAND ----------

params = {key: dbutils.widgets.get(key) for key in (
    "event_table", "root_id", "invocation_id", "parent_id", "role",
    "next_path", "fail_grandchild", "fail_child",
)}
table = params["event_table"]
role = params["role"]
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){2}", table):
    raise ValueError("Invalid event_table")
if role not in {"child", "grandchild"}:
    raise ValueError("Run this notebook through the driver")


def record(event, order, detail):
    spark.sql(f"""
        INSERT INTO {table}
        VALUES (:root, :invocation, :parent, :role, :ordinal,
                current_timestamp(), :event, :detail)
    """, args={
        "root": params["root_id"], "invocation": params["invocation_id"],
        "parent": params["parent_id"], "role": role, "ordinal": order,
        "event": event, "detail": detail,
    }).collect()


record("STARTED", 1, "Worker started")
try:
    if role == "child":
        if params["fail_child"] == "true":
            raise ValueError("DEMO_CHILD_FAILURE")
        result = {"child_rows": len([10, 20])}
        if params["next_path"]:
            next_id = uuid.uuid4().hex
            result["grandchild"] = json.loads(dbutils.notebook.run(params["next_path"], 600, {
                **params, "role": "grandchild", "next_path": "",
                "invocation_id": next_id, "parent_id": params["invocation_id"],
            }))
    else:
        print("GRANDCHILD_PRINT_ONLY")
        source = [10, 20, None, 30]
        accepted = [value for value in source if value is not None]
        record("WARNING", 2, f"Skipped {len(source) - len(accepted)} null input")
        if params["fail_grandchild"] == "true":
            raise ValueError("DEMO_INVALID_PARTITION")
        result = {"rows": len(accepted)}
    record("SUCCEEDED", 3, json.dumps(result))
except Exception as exc:
    # Store a controlled message. Raw execution exceptions can contain sensitive data.
    detail = str(exc) if str(exc) in {"DEMO_CHILD_FAILURE", "DEMO_INVALID_PARTITION"} else type(exc).__name__
    try:
        record("FAILED", 3, detail)
    except Exception:
        print("Failed to persist FAILED event for", params["invocation_id"])
    raise

# Keep exit outside the error handler so notebook exit is never recorded as failure.
dbutils.notebook.exit(json.dumps(result))