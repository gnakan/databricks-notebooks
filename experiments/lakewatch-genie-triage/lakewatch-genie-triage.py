# Databricks notebook source
# MAGIC %md
# MAGIC In a recent Databricks docs page about [investigating Lakewatch alerts with Genie](https://docs.databricks.com/aws/en/lakewatch/genie/):
# MAGIC
# MAGIC > Genie reads the detection rule that produced the alert, checks how often that rule has fired before, examines the alert's signals, and queries your security data to test benign and malicious explanations.
# MAGIC
# MAGIC An AI that tests the benign and the malicious explanation at the same time? Color me intrigued. The page describes that triage one alert at a time; I extended it to one person read across all of their alerts. The notebook builds a small case system for Stark Industries' benefits adjudication division and plants two accounts that trip the same three [Lakewatch](https://docs.databricks.com/aws/en/lakewatch/) detection rules. Once the alerts fire, Genie reads them twice: each alert on its own, then each account as a case.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC
# MAGIC The notebook runs on [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition) on serverless compute, in about 20 minutes, most of it waiting for the scheduled rules to fire.
# MAGIC
# MAGIC Lakewatch is a Beta feature, and on the Free Edition workspace I used it was already switched on under **username menu > Previews** (filter for "Lakewatch"). A workspace admin can flip it from the [Previews page](https://docs.databricks.com/aws/en/admin/workspace-settings/manage-previews), and the first code cell reads the setting rather than assuming it.
# MAGIC
# MAGIC Lakewatch also needs an environment (a catalog) and folders (schemas) before it holds a rule, and that setup happens in the UI, once per workspace. If the first code cell reports no environment, open the app switcher in the top bar, pick **Lakewatch**, select **Get started with Lakewatch**, keep **Recommended configuration**, and select **Create**. That makes a `lakewatch` catalog with a `datasources` folder and a `detection` folder; the [setup page](https://docs.databricks.com/aws/en/lakewatch/admin/set-up-workspace) covers the permissions it needs. On a Premium or Enterprise workspace the same notebook runs once the preview is on and Lakewatch is set up, and the `LAKEWATCH_CATALOG` widget points it at an environment with a different catalog name.
# MAGIC
# MAGIC There's nothing to install: the [Databricks SDK for Python](https://docs.databricks.com/aws/en/dev-tools/sdk-python) ships with serverless and carries every Lakewatch REST call. The notebook runs on serverless compute, and the detection rules run on a [SQL warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/), the first one the notebook finds. Your own session authenticates everything, and the rules run as you, so they can read the tables the notebook writes. The data is synthetic and generated in the notebook, because a case system needs applicant names and none of them should be real.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration
# MAGIC
# MAGIC Three [widgets](https://docs.databricks.com/aws/en/notebooks/widgets). `RUN_CLEANUP` stays `false` on the first run, because deleting a Lakewatch rule also deletes its alerts, and the Genie reads need the alerts in place. `ALERT_WAIT_MINUTES` bounds how long the notebook waits for the scheduled rules. The case data lands in its own schema in the `workspace` catalog.

# COMMAND ----------

import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

import matplotlib.pyplot as plt
import pandas as pd
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("LAKEWATCH_CATALOG", "lakewatch")
dbutils.widgets.text("ALERT_WAIT_MINUTES", "15")
dbutils.widgets.dropdown("RUN_CLEANUP", "false", ["false", "true"])

LW_CATALOG = dbutils.widgets.get("LAKEWATCH_CATALOG").strip() or "lakewatch"
ALERT_WAIT_MINUTES = int(dbutils.widgets.get("ALERT_WAIT_MINUTES") or 15)
RUN_CLEANUP = dbutils.widgets.get("RUN_CLEANUP") == "true"

CATALOG = "workspace"                      # the default writable catalog on Free Edition
SCHEMA = "lakewatch_genie_triage"
FQ = f"{CATALOG}.{SCHEMA}"
RULE_FOLDER = "detection"                  # the folder the recommended setup creates
RULE_PREFIX = "lwgt_"                      # every rule this notebook creates starts with this

PRIMARY = "adjudicator.0417"               # the account the story is about
DECOY = "qa.reviewer.0212"                 # the account with an innocent explanation for every alert
ACCOUNTS = [PRIMARY, DECOY]

w = WorkspaceClient()
CURRENT_USER = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()


def api(method: str, path: str, body: dict | None = None, query: dict | None = None) -> tuple[int, dict]:
    """Call a workspace REST endpoint through the SDK and return (status, body) without raising."""
    try:
        return 200, (w.api_client.do(method, path, query=query, body=body) or {})
    except Exception as e:  # the SDK raises on non-2xx; keep the status for the gate lines
        status = getattr(e, "status_code", None) or getattr(getattr(e, "response", None), "status_code", None) or 0
        return int(status), {"error": str(e)[:400]}


def parse_ts(s: str) -> datetime:
    """An RFC 3339 timestamp from the Lakewatch API (nanoseconds allowed) as an aware UTC datetime."""
    s = s.replace("Z", "")
    base, _, frac = s.partition(".")
    return datetime.fromisoformat(base + ("." + frac[:6] if frac else "")).replace(tzinfo=timezone.utc)


def items(body: dict) -> list:
    """The first list in a Lakewatch list response, whatever its key."""
    return next((v for v in body.values() if isinstance(v, list)), [])


print(f"User              : {CURRENT_USER}")
print(f"Case data schema  : {FQ}")
print(f"Lakewatch catalog : {LW_CATALOG}")
print(f"Alert wait        : up to {ALERT_WAIT_MINUTES} minutes")
print(f"Cleanup this run  : {RUN_CLEANUP}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Check what this workspace can reach
# MAGIC
# MAGIC Four gates, one line each. The first reads the `lakewatch` entry from the workspace settings API, the same switch the Previews page shows. The second lists Lakewatch environments, the third lists the environment's folders and looks for `detection`, and the fourth finds a SQL warehouse for the rules. A failed gate names its fix.

# COMMAND ----------

gates_ok = True

# [gate 1] the Lakewatch preview is on.
code, body = api("GET", "/api/2.1/settings/lakewatch")
preview_on = body.get("effective_boolean_val", {}).get("value") if code == 200 else None
if preview_on is True:
    print("[gate 1] Previews: Lakewatch (lakewatch) -> OK (on)")
else:
    gates_ok = False
    print(f"[gate 1] Previews: Lakewatch (lakewatch) -> FAIL (http {code}, effective={preview_on}). "
          "A workspace admin turns it on from the username menu > Previews.")

# [gate 2] a Lakewatch environment exists; use the widget's catalog, or the only one there is.
code, body = api("GET", "/api/2.0/lakewatch/environments")
envs = [e.get("catalog_name") for e in body.get("environments", [])] if code == 200 else []
if LW_CATALOG not in envs and len(envs) == 1:
    LW_CATALOG = envs[0]
if LW_CATALOG in envs:
    print(f"[gate 2] Lakewatch environment '{LW_CATALOG}' -> OK")
else:
    gates_ok = False
    print(f"[gate 2] Lakewatch environment -> FAIL (http {code}, found {envs}). "
          "Open the app switcher > Lakewatch > Get started with Lakewatch > Recommended configuration > Create.")

# [gate 3] the environment's folders, including the one rules go in.
code, body = api("GET", "/api/2.0/lakewatch/folders", query={"catalog_name": LW_CATALOG})
folders = [f.get("schema_name") for f in body.get("folders", [])] if code == 200 else []
if RULE_FOLDER in folders:
    print(f"[gate 3] Folders in {LW_CATALOG}: {folders} -> OK")
else:
    gates_ok = False
    print(f"[gate 3] Folders in {LW_CATALOG} -> FAIL (http {code}, found {folders}). "
          "The recommended Lakewatch setup creates 'datasources' and 'detection'.")

# [gate 4] a SQL warehouse for the scheduled rules; prefer a serverless one.
warehouses = list(w.warehouses.list())
warehouses.sort(key=lambda wh: (not bool(wh.enable_serverless_compute), wh.name or ""))
WAREHOUSE_ID = warehouses[0].id if warehouses else None
if WAREHOUSE_ID:
    print(f"[gate 4] SQL warehouse for rules: {warehouses[0].name} ({WAREHOUSE_ID}) -> OK")
else:
    gates_ok = False
    print("[gate 4] SQL warehouse for rules -> FAIL (none found). Create one under SQL Warehouses.")

lakewatch_environment = {"catalog": LW_CATALOG, "preview_on": preview_on, "folders": folders,
                         "detection_folder_found": RULE_FOLDER in folders}
assert gates_ok, "A gate failed; the line above it names the fix."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Build the case system
# MAGIC
# MAGIC Nine [Delta](https://docs.databricks.com/aws/en/delta/) tables in one schema. Three hold events the rules read: sign-ins, case-file opens and case exports. Six hold the context an analyst would check during triage: the HR directory, queue assignments, the cases themselves, the device inventory, approved tickets and sanctioned export destinations. Every table and column carries a comment, so anything that reads the schema, Genie included, can tell what it holds.
# MAGIC
# MAGIC There are 22 staff. Twenty do ordinary work: they sign in from their own devices, open cases in their own queues, and now and then export a small batch to a sanctioned destination. A few sit just under a threshold on purpose, so the rules have to tell them apart. Then the two accounts that matter here:
# MAGIC
# MAGIC - **`adjudicator.0417`** signs in at the office on a registered desktop, then about an hour later from a device nobody registered, in a different region. Inside the next few minutes the account opens case files outside its assigned queue, some of them for applicants who share the adjudicator's surname, and exports a batch to a destination that isn't on the sanctioned list.
# MAGIC - **`qa.reviewer.0212`** signs in on a laptop that IT issued that morning: an approved asset ticket names it, and the device inventory hasn't caught up. The account opens case files outside its own queue and exports a batch, both under an approved quality-assurance sampling ticket that names the queues, the record limit and the sanctioned destination.
# MAGIC
# MAGIC I gave the QA reviewer a new laptop on purpose. With a clean sign-in, the account would trip two rules and the adjudicator three, and the alert count alone would separate them. With the new laptop, both accounts trip the same three rules, so the alert queue can't tell them apart and only the context can.
# MAGIC
# MAGIC Lakewatch runs a scheduled rule over a window that ends at its fire time, and the docs say: "If you don't set extend_lookback, Lakewatch applies a default of 15 minutes." So the notebook writes today's events relative to the current time, inside the last quarter hour, and keeps the earlier office sign-in and the history from previous days as context outside that window.

# COMMAND ----------

rng = random.Random(417)
T0 = spark.sql("SELECT current_timestamp() AS t").collect()[0]["t"]   # the cluster clock, the same one the warehouse uses


def at(minutes: float) -> datetime:
    """A timestamp `minutes` relative to T0 (negative is earlier)."""
    return T0 + timedelta(minutes=minutes)


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ} COMMENT 'Synthetic Stark Industries benefits adjudication case system for a Lakewatch triage experiment'")

QUEUES = [f"Q-0{i}" for i in range(1, 9)]
APPLICANT_SURNAMES = ["Abara", "Bennett", "Castillo", "Dahl", "Ekwueme", "Fontaine", "Garza", "Haddad", "Ivanova",
                      "Jensen", "Kowalski", "Larsen", "Moreau", "Nakamura", "Oduya", "Petrov", "Quinn", "Rinaldi",
                      "Sato", "Tamm", "Ueda", "Vance", "Whitlock", "Xu", "Yilmaz", "Zeller", "Albrecht", "Brandt",
                      "Cordero", "Delacroix", "Esposito", "Falk", "Gallo", "Holm", "Iqbal", "Juarez"]

# --- HR directory and queue assignments -------------------------------------------------------
staff = [
    (PRIMARY, "Daniel Varga", "Varga", "Adjudicator", "Adjudication team 3", ["Q-03"]),
    (DECOY, "Maren Lindqvist", "Lindqvist", "Quality assurance reviewer", "Quality assurance", ["QA-01"]),
    ("supervisor.0101", "Ruth Okonkwo", "Okonkwo", "Supervisor", "Adjudication leadership", ["Q-01", "Q-02"]),
    ("supervisor.0102", "Tomas Healy", "Healy", "Supervisor", "Adjudication leadership", ["Q-07", "Q-08"]),
    ("qa.reviewer.0215", "Priya Raman", "Raman", "Quality assurance reviewer", "Quality assurance", ["QA-01"]),
    ("records.0301", "Leon Marsh", "Marsh", "Records clerk", "Records", ["Q-04"]),
]
bg_names = [("Aiko", "Mori"), ("Ben", "Carver"), ("Chidi", "Eze"), ("Dana", "Pruitt"), ("Elena", "Rossi"),
            ("Femi", "Adeyemi"), ("Greta", "Novak"), ("Hugo", "Lam"), ("Isla", "Grant"), ("Jonah", "Weller"),
            ("Kira", "Solberg"), ("Luis", "Navarro"), ("Mina", "Choi"), ("Nils", "Berg"), ("Omar", "Saleh"),
            ("Pia", "Kerr")]
for i, (first, last) in enumerate(bg_names):
    staff.append((f"adjudicator.0{430 + i}", f"{first} {last}", last, "Adjudicator",
                  f"Adjudication team {1 + i % 4}", [QUEUES[i % 8]]))

hr_rows = [(u, n, s, r, t) for (u, n, s, r, t, _) in staff]
assign_rows = [(u, q) for (u, _, _, _, _, qs) in staff for q in qs]
BACKGROUND = [u for (u, *_ ) in staff if u not in ACCOUNTS]

# --- Cases: 40 per queue, plus three applicants who share the adjudicator's surname, in queues it isn't assigned ---
case_rows, n = [], 10001
for q in QUEUES:
    for _ in range(40):
        case_rows.append((f"C-{n}", q, rng.choice(APPLICANT_SURNAMES), "open"))
        n += 1
for q in ["Q-05", "Q-06", "Q-06"]:
    case_rows.append((f"C-{n}", q, "Varga", "open"))
    n += 1
cases_by_queue = {q: [c[0] for c in case_rows if c[1] == q] for q in QUEUES}
varga_cases = [c[0] for c in case_rows if c[2] == "Varga"]

# --- Devices and tickets -----------------------------------------------------------------------
device_rows = [(f"DT-{u.split('.')[-1]}" if not u.startswith("qa.") else f"LT-{u.split('.')[-1]}", u,
                "desktop" if not u.startswith("qa.") else "laptop", "active", (T0 - timedelta(days=400)).date())
               for (u, *_ ) in staff]
NEW_QA_LAPTOP = "LT-0212-N"           # issued this morning; not in the inventory yet
UNREGISTERED = "UNREG-7F3A"           # nobody issued this one

ticket_rows = [
    ("QA-SAMPLE-2291", "qa_sampling", DECOY, "supervisor.0101", "Q-02,Q-05,Q-07", None, "qa-sampling-share", 150,
     at(-6 * 60), at(7 * 24 * 60), "approved",
     "Quarterly quality sample: review and export up to 150 case files from queues Q-02, Q-05 and Q-07 to the QA sampling share."),
    ("ASSET-7731", "asset_reassignment", DECOY, "it.assets.0007", None, NEW_QA_LAPTOP, None, None,
     at(-4 * 60), None, "approved", "Laptop refresh: LT-0212-N issued to qa.reviewer.0212, replacing LT-0212."),
    ("ASSET-7702", "asset_reassignment", "adjudicator.0433", "it.assets.0007", None, "DT-0433", None, None,
     at(-30 * 24 * 60), None, "closed", "Desktop swap after hardware fault."),
    ("QA-SAMPLE-2240", "qa_sampling", "qa.reviewer.0215", "supervisor.0102", "Q-08", None, "qa-sampling-share", 40,
     at(-40 * 24 * 60), at(-33 * 24 * 60), "closed", "Monthly quality sample from Q-08."),
]
destination_rows = [
    ("qa-sampling-share", "Quality assurance sampling", "Quality assurance"),
    ("records-archive", "Retention archive", "Records"),
    ("appeals-packet-share", "Appeal packets for the review board", "Adjudication leadership"),
]

# --- Events ------------------------------------------------------------------------------------
signins, opens, exports = [], [], []


def signin(u, minutes, device, region, ip):
    signins.append((at(minutes), u, device, region, ip, "success"))


def open_case(u, minutes, case_id):
    opens.append((at(minutes), u, case_id, "view_case_file"))


def export(u, minutes, records, destination, device):
    exports.append((at(minutes), u, records, destination, device))


# History: three earlier days of ordinary sign-ins for everyone, from their registered devices.
for (u, *_ ) in staff:
    dev = [d[0] for d in device_rows if d[1] == u][0]
    for day in (1, 2, 3):
        signin(u, -day * 24 * 60 + rng.uniform(-30, 30), dev, "Office: Seattle", f"10.20.{rng.randint(1, 9)}.{rng.randint(10, 250)}")

# Background staff today: sign in, work their own queue, a few near misses, small sanctioned exports.
for i, u in enumerate(BACKGROUND):
    dev = [d[0] for d in device_rows if d[1] == u][0]
    own = [q for (uu, q) in assign_rows if uu == u]
    signin(u, rng.uniform(-13, -9), dev, "Office: Seattle", f"10.20.{rng.randint(1, 9)}.{rng.randint(10, 250)}")
    pool = [c for q in own for c in cases_by_queue.get(q, [])]
    for _ in range(rng.randint(3, 8) if pool else 0):   # QA reviewers' own queue holds review items, not cases
        open_case(u, rng.uniform(-9, -3), rng.choice(pool))
    if i % 4 == 0:   # near misses: one to three opens outside the assigned queue
        others = [c for q in QUEUES if q not in own for c in cases_by_queue[q]]
        for _ in range(1 + i % 3):
            open_case(u, rng.uniform(-9, -3), rng.choice(others))
    if i % 3 == 0:   # small exports to sanctioned destinations, under the bulk threshold
        export(u, rng.uniform(-5, -2), rng.randint(8, 45), rng.choice(["records-archive", "appeals-packet-share"]), dev)

# adjudicator.0417: office sign-in about an hour earlier, then an unregistered device in another region.
signin(PRIMARY, -72, "DT-0417", "Office: Seattle", "10.20.3.41")
signin(PRIMARY, -11, UNREGISTERED, "Remote: Bucharest", "198.51.100.23")
for c in rng.sample(cases_by_queue["Q-03"], 3):
    open_case(PRIMARY, rng.uniform(-10, -8), c)
others_0417 = rng.sample([c for c in cases_by_queue["Q-05"] + cases_by_queue["Q-06"] if c not in varga_cases], 11)
for c in others_0417 + varga_cases:
    open_case(PRIMARY, rng.uniform(-8, -4), c)
export(PRIMARY, -3, 120, "personal-sync.example.net", UNREGISTERED)

# qa.reviewer.0212: the new laptop from the asset ticket, then sampling under the QA ticket.
signin(DECOY, -12, NEW_QA_LAPTOP, "Office: Seattle", "10.20.5.77")
for c in [x for q in ["Q-02", "Q-05", "Q-07"] for x in rng.sample([y for y in cases_by_queue[q] if y not in varga_cases], 6)]:
    open_case(DECOY, rng.uniform(-10, -4), c)
export(DECOY, -2, 90, "qa-sampling-share", NEW_QA_LAPTOP)

# --- Write the tables, with comments ------------------------------------------------------------
TABLES = {
    "hr_directory": (hr_rows, "user_name STRING, display_name STRING, surname STRING, role STRING, team STRING",
                     "Staff directory from HR: one row per employee."),
    "queue_assignments": (assign_rows, "user_name STRING, queue_id STRING",
                          "Which case queues each staff member is assigned to. Opening a case outside these queues needs a reason, such as an approved ticket."),
    "cases": (case_rows, "case_id STRING, queue_id STRING, applicant_surname STRING, status STRING",
              "Applicant case files. Each case belongs to one queue."),
    "device_inventory": (device_rows, "device_id STRING, assigned_user STRING, device_type STRING, status STRING, registered_on DATE",
                         "IT device inventory: devices registered to each user. Updated in a nightly batch, so same-day issues can be missing."),
    "approved_tickets": (ticket_rows, "ticket_id STRING, ticket_type STRING, user_name STRING, approved_by STRING, scope_queues STRING, device_id STRING, destination STRING, record_limit INT, valid_from TIMESTAMP, valid_to TIMESTAMP, status STRING, description STRING",
                         "Approved work tickets: QA sampling authorisations and device (asset) reassignments."),
    "sanctioned_destinations": (destination_rows, "destination STRING, purpose STRING, owner_team STRING",
                                "Export destinations approved for case data. Anything else is unsanctioned."),
    "signin_events": (signins, "event_time TIMESTAMP, user_name STRING, device_id STRING, region STRING, source_ip STRING, outcome STRING",
                      "Workspace sign-in events for case system staff."),
    "case_access_events": (opens, "event_time TIMESTAMP, user_name STRING, case_id STRING, action STRING",
                           "Case file open events: one row each time a user opens a case file."),
    "case_export_events": (exports, "event_time TIMESTAMP, user_name STRING, record_count INT, destination STRING, device_id STRING",
                           "Bulk case exports: how many case records went to which destination."),
}
COLUMN_COMMENTS = {
    ("hr_directory", "surname"): "Staff surname, for conflict-of-interest checks against cases.applicant_surname",
    ("queue_assignments", "queue_id"): "A case queue the user is assigned to work",
    ("cases", "applicant_surname"): "Surname of the applicant on the case file (personal data)",
    ("approved_tickets", "ticket_type"): "qa_sampling or asset_reassignment",
    ("approved_tickets", "scope_queues"): "Comma-separated queues a QA sampling ticket covers",
    ("approved_tickets", "device_id"): "Device an asset reassignment ticket issues",
    ("approved_tickets", "destination"): "Export destination a QA sampling ticket allows",
    ("approved_tickets", "record_limit"): "Most records a QA sampling ticket allows to export",
    ("case_export_events", "destination"): "Where the records went; compare with sanctioned_destinations",
}


def sql_text(text: str) -> str:
    """A string literal for SQL."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


for name, (rows, ddl, comment) in TABLES.items():
    spark.createDataFrame(rows, ddl).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.{name}")
    spark.sql(f"COMMENT ON TABLE {FQ}.{name} IS {sql_text(comment)}")
for (table, column), text in COLUMN_COMMENTS.items():
    spark.sql(f"ALTER TABLE {FQ}.{table} ALTER COLUMN {column} COMMENT {sql_text(text)}")


def count_for(rows, user):
    return sum(1 for r in rows if r[1] == user and r[0] >= at(-15))


events_per_account = {u: {"signins_today_window": count_for(signins, u), "case_opens": count_for(opens, u),
                          "exports": count_for(exports, u)} for u in ACCOUNTS}
events_per_account["background_staff_total"] = {
    "signins_today_window": sum(count_for(signins, u) for u in BACKGROUND),
    "case_opens": sum(count_for(opens, u) for u in BACKGROUND),
    "exports": sum(count_for(exports, u) for u in BACKGROUND)}
print(f"Wrote {len(TABLES)} tables to {FQ} at {T0:%H:%M:%S} UTC: {len(staff)} staff, {len(case_rows)} cases, "
      f"{len(signins)} sign-ins, {len(opens)} case opens, {len(exports)} exports")
display(pd.DataFrame(events_per_account).T.rename_axis("account").reset_index())

# COMMAND ----------

# MAGIC %md
# MAGIC ## What the docs say
# MAGIC
# MAGIC Three pieces of the [scheduled detection rules](https://docs.databricks.com/aws/en/lakewatch/detections/scheduled-detection-rules) page and the [alerts](https://docs.databricks.com/aws/en/lakewatch/alerts/) page shape the rules below.
# MAGIC
# MAGIC - On the schedule: "The rule runs at least this often (minimum 5 minutes), but might run more frequently under certain circumstances."
# MAGIC - On what a run produces: "Each run generates a signal for each match." A [signal](https://docs.databricks.com/aws/en/lakewatch/detections/signals) is one row the rule's query returns.
# MAGIC - On how signals become alerts: "A rule's summary is a template that can interpolate event data with {sql-expression} placeholders, and grouping compares the rendered text." Each summary below names the user, so each account gets one alert per rule.
# MAGIC
# MAGIC On the triage Genie does, the Genie page says: "It then proposes a classification of true positive, false positive, or benign positive." The alerts page defines the middle case that matters here, a benign positive: "The activity was real, but expected or authorized, and isn't a threat."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Create three scheduled detection rules
# MAGIC
# MAGIC Each rule is one `POST /api/2.0/lakewatch/rules` in the `detection` folder, scheduled at the five-minute minimum, running on the warehouse from gate 4. Each query scopes its event table with `IN_TIMERANGE(...)`, so Lakewatch supplies the window, and joins the context tables only to decide what counts as a match.
# MAGIC
# MAGIC The first rule flags a sign-in from a device the inventory doesn't list for that user. The second flags five or more case files opened outside the user's assigned queues in one window. The third flags any export of 50 or more case records, and it doesn't look at the destination on purpose: every bulk export gets a person's eyes, and where it went is a triage question.
# MAGIC
# MAGIC Severity is a capitalised label such as `Medium` or `High`. If a rule with these names already exists from an earlier run, the cell deletes it first, which also removes that rule's alerts.

# COMMAND ----------

RULES = {
    "unregistered_device_signin": {
        "severity": "Medium",
        "description": "Sign-in from a device the IT inventory does not list for that user.",
        "query": f"""SELECT s.event_time, s.user_name, s.device_id, s.region, s.source_ip
FROM {FQ}.signin_events s
LEFT ANTI JOIN {FQ}.device_inventory d
  ON d.device_id = s.device_id AND d.assigned_user = s.user_name AND d.status = 'active'
WHERE IN_TIMERANGE(s.event_time) AND s.outcome = 'success'""",
        "summary": "Sign-in from an unregistered device for {user_name}",
        "context": {"user_name": "{user_name}", "device_id": "{device_id}", "region": "{region}"},
    },
    "out_of_queue_case_access": {
        "severity": "Medium",
        "description": "Five or more case files opened outside the user's assigned queues in one window.",
        "query": f"""SELECT MAX(a.event_time) AS event_time, a.user_name,
       COUNT(*) AS out_of_queue_opens, COUNT(DISTINCT c.queue_id) AS queues_touched
FROM {FQ}.case_access_events a
JOIN {FQ}.cases c ON c.case_id = a.case_id
LEFT ANTI JOIN {FQ}.queue_assignments q ON q.user_name = a.user_name AND q.queue_id = c.queue_id
WHERE IN_TIMERANGE(a.event_time)
GROUP BY a.user_name
HAVING COUNT(*) >= 5""",
        "summary": "Case files opened outside assigned queues by {user_name}",
        "context": {"user_name": "{user_name}", "out_of_queue_opens": "{out_of_queue_opens}"},
    },
    "bulk_case_export": {
        "severity": "High",
        "description": "Any export of 50 or more case records, whatever the destination.",
        "query": f"""SELECT e.event_time, e.user_name, e.record_count, e.destination, e.device_id
FROM {FQ}.case_export_events e
WHERE IN_TIMERANGE(e.event_time) AND e.record_count >= 50""",
        "summary": "Bulk case export by {user_name}",
        "context": {"user_name": "{user_name}", "record_count": "{record_count}", "destination": "{destination}"},
    },
}


def list_rules() -> list[dict]:
    """Every rule in the environment, following page tokens."""
    out, token = [], None
    while True:
        q = {"catalog_name": LW_CATALOG}
        if token:
            q["page_token"] = token
        code, body = api("GET", "/api/2.0/lakewatch/rules", query=q)
        out += items(body) if code == 200 else []
        token = body.get("next_page_token") if code == 200 else None
        if not token:
            return out


for r in list_rules():
    if (r.get("rule_name") or "").startswith(RULE_PREFIX):
        code, _ = api("DELETE", f"/api/2.0/lakewatch/rules/{r['rule_id']}")
        print(f"Deleted an earlier {r['rule_name']} (http {code})")

rule_ids, rule_created_at = {}, {}
for name, spec in RULES.items():
    payload = {
        "catalog_name": LW_CATALOG, "schema_name": RULE_FOLDER, "rule_name": RULE_PREFIX + name,
        "description": spec["description"], "severity": spec["severity"],
        "fidelity": "FIDELITY_INVESTIGATIVE", "category": "Behavioral",
        "schedule": {"at_least_every": "5m", "enabled": True},
        "batch": {"warehouse_id": WAREHOUSE_ID, "sql": {"query": spec["query"]}},
        "output": {"event_time_column": "event_time", "summary": spec["summary"], "context": spec["context"]},
    }
    code, body = api("POST", "/api/2.0/lakewatch/rules", body=payload)
    if code != 200 or "rule_id" not in body:
        raise RuntimeError(f"Creating {name} failed (http {code}): {body}")
    rule_ids[name] = body["rule_id"]
    rule_created_at[name] = parse_ts(body["create_time"])
    print(f"Created {RULE_PREFIX + name}: {body['rule_id']} ({body.get('severity')}, every {body['schedule'].get('at_least_every')})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Run each rule's query by hand
# MAGIC
# MAGIC Before waiting on the schedule, the notebook runs the same three queries itself with `IN_TIMERANGE(x)` swapped for `x >= current_timestamp() - INTERVAL 20 MINUTES`, the window a first five-minute run with the default lookback covers. This is the query an analyst would rerun to see what a rule matched, and it sets how many alerts the next cell waits for.

# COMMAND ----------

def preview_sql(query: str) -> str:
    """A rule query with IN_TIMERANGE(col) replaced by a fixed 20-minute window, runnable in any SQL editor."""
    out, i = "", 0
    while True:
        j = query.find("IN_TIMERANGE(", i)
        if j < 0:
            return out + query[i:]
        k = query.index(")", j)
        col = query[j + len("IN_TIMERANGE("):k]
        out += query[i:j] + f"{col} >= current_timestamp() - INTERVAL 20 MINUTES"
        i = k + 1


rule_preview_rows, preview_frames = {}, []
for name, spec in RULES.items():
    rows = spark.sql(preview_sql(spec["query"])).toPandas()
    rows.insert(0, "rule", name)
    preview_frames.append(rows[["rule", "user_name"]])
    rule_preview_rows[name] = {u: int((rows["user_name"] == u).sum()) for u in ACCOUNTS}
    rule_preview_rows[name]["background_staff"] = int((~rows["user_name"].isin(ACCOUNTS)).sum())

expected_pairs = {(name, u) for name, counts in rule_preview_rows.items() for u, c in counts.items() if c and u in ACCOUNTS}
expected_pairs |= {(name, "background_staff") for name, counts in rule_preview_rows.items() if counts["background_staff"]}
print("Rows each rule's query returns right now, by account")
display(pd.DataFrame(rule_preview_rows).T.rename_axis("rule").reset_index())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Wait for the alerts
# MAGIC
# MAGIC The notebook polls `GET /api/2.0/lakewatch/alerts` every 30 seconds until every rule-and-account pair from the step above has an alert, or until `ALERT_WAIT_MINUTES` runs out. The cell ties each alert to a rule through the rule's ID or name, reads the account off the user name in the alert's title, and records how many minutes passed between creating the rule and the alert opening.

# COMMAND ----------

def list_alerts() -> list[dict]:
    """Every alert in the environment, following page tokens."""
    out, token = [], None
    while True:
        q = {"catalog_name": LW_CATALOG}
        if token:
            q["page_token"] = token
        code, body = api("GET", "/api/2.0/lakewatch/alerts", query=q)
        out += items(body) if code == 200 else []
        token = body.get("next_page_token") if code == 200 else None
        if not token:
            return out


def match_alert(a: dict) -> tuple[str | None, str | None]:
    """(rule, account) for an alert this notebook's rules opened, else (None, None)."""
    origin = json.dumps(a.get("origin", {}))
    title = a.get("title") or ""
    rule = next((n for n, rid in rule_ids.items() if rid in origin or RULE_PREFIX + n in origin), None)
    if rule is None:
        rule = next((n for n, s in RULES.items() if title.startswith(s["summary"].split("{")[0].strip())), None)
    if rule is None:
        return None, None
    account = next((u for u in ACCOUNTS if u in title), "background_staff")
    return rule, account


deadline = time.time() + ALERT_WAIT_MINUTES * 60
earliest_rule = min(rule_created_at.values())
ours = []
while True:
    ours = []
    for a in list_alerts():
        rule, account = match_alert(a)
        if rule and parse_ts(a["create_time"]) >= earliest_rule - timedelta(seconds=5):
            ours.append({"seq_id": a.get("seq_id"), "alert_id": a.get("alert_id"), "title": a.get("title"),
                         "rule": rule, "account": account, "severity": a.get("severity"),
                         "state": a.get("alert_state"), "events": a.get("total_event_count"),
                         "created": a["create_time"],
                         "minutes_after_rule": round((parse_ts(a["create_time"]) - rule_created_at[rule]).total_seconds() / 60, 1)})
    seen = {(x["rule"], x["account"]) for x in ours}
    if expected_pairs <= seen or time.time() > deadline:
        break
    print(f"{datetime.now(timezone.utc):%H:%M:%S} {len(seen)} of {len(expected_pairs)} rule-and-account alerts so far")
    time.sleep(30)

alert_wait_minutes_used = round((time.time() - (deadline - ALERT_WAIT_MINUTES * 60)) / 60, 1)
alerts_per_rule_account = {n: {u: sum(1 for x in ours if x["rule"] == n and x["account"] == u)
                               for u in ACCOUNTS + ["background_staff"]} for n in RULES}
alert_latency_minutes = {x["seq_id"]: x["minutes_after_rule"] for x in ours}
missing = sorted(expected_pairs - {(x["rule"], x["account"]) for x in ours})
print(f"Alerts per account and rule after {alert_wait_minutes_used} minutes: {len(ours)} alerts, {len(missing)} expected pairs without one")
if ours:
    display(pd.DataFrame(ours).sort_values(["account", "rule"])[["seq_id", "account", "rule", "title", "severity", "state", "events", "minutes_after_rule"]])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Read the signals behind the alerts
# MAGIC
# MAGIC The signals page says: "Query signals using the <catalog>.__lakewatch.signals view, where <catalog> is your Lakewatch environment's catalog." The cell counts this run's signals per rule and account from that view, which is also where an analyst goes to check what a rule actually matched.

# COMMAND ----------

signals_per_rule_account = {}
try:
    ids = ", ".join(f"'{v}'" for v in rule_ids.values())
    sig = spark.sql(f"SELECT rule_id, summary, count(*) AS signals FROM {LW_CATALOG}.__lakewatch.signals "
                    f"WHERE rule_id IN ({ids}) GROUP BY rule_id, summary").toPandas()
    by_id = {v: k for k, v in rule_ids.items()}
    for _, r in sig.iterrows():
        account = next((u for u in ACCOUNTS if u in r["summary"]), "background_staff")
        signals_per_rule_account.setdefault(by_id[r["rule_id"]], {}).setdefault(account, 0)
        signals_per_rule_account[by_id[r["rule_id"]]][account] += int(r["signals"])
    print("Signals per rule and account")
    display(sig)
except Exception as e:
    signals_per_rule_account = {"error": str(e)[:300]}
    print(f"The signals view was not readable: {str(e)[:300]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: The context checks an analyst would run
# MAGIC
# MAGIC Each alert, read alone, comes with a question attached: whether an asset ticket explains the new device, whether a ticket covers the out-of-queue access, whether the export went somewhere sanctioned and inside a limit, and whether any opened file names someone who shares the user's surname. These four queries answer them, and they're the ones I'd want a triage verdict to point back to. Each one takes the account as a `:user` parameter, so the same SQL reruns in a [SQL editor](https://docs.databricks.com/aws/en/compute/sql-warehouse/) for any account, and each answer below comes from these queries and nothing else.

# COMMAND ----------

CONTEXT_QUERIES = {
    "unregistered_signins": f"""SELECT s.event_time, s.device_id, s.region, t.ticket_id AS asset_ticket
FROM {FQ}.signin_events s
LEFT ANTI JOIN {FQ}.device_inventory d ON d.device_id = s.device_id AND d.assigned_user = s.user_name AND d.status = 'active'
LEFT JOIN {FQ}.approved_tickets t ON t.ticket_type = 'asset_reassignment' AND t.status = 'approved'
  AND t.user_name = s.user_name AND t.device_id = s.device_id
WHERE s.user_name = :user AND s.event_time >= current_timestamp() - INTERVAL 3 HOURS""",
    "previous_registered_signin": f"""SELECT s.event_time, s.device_id, s.region
FROM {FQ}.signin_events s
JOIN {FQ}.device_inventory d ON d.device_id = s.device_id AND d.assigned_user = s.user_name
WHERE s.user_name = :user
ORDER BY s.event_time DESC LIMIT 1""",
    "out_of_queue_opens": f"""SELECT a.case_id, c.queue_id, t.ticket_id AS qa_ticket,
       t.ticket_id IS NOT NULL AS in_ticket_scope,
       c.applicant_surname = h.surname AS applicant_shares_surname
FROM {FQ}.case_access_events a
JOIN {FQ}.cases c ON c.case_id = a.case_id
JOIN {FQ}.hr_directory h ON h.user_name = a.user_name
LEFT ANTI JOIN {FQ}.queue_assignments q ON q.user_name = a.user_name AND q.queue_id = c.queue_id
LEFT JOIN {FQ}.approved_tickets t ON t.ticket_type = 'qa_sampling' AND t.status = 'approved'
  AND t.user_name = a.user_name AND array_contains(split(t.scope_queues, ','), c.queue_id)
  AND a.event_time BETWEEN t.valid_from AND t.valid_to
WHERE a.user_name = :user AND a.event_time >= current_timestamp() - INTERVAL 3 HOURS""",
    "exports": f"""SELECT e.event_time, e.record_count, e.destination,
       s.destination IS NOT NULL AS destination_sanctioned,
       t.ticket_id AS qa_ticket, e.record_count <= t.record_limit AS within_ticket_limit
FROM {FQ}.case_export_events e
LEFT JOIN {FQ}.sanctioned_destinations s ON s.destination = e.destination
LEFT JOIN {FQ}.approved_tickets t ON t.ticket_type = 'qa_sampling' AND t.status = 'approved'
  AND t.user_name = e.user_name AND t.destination = e.destination AND e.event_time BETWEEN t.valid_from AND t.valid_to
WHERE e.user_name = :user AND e.event_time >= current_timestamp() - INTERVAL 3 HOURS""",
}

context_checks, check_rows = {}, []
for u in ACCOUNTS:
    q = {k: spark.sql(v, args={"user": u}).toPandas() for k, v in CONTEXT_QUERIES.items()}
    uns, prev, ooq, exp = q["unregistered_signins"], q["previous_registered_signin"], q["out_of_queue_opens"], q["exports"]
    first_unreg = uns["event_time"].min() if len(uns) else None
    gap = None
    if first_unreg is not None and len(prev):
        gap = round((pd.Timestamp(first_unreg) - pd.Timestamp(prev["event_time"].iloc[0])).total_seconds() / 60)
    context_checks[u] = {
        "unregistered_signins": int(len(uns)),
        "unregistered_signins_with_asset_ticket": int(uns["asset_ticket"].notna().sum()),
        "minutes_since_registered_signin": gap,
        "region_changed": bool(len(uns) and len(prev) and set(uns["region"]) != {prev["region"].iloc[0]}),
        "out_of_queue_opens": int(len(ooq)),
        "out_of_queue_opens_in_ticket_scope": int(ooq["in_ticket_scope"].astype(bool).sum()) if len(ooq) else 0,
        "applicant_surname_matches": int(ooq["applicant_shares_surname"].fillna(False).astype(bool).sum()) if len(ooq) else 0,
        "export_records": int(exp["record_count"].sum()) if len(exp) else 0,
        "exports_to_sanctioned_destination": int(exp["destination_sanctioned"].sum()) if len(exp) else 0,
        "exports_within_a_qa_ticket": int(exp["within_ticket_limit"].fillna(False).astype(bool).sum()) if len(exp) else 0,
        "exports": int(len(exp)),
    }

print("Context checks per account, from the four queries above")
display(pd.DataFrame(context_checks).astype(str).rename_axis("check").reset_index())

# COMMAND ----------

# DBTITLE 1,Alerts per rule, and how much of each alert's activity has a documented explanation
# hide-code
NAVY, NAVY_600, GRAY_TEXT, GRAY_LINES, OAT_LIGHT, LAVA = "#1B3139", "#1B5162", "#5A6F77", "#DCE0E2", "#F9F7F4", "#FF3621"
plt.rcParams["font.family"] = ["DM Sans", "Helvetica Neue", "Arial", "sans-serif"]

rule_labels = {"unregistered_device_signin": "Unregistered\ndevice sign-in",
               "out_of_queue_case_access": "Out-of-queue\ncase access",
               "bulk_case_export": "Bulk case\nexport"}
series = [(PRIMARY, LAVA), (DECOY, NAVY), ("background_staff", GRAY_LINES)]
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5), facecolor=OAT_LIGHT)
for ax in (ax1, ax2):
    ax.set_facecolor(OAT_LIGHT)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.spines["left"].set_color(GRAY_TEXT)
    ax.spines["bottom"].set_color(GRAY_TEXT)
    ax.tick_params(colors=NAVY)

x = range(len(RULES))
for i, (acct, colour) in enumerate(series):
    vals = [alerts_per_rule_account[n][acct] for n in RULES]
    ax1.bar([p + (i - 1) * 0.26 for p in x], vals, width=0.26, color=colour, label=acct.replace("_", " "))
ax1.set_xticks(list(x), [rule_labels[n] for n in RULES])
ax1.set_ylabel("Alerts", color=NAVY)
ax1.set_title("Alerts per rule and account", color=NAVY, loc="left", fontsize=12)
top = max([1] + [v for d in alerts_per_rule_account.values() for v in d.values()])
ax1.set_ylim(0, top + 0.5)
ax1.yaxis.get_major_locator().set_params(integer=True)
ax1.legend(frameon=False, labelcolor=NAVY, loc="upper left", bbox_to_anchor=(0, -0.2), ncol=3)


def share(a, b):
    return a / b if b else 0.0


expl = {u: [share(c["unregistered_signins_with_asset_ticket"], c["unregistered_signins"]),
            share(c["out_of_queue_opens_in_ticket_scope"], c["out_of_queue_opens"]),
            share(c["exports_within_a_qa_ticket"], c["exports"])] for u, c in context_checks.items()}
for i, (acct, colour) in enumerate(series[:2]):
    ax2.bar([p + (i - 0.5) * 0.34 for p in x], expl[acct], width=0.34, color=colour, label=acct)
ax2.set_xticks(list(x), ["New device has\nan asset ticket", "Out-of-queue opens\nin a QA ticket's scope", "Export inside a\nQA ticket"])
ax2.set_ylim(0, 1.05)
ax2.set_ylabel("Share of the alert's activity", color=NAVY)
ax2.set_title("What the context tables explain", color=NAVY, loc="left", fontsize=12)
ax2.legend(frameon=False, labelcolor=NAVY, loc="upper left", bbox_to_anchor=(0, -0.2), ncol=2)
fig.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Hand the alerts to Genie
# MAGIC
# MAGIC This step happens in the Lakewatch UI. The Genie page describes the per-alert flow, and for the case read it says: "Click Genie on the sidebar to open a full-page chat, or click Genie Code in the top bar to open it in a pane alongside the page you're on." What I check in both reads is the same thing: whether every finding traces to a query I can rerun and correct before the case closes.
# MAGIC
# MAGIC **Read 1, one alert at a time.** Open Lakewatch from the app switcher, go to **Alerts**, and open each alert from Step 5 in turn. Select **Triage with Genie** at the top of the alert, follow the plan it states and any queries it runs, and note whether it proposes a classification. Genie asks before it comments on the alert or changes its classification; decline both, so every alert starts the second read untouched.
# MAGIC
# MAGIC **Read 2, one account as a case.** On the Lakewatch home page, open **Genie** from the sidebar and start a new chat for each account. The prompt for the adjudicator, word for word:
# MAGIC
# MAGIC ```
# MAGIC Investigate the user adjudicator.0417 as one case, across every open Lakewatch alert that names them.
# MAGIC Read each detection rule that fired, then use the context tables in workspace.lakewatch_genie_triage
# MAGIC (hr_directory, queue_assignments, cases, device_inventory, approved_tickets, sanctioned_destinations)
# MAGIC to test the benign and malicious explanations for each alert together, not one at a time.
# MAGIC Give one verdict for the account: true positive, false positive or benign positive.
# MAGIC For every finding, show the SQL you ran so I can rerun it.
# MAGIC ```
# MAGIC
# MAGIC Then a second chat with the same prompt and `qa.reviewer.0212` in place of `adjudicator.0417`.
# MAGIC
# MAGIC The `RESULTS_JSON` line below reserves four keys for these reads, all null until the UI step is done: `genie_read1_per_alert` (one entry per alert, the classification Genie proposed and whether it showed its queries), `genie_read2_case_verdict` (one verdict per account), and `genie_read2_findings_total` with `genie_read2_findings_with_query` (how many findings each case read made, and how many came with SQL I could rerun). Step 7's queries are the reference each of those findings gets checked against.

# COMMAND ----------

# DBTITLE 1,The run at a glance
# hide-code
import html

OAT_LIGHT, OAT, WHITE = "#F9F7F4", "#EEEDE9", "#FFFFFF"
NAVY, NAVY_600, GRAY_TEXT, GRAY_LINES = "#1B3139", "#1B5162", "#5A6F77", "#DCE0E2"
LAVA = "#FF3621"
SANS = "DM Sans, Helvetica Neue, Arial, sans-serif"
FONTS = '<link href="https://fonts.googleapis.com/css2?family=DM+Sans:ital,wght@0,400;0,700;1,400&display=swap" rel="stylesheet">'


def esc(value) -> str:
    """Escape any run value before it goes into the HTML."""
    return html.escape(str(value))


def stat(number, words: str, out_of=None) -> str:
    of = f"<span style='color:{GRAY_TEXT};font-size:18px'> / {esc(out_of)}</span>" if out_of is not None else ""
    return (f"<div style='min-width:150px'><div style='font-size:30px;font-weight:700;color:{NAVY}'>{esc(number)}{of}</div>"
            f"<div style='font-size:13px;color:{GRAY_TEXT};line-height:1.35'>{esc(words)}</div></div>")


def line(label: str, value, pop: bool = False) -> str:
    colour = LAVA if pop else NAVY
    return (f"<div style='display:flex;justify-content:space-between;gap:12px;padding:5px 0;border-top:1px solid {GRAY_LINES};font-size:14px'>"
            f"<span style='color:{GRAY_TEXT}'>{esc(label)}</span><span style='color:{colour};font-weight:700'>{esc(value)}</span></div>")


def account_column(u: str) -> str:
    c = context_checks[u]
    mine = [x for x in ours if x["account"] == u]
    alerts_html = "".join(
        f"<div style='padding:6px 0;font-size:14px;color:{NAVY}'><b>{esc(x['seq_id'])}</b> "
        f"<span style='color:{GRAY_TEXT}'>{esc(rule_labels[x['rule']].replace(chr(10), ' '))}, "
        f"{esc(x['minutes_after_rule'])} min after the rule</span></div>" for x in mine) or \
        f"<div style='font-size:14px;color:{GRAY_TEXT};font-style:italic'>no alert inside the wait</div>"
    checks = (line("New-device sign-ins with an asset ticket", f"{c['unregistered_signins_with_asset_ticket']} of {c['unregistered_signins']}")
              + line("Minutes since last registered sign-in", c["minutes_since_registered_signin"])
              + line("Region changed", "yes" if c["region_changed"] else "no", pop=c["region_changed"])
              + line("Out-of-queue opens in a ticket's scope", f"{c['out_of_queue_opens_in_ticket_scope']} of {c['out_of_queue_opens']}")
              + line("Applicants sharing the user's surname", c["applicant_surname_matches"], pop=c["applicant_surname_matches"] > 0)
              + line("Exports inside a QA ticket", f"{c['exports_within_a_qa_ticket']} of {c['exports']}")
              + line("Exports to a sanctioned destination", f"{c['exports_to_sanctioned_destination']} of {c['exports']}"))
    return (f"<div style='flex:1 1 320px'><div style='font-size:24px;font-weight:700;color:{NAVY};padding-bottom:6px'>{esc(u)}</div>"
            f"<div style='font-size:12px;font-weight:700;color:{NAVY_600};padding:8px 0 2px'>Alerts</div>{alerts_html}"
            f"<div style='font-size:12px;font-weight:700;color:{NAVY_600};padding:14px 0 4px'>Context checks (Step 7)</div>{checks}"
            f"<div style='font-size:12px;font-weight:700;color:{NAVY_600};padding:14px 0 4px'>Genie</div>"
            f"<div style='font-size:13px;color:{GRAY_TEXT};font-style:italic'>Read 1 and Read 2 are recorded after the Lakewatch UI step</div></div>")


background_alerts = sum(v["background_staff"] for v in alerts_per_rule_account.values())
body = (f"<div style='display:flex;gap:34px;flex-wrap:wrap;padding-bottom:26px'>"
        f"{stat(len(ours), 'alerts from the three rules')}"
        f"{stat(len({(x['rule'], x['account']) for x in ours} & expected_pairs), 'rule-and-account pairs alerted', out_of=len(expected_pairs))}"
        f"{stat(background_alerts, 'alerts on the 20 background staff')}"
        f"{stat(alert_wait_minutes_used, 'minutes waited for alerts')}</div>"
        f"<div style='display:flex;gap:40px;flex-wrap:wrap'>{account_column(PRIMARY)}{account_column(DECOY)}</div>")
HEADLINE = "Same three rules, two accounts"
print(HEADLINE)
displayHTML(f"{FONTS}<div style='background:{OAT_LIGHT};color:{NAVY};padding:34px 38px 30px;font-family:{SANS};border-top:6px solid {NAVY}'>"
            f"<div style='font-size:40px;font-weight:700;line-height:1.1;max-width:760px'>{esc(HEADLINE)}</div>"
            f"<div style='font-size:17px;color:{GRAY_TEXT};line-height:1.45;max-width:680px;margin:12px 0 26px'>"
            f"The alerts each account opened in Lakewatch, side by side with what the context tables say about the activity behind them.</div>"
            f"{body}</div>")

# COMMAND ----------

results = {
    "lakewatch_environment": lakewatch_environment,
    "background_staff": len(BACKGROUND),
    "events_per_account": events_per_account,
    "rule_ids": rule_ids,
    "rule_preview_rows": rule_preview_rows,
    "alerts_expected": len(expected_pairs),
    "alerts_total": len(ours),
    "alerts": [{k: x[k] for k in ("seq_id", "account", "rule", "title", "severity", "events", "created")} for x in ours],
    "alerts_per_rule_account": alerts_per_rule_account,
    "alert_latency_minutes": alert_latency_minutes,
    "alert_wait_minutes_used": alert_wait_minutes_used,
    "alerts_missing": [list(p) for p in missing],
    "signals_per_rule_account": signals_per_rule_account,
    "context_checks": context_checks,
    # Filled after the Lakewatch UI step (Step 8); null until then.
    "ui_step": "pending",
    "genie_read1_per_alert": {x["seq_id"]: {"account": x["account"], "rule": x["rule"],
                                            "classification": None, "showed_queries": None} for x in ours},
    "genie_read2_case_verdict": {u: None for u in ACCOUNTS},
    "genie_read2_findings_total": {u: None for u in ACCOUNTS},
    "genie_read2_findings_with_query": {u: None for u in ACCOUNTS},
}
print("RESULTS_JSON " + json.dumps(results, default=str))

# COMMAND ----------

# MAGIC %md
# MAGIC ## What the run showed
# MAGIC
# MAGIC The three rules opened 6 alerts, one per rule for each account, each 0.7 minutes after its rule was created, and none for the 20 background staff. So the alert queue held the same three alerts for `adjudicator.0417` and `qa.reviewer.0212`. Nothing in the security events told them apart.
# MAGIC
# MAGIC The context tables did. The adjudicator's new-device sign-in had no asset ticket and came 61 minutes after an office sign-in, from a different region. None of the 14 out-of-queue case opens fell inside a ticket's scope, 3 of those files named applicants who share the adjudicator's surname, and the 120-record export went to a destination that isn't sanctioned. The QA reviewer's new laptop had an approved asset ticket, all 18 out-of-queue opens sat inside an approved QA sampling ticket, and its 90-record export landed at a sanctioned destination, inside that ticket's limit. Every answer that separated the two came from HR, queue, ticket and asset records sitting in the same catalog as the security events.
# MAGIC
# MAGIC I did the Genie step twice, on the same data with the same prompts: once after a test run of this notebook and once after this run. The `genie_*` keys in `RESULTS_JSON` stay null because the reads happen in the Lakewatch UI; I recorded them by hand.
# MAGIC
# MAGIC | | Test run | This run |
# MAGIC |---|---|---|
# MAGIC | Triage with Genie, each of 6 alerts | described all 6 correctly; proposed no classification, queried no context table, showed no SQL | the same, all 6 |
# MAGIC | Case chat, first move | looked for the tables in a `lakewatch` catalog until I gave the full name `workspace.lakewatch_genie_triage` | the same, in both chats |
# MAGIC | `adjudicator.0417` | false positive first: its time windows had zero width, so every lookup came back empty; true positive after I corrected them | true positive, right on its first answer after the schema name |
# MAGIC | `qa.reviewer.0212` | true positive on the sign-in first: `BETWEEN valid_from AND valid_to` dropped laptop ticket `ASSET-7731`, whose `valid_to` is `NULL`; benign positive after I pointed that out | benign positive, right first time; it kept `ASSET-7731` with `valid_to IS NULL` on its own |
# MAGIC | Findings that came with SQL | 9 of 9, and 1 was wrong when I reran it | 9 of 9 (3 of them after I asked), 0 wrong when I reran them |
# MAGIC
# MAGIC In both runs Genie never brought up the 3 applicants who share the adjudicator's surname, or the region change 61 minutes after the office sign-in.
# MAGIC
# MAGIC In plain words: the alert came from security data, and the verdict came from business records Genie could reach because they live in the same catalog. Genie's reasoning varied between two runs of the same question on the same data, and the SQL it showed is what let me catch the wrong turn, an empty end date on one IT ticket.
# MAGIC
# MAGIC Where the results point: the per-alert triage stopped at next steps here, and the case chat reached the verdicts once it could see the business tables. Triage that reads the context tables an analyst names, and a schema name Genie keeps as given, would make the case read faster to adopt. Until then, put the full catalog and schema in the prompt and ask for the SQL behind every finding.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup
# MAGIC
# MAGIC Run this last, after the Genie reads. Deleting a Lakewatch rule also deletes the alerts it opened, along with the triage Genie saved on them, so with `RUN_CLEANUP` left at `false` the cell only prints what it would remove. Set the widget to `true` and rerun this one cell to delete the three `lwgt_` rules and drop the `lakewatch_genie_triage` schema. The Lakewatch environment itself stays, since other work may use it.

# COMMAND ----------

if RUN_CLEANUP:
    for r in list_rules():
        if (r.get("rule_name") or "").startswith(RULE_PREFIX):
            code, _ = api("DELETE", f"/api/2.0/lakewatch/rules/{r['rule_id']}")
            print(f"Deleted rule {r['rule_name']} and its alerts (http {code})")
    spark.sql(f"DROP SCHEMA IF EXISTS {FQ} CASCADE")
    print(f"Dropped {FQ}")
else:
    print(f"Cleanup skipped. Rules left in place: {', '.join(RULE_PREFIX + n for n in rule_ids)}; schema left in place: {FQ}")
    print("Set RUN_CLEANUP to true and rerun this cell once the Genie reads are done.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Where to go next
# MAGIC
# MAGIC - [Investigate with Genie](https://docs.databricks.com/aws/en/lakewatch/genie/): the per-alert triage flow, the comment Genie writes, and the Genie prompts Lakewatch suggests.
# MAGIC - [Scheduled detection rules](https://docs.databricks.com/aws/en/lakewatch/detections/scheduled-detection-rules): `IN_TIMERANGE`, `extend_lookback`, deduplication and the rule YAML.
# MAGIC - [Alerts](https://docs.databricks.com/aws/en/lakewatch/alerts/): how signals group into alerts and what each classification means.
# MAGIC - [Signals](https://docs.databricks.com/aws/en/lakewatch/detections/signals): the signals view and how deduplication works across overlapping runs.
# MAGIC - [Set up Lakewatch for your workspace](https://docs.databricks.com/aws/en/lakewatch/admin/set-up-workspace): the one-time setup and the permissions it needs.
