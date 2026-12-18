# IFRC ontology PoC on Microsoft Fabric (Fabric IQ)

A proof of concept showing what a Fabric IQ **ontology** adds on top of a lakehouse and a semantic
model. All names and numbers are fictional: *Northbridge Bank* files the IFRC **Category B
counterparty return** and must explain, for any counterparty, which IFRC category it is reported
under and why.

| Question | Expected answer |
|---|---|
| **Q1** Counterparty 4471 is classified internally as Type 3. What IFRC category do we report it under? | **B1 Non-bank lender**, via approved mapping **MAP-03** (exactMatch), parent Category B |
| **Q2** Counterparty 8802 could map to two IFRC categories. Which applies and what determines that? | **B5 Platform lender**, via **MAP-08-B5**, because its `licence = platform`. The alternative MAP-08-B1 applies only to `licence = lending` (see 8803 Aspen Lending → B1) |

The semantic model answers *how much* (Total Exposure = 215); the ontology answers *what and why*
(which mapping, which condition, which rule). The data agent combines both.

This repository contains the PoC's Fabric items, one folder per item, plus a deploy notebook,
`deploy_ifrc.ipynb`. Everything runs inside Fabric: import that one notebook into a workspace, run it,
and it builds the rest.

## Contents

| Folder | Fabric item | Purpose |
|---|---|---|
| `deploy_ifrc.ipynb` | Notebook (Python) | **Deploy.** Creates the lakehouse, imports the notebooks from this repo and runs `nb_ifrc_00_setup` |
| `lh_ifrc.Lakehouse` | Lakehouse (schemas enabled) | `vocab` schema (meaning) and `gold` schema (numbers). Git holds only the item; the tables are built by the notebooks |
| `nb_ifrc_00_setup.Notebook` | Notebook | **Entry point.** Runs 01 → 07 in order, optionally after a reset |
| `nb_ifrc_01_vocabulary.Notebook` | Notebook | Writes `vocab`: vocabularies, internal types, IFRC categories, mappings |
| `nb_ifrc_02_gold_star.Notebook` | Notebook | Writes `gold`: the return as a star; category and mapping dims derived from `vocab` |
| `nb_ifrc_03_validate.Notebook` | Notebook | Checks every return line is explained by one approved, condition-matching mapping; conformed keys; total 215 |
| `nb_ifrc_04_semantic_model.Notebook` | Notebook | Generates TMDL from the live `gold` tables, creates/updates `sm_ifrc`, refreshes it and tests DAX |
| `nb_ifrc_05_ontology.Notebook` | Notebook | Generates and creates/updates `on_ifrc` (entities, relationships, bindings, 7 business rules) |
| `nb_ifrc_07_data_agents.Notebook` | Notebook | Creates/updates and publishes `da_ifrc` |
| `nb_ifrc_08_publish_vocab.Notebook` | Notebook | Publishes vocabulary changes made in the vocab app |
| `sm_ifrc.SemanticModel` | Semantic model | Direct Lake over `gold`; measures in a separate `_Measures` table |
| `on_ifrc.Ontology` | Ontology | Binds `vocab` + `gold`; entities, relationships and rules as TMDL |
| `da_ifrc.DataAgent` | Data agent | Sources: `on_ifrc` + `sm_ifrc` |
| `ifrc-vocab-app.AppBackend` | Fabric App (Rayfin) | Vocabulary steward UI: view, edit and publish mappings (built packages only) |

```
lh_ifrc
├── vocab   vocabulary, internal_type, ifrc_category, mapping, publish_log   ← nb 01 / nb 08
└── gold    fact_return_line, dim_counterparty, dim_ifrc_category,
            dim_mapping, dim_submission, dim_date                            ← nb 02

sm_ifrc   Direct Lake model over gold          "how much?"            ← nb 04
on_ifrc   ontology over vocab + gold           "what and why?" graph  ← nb 05
da_ifrc   data agent over on_ifrc + sm_ifrc    natural-language Q&A   ← nb 07
```

The two schemas share conformed keys (`category_key`, `mapping_key`, `internal_type_id`). The
semantic model only sees `gold`; the ontology binds both and turns those keys into relationships
(`ReturnLine -reportedUnder-> IfrcCategory`, `ReturnLine -basedOn-> Mapping -mapsFrom-> InternalType`),
so the *reason* for a number is navigable. The category hierarchy (`parent_category_key`) stays in
the data only: ontologies can't yet bind a self-relationship to data.

## Prerequisites

- A Fabric capacity (F2 or larger) that is **running**, and a workspace on it where you are Admin or Member.
- Tenant settings enabled: Fabric IQ **ontology** (preview) and **data agents** (Copilot and Azure OpenAI).

## Set up in your own workspace

### 1. Run the deploy notebook

1. Download [`deploy_ifrc.ipynb`](deploy_ifrc.ipynb) (open it on GitHub and select **Download raw file**).
2. In your workspace, select **Import → Notebook → From this computer** and upload it.
3. Open `deploy_ifrc` and select **Run all**. No lakehouse needs to be attached.

The notebook:

- creates the lakehouse `lh_ifrc` with schemas enabled (or reuses it) and waits for its SQL endpoint;
- downloads this repository from GitHub and creates or updates the eight `nb_ifrc_*` notebooks,
  each attached to that lakehouse;
- runs `nb_ifrc_00_setup` and waits for it to finish (about 10–15 minutes). That builds the `vocab`
  and `gold` tables, the semantic model `sm_ifrc`, the ontology `on_ifrc` and the data agent `da_ifrc`.

Its parameters cell sets the source repository and branch (`REPO`, `BRANCH`), `LAKEHOUSE_NAME`,
`OVERWRITE_NOTEBOOKS`, `RUN_SETUP` and `RESET`, which is passed to `nb_ifrc_00_setup`. You can
follow progress in the **Monitor** hub. Rerunning the deploy notebook is safe: it updates the
notebooks to the latest version in the repo and reruns setup.

To rerun the build later, run `deploy_ifrc` again or open `nb_ifrc_00_setup` and select **Run all**. Its `reset` parameter (`RESET` in the deploy notebook) controls what is rebuilt:

| `reset` | Effect |
|---|---|
| `none` (default) | Reruns every step. All steps are create-or-update, so this is always safe. |
| `data` | First drops every table in `vocab` and `gold`, then reloads the seed vocabulary. **Discards vocabulary changes published from the app.** |
| `all` | `data`, plus deletes `da_ifrc`, `on_ifrc` and `sm_ifrc` so they are recreated from scratch. |

Any single step can also be rerun on its own.

<details>
<summary>Manual setup (without the deploy notebook)</summary>

#### 1. Download this repository

**Code → Download ZIP** on GitHub (or `git clone https://github.com/modamin/ifrc-fabric-poc.git`)
and extract it.

#### 2. Create the lakehouse

In your workspace, select **New item → Lakehouse**, name it **`lh_ifrc`** and tick
**Lakehouse schemas**. Schemas are required: the notebooks write to the `vocab` and `gold` schemas
(they create them; no tables need to exist).

#### 3. Import the notebooks

Each `nb_ifrc_*.Notebook` folder holds one Fabric notebook as `notebook-content.py`. Fabric names an
imported notebook after its file, and `nb_ifrc_00_setup` runs the others **by name**, so first copy
each file out under its folder's name:

| From | To |
|---|---|
| `nb_ifrc_00_setup.Notebook/notebook-content.py` | `nb_ifrc_00_setup.py` |
| `nb_ifrc_01_vocabulary.Notebook/notebook-content.py` | `nb_ifrc_01_vocabulary.py` |
| … one per `nb_ifrc_*.Notebook` folder (8 in total) | … |

In PowerShell, from the extracted folder:

```powershell
New-Item -ItemType Directory import -Force | Out-Null
Get-ChildItem -Directory nb_ifrc_*.Notebook | ForEach-Object {
  Copy-Item "$($_.FullName)\notebook-content.py" "import\$($_.Name -replace '\.Notebook$','').py" }
```

or in bash:

```bash
mkdir -p import && for d in nb_ifrc_*.Notebook; do cp "$d/notebook-content.py" "import/${d%.Notebook}.py"; done
```

Then in the workspace select **Import → Notebook → From this computer** and upload all eight `.py`
files from `import/`.

#### 4. Attach the lakehouse to every notebook

The notebooks were exported with the original workspace's lakehouse attached. Open each of the eight
notebooks and, in the **Explorer** pane, remove the missing lakehouse and add **`lh_ifrc`**
(*Add data items → Existing lakehouse*) so it is the default lakehouse. The notebooks find the
lakehouse, workspace and SQL endpoint from this default, so no IDs need editing.

#### 5. Run the setup notebook

Open **`nb_ifrc_00_setup`** and select **Run all**. It runs 01 → 02 → 03 → 04 → 05 → 07
(about 10–15 minutes on an F8) and creates the semantic model `sm_ifrc`, the ontology `on_ifrc` and
the data agent `da_ifrc`. You don't import those three items; the notebooks build them.

</details>

### 2. Initialise the ontology graph

Open `on_ifrc` and select **Manage graph** once (first build, and after `reset=all`). Until then,
graph refreshes end as *Cancelled*. Later refreshes from notebook 08 work without this step.

### 3. Ask the data agent

Open `da_ifrc` and ask, for example:

- *Counterparty 4471 is classified internally as Type 3. What IFRC category do we report it under?*
- *Counterparty 8802 could map to two IFRC categories. Which applies and why?*
- *What is the total exposure by IFRC category?*

### 4. Pause the capacity

Pause the capacity when you are done.

## The vocab steward app (optional)

`ifrc-vocab-app` shows the vocabulary currently published in `lh_ifrc`. A steward can add, edit and
remove mappings (and propose new ones), then select **Publish**. Publishing starts
`nb_ifrc_08_publish_vocab`, which:

1. validates the payload (approved mappings only, every reference resolves);
2. overwrites `vocab.internal_type`, `vocab.ifrc_category` and `vocab.mapping`, keeping existing keys stable;
3. re-derives the gold dimensions and reclassifies every return line;
4. appends an audit row to `vocab.publish_log`;
5. refreshes `sm_ifrc` and the `on_ifrc` graph, so the agent answers with the new mappings.

Running notebook 08 by hand does nothing ("Nothing to publish"); it needs the app's payload.

> **Limitation:** the app folder contains only built packages (`frontend/static-app.zip`,
> `functions/functions-app.zip`), and they reference the **original** workspace: the publish
> function has its workspace, lakehouse and notebook 08 IDs compiled in, and the
> `publishedvocab` connector (`rayfin.yml`, `connectors/`) points at the original lakehouse SQL
> endpoint. Synced into another workspace, the app loads but reads and publishes to the original
> one. To use it elsewhere, redeploy it from its Rayfin source project with those IDs updated.
> The rest of the PoC does not depend on the app.

## Business rules

Notebook 05 saves seven natural-language rules on the ontology (`on_ifrc.Ontology/rules/`), linked
to the entities, properties and relationships they depend on. The agent reads them; Fabric doesn't
execute them. The data says *what* maps where; the rules say *how to read it*.

| Rule | Category | Supports |
|---|---|---|
| ApprovedMappingsOnly | governance | Only approved mappings justify a category (Q1, Q2) |
| ExactMatchApplies | classification | exactMatch applies to every counterparty of the type (Q1) |
| NarrowMatchCondition | classification | narrowMatch applies only when `condition_field` = `condition_value` (Q2) |
| SingleApplicableMapping | guardrail | Zero or several applicable mappings means unresolved, so don't report |
| ReportableCategoriesOnly | reporting | Report under B1, B2 or B5, never the CAT_B grouping |
| LineMatchesItsMapping | reporting | A line's category must equal its mapping's target |
| ExposureInCadMillions | reporting | Units, and how category totals are summed |

## Seed data

| line | counterparty | internal type | licence | mapping | category | exposure |
|---|---|---|---|---|---|---|
| L-001 | 4471 Maple Leasing | T3 | leasing | MAP-03 | B1 | 70 |
| L-002 | 5120 Maple Credit | T3 | credit | MAP-03 | B1 | 30 |
| L-003 | 6230 Cedar Credit Fund | T4 | fund | MAP-04 | B2 | 50 |
| L-004 | 8802 Birch Platform | T8 | platform | MAP-08-B5 | B5 | 40 |
| L-005 | 8803 Aspen Lending | T8 | lending | MAP-08-B1 | B1 | 25 |

Totals: B1 125, B2 50, B5 40, Category B 215 (CAD millions).

## How the items relate to the notebooks

- `sm_ifrc`, `on_ifrc` and `da_ifrc` are generated by notebooks 04, 05 and 07. The folders
  `sm_ifrc.SemanticModel`, `on_ifrc.Ontology` and `da_ifrc.DataAgent` are for reference (TMDL/JSON of
  the generated definitions); change the notebooks, not those files.
- Lakehouse tables are not stored here; rerun `nb_ifrc_00_setup` to rebuild them.
- The folders use the Fabric Git integration format, so a workspace connected to Git can also sync
  this repository directly; manual setup step 4 (attach the lakehouse) still applies.
## Troubleshooting

| Symptom | Fix |
|---|---|
| A notebook fails reading `vocab.*` / `gold.*`, or writes to the wrong lakehouse | Rerun `deploy_ifrc` (it re-attaches every notebook to `lh_ifrc`), or set `lh_ifrc` as the notebook's default lakehouse by hand |
| `deploy_ifrc` stops with *exists without schemas* | A lakehouse named `lh_ifrc` was created without schemas. Delete it, or set `LAKEHOUSE_NAME` to a new name |
| `deploy_ifrc` fails while running setup | Open `nb_ifrc_00_setup` from the **Monitor** hub to see which step failed; fix and run `deploy_ifrc` (or `nb_ifrc_00_setup`) again |
| Graph refresh ends *Cancelled* | Open `on_ifrc` → **Manage graph** once (step 2) |
| Setup fails in a child notebook | Open that notebook's run from the setup output or the Monitor hub to see the failing cell |
| Ontology or data agent missing from the *New item* menu | Enable the Fabric IQ ontology and data agent tenant settings |
| Jobs never start / capacity errors | Resume the capacity |
| Agent answers with old mappings after a publish | Check the notebook 08 run completed; the graph refresh runs at its end |

