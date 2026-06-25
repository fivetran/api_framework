# Fivetran Activations Environment Migration Tool

A premium, AI-assisted workspace migration framework designed to seamlessly move Fivetran Activations configurations (Sources, Destinations, Datasets, and Syncs) across environments (e.g., from Sandbox/Dev to Production/Services) using a hybrid **MCP (Model Context Protocol)** and **Python REST API** fallback architecture.

---

## Overview

Managing configurations in Fivetran Activations across workspaces manually can be error-prone and time-consuming. This migration tool enables seamless environment promotions by reading existing source configurations, matching target dependencies, and deploying objects in a structured, dependency-aware logical order.

### Key capabilities
* **Dynamic Credentials Auto-Extraction**: Automatically extracts credentials and API URLs directly from your IDE's Model Context Protocol (MCP) config file (`~/.gemini/config/mcp_config.json`), requiring zero manual token entry or hardcoded keys.
* **Hybrid Dual-Engine execution**: Prioritizes execution via local Activations MCP server tools, automatically falling back to robust, direct REST API calls using Python if needed.
* **Dependency-Aware Deployment Pipeline**: Ensures objects are created in logical order: Sources and Destinations first, followed by Datasets (Source Models), and finally Syncs.
* **Smart Mapping & Matching**: Automatically matches target connection IDs by matching names/types, or through user-defined `--source-map`, `--destination-map`, and `--dataset-map` CLI dictionaries.
* **Google Sheets Column Auto-Generation**: Seamlessly maps destination fields while preserving critical parameters like `"generate_field": true` so that columns are auto-created in destination sheets.

---

## How it operates

The tool utilizes a 3-step state machine to transition configurations between environments:

```mermaid
graph TD
    A[Read credentials from mcp_config.json] --> B[Review & Analyze Source Workspace]
    B --> C[Resolve Dependencies & Apply Mapping Overrides]
    C --> D[Logical-Order Target Workspace Deployments]
    D --> E[Validate & Generate migration_result.json]
```

### 1. Credentials extraction & connection
The script reads `~/.gemini/config/mcp_config.json` and parses:
* Source Token: `MCP_FIVETRAN_ACTIVATIONS_BEARER_AUTH`
* Target Token: `MCP_FIVETRAN_ACTIVATIONS_BEARER_AUTH_TEST`

### 2. Workspace dependency resolution
Before creating a Sync in the target workspace, the tool resolves:
* **Dataset Dependencies**: Detects the source Dataset ID, matches it against a mapped/pre-existing dataset, or deploys the SQL definition in the target workspace.
* **Source/Destination Connections**: Ensures target connection IDs are mapped. If omitted, it automatically scans the target workspace for a connection with the exact same name and connection type.
* **Field Auto-Generation**: Keeps `generate_field` parameters in the mapping payload to automatically generate columns in files/sheets upon sync execution.

---

## Software & Environments

### Requirements
* **Operating System**: MacOS / Linux / Windows
* **Runtime**: Python 3.8+
* **Dependencies**: `requests`
* **Configuration**: Valid MCP server registration in `~/.gemini/config/mcp_config.json` under the `"activations"` block:

```json
"activations": {
  "command": "/opt/homebrew/bin/node",
  "args": ["/opt/homebrew/bin/npx", "mcp-remote@latest", "..."],
  "env": {
    "MCP_FIVETRAN_ACTIVATIONS_BEARER_AUTH": "secret-token:SOURCE_WORKSPACE_TOKEN",
    "MCP_FIVETRAN_ACTIVATIONS_BEARER_AUTH_TEST": "secret-token:TARGET_WORKSPACE_TOKEN"
  }
}
```

---

## AI-Assisted development workflows

This tool is built to be controlled via AI Agents (such as Antigravity). By leveraging this workflow, you can promote complex configurations purely through conversational prompts.

### AI Prompts & Commands

Here are the exact prompts you can use to direct the AI during environment promotion:

#### Phase 1: Review source environment
Tell the AI to read your source environment configurations.

> **User prompt**:
> *"Review the activations objects in source workspace 65881 and save a review snapshot into reports/source_65881_review.json."*

The AI will translate this request and run:
```bash
python3 skills/activations-environment-migration/scripts/activations_environment_migration.py review \
  --source-workspace 65881 \
  --output reports/source_65881_review.json
```

#### Phase 2: Map & promote objects
Once you select which syncs and datasets you want to migrate, direct the AI to map and deploy them.

> **User prompt**:
> *"Migrate sync 3558958 from source workspace 65881 to target workspace 77555. Use dataset 139176 in the target workspace instead of creating a new one. The target Snowflake connection ID is 2319022, the target Google Sheets connection ID is 2319021. Override the sync name to be fvv_migrate_test."*

The AI will map the dependency IDs, automatically locate credentials from your MCP config, and run:
```bash
python3 skills/activations-environment-migration/scripts/activations_environment_migration.py migrate \
  --source-workspace 65881 \
  --target-workspace 77555 \
  --sync-id 3454333 \
  --source-map '{"2304143": 2319022}' \
  --destination-map '{"2304148": 2319021}' \
  --dataset-map '{"131000": 139176}' \
  --sync-label "fvv_migrate_test" \
  --output reports/migration_result.json
```

> [!TIP]
> **Pre-Existing datasets**: If you provide a pre-existing target dataset mapping (`--dataset-map '{"source_ds_id": target_ds_id}'`), the script will skip creating a new dataset in the target workspace and link the sync directly to the existing dataset.

---

## CLI command reference

### `review` command
Analyzes a source workspace and generates a JSON snapshot containing summaries of all sources, destinations, datasets, and syncs.

```bash
python3 skills/activations-environment-migration/scripts/activations_environment_migration.py review \
  --source-workspace <SOURCE_WORKSPACE_ID> \
  --output <OUTPUT_JSON_PATH>
```

### `migrate` command
Performs the migration, resolving target dependencies and deploying the objects.

```bash
python3 skills/activations-environment-migration/scripts/activations_environment_migration.py migrate \
  --source-workspace <SOURCE_WORKSPACE_ID> \
  --target-workspace <TARGET_WORKSPACE_ID> \
  --sync-id <SYNC_ID> \
  --source-map '<SOURCE_MAP_JSON>' \
  --destination-map '<DESTINATION_MAP_JSON>' \
  --dataset-map '<DATASET_MAP_JSON>' \
  --sync-label "<OPTIONAL_LABEL_OVERRIDE>" \
  --output <OUTPUT_RESULT_PATH>
```

#### CLI parameters:
* `--source-workspace`: ID of the source activations environment.
* `--target-workspace`: ID of the target activations environment.
* `--sync-id`: The specific Sync ID(s) to promote. Can be specified multiple times.
* `--source-map`: A JSON string mapping connection IDs: `'{"source_conn_id": target_conn_id}'`.
* `--destination-map`: A JSON string mapping destination IDs: `'{"source_dest_id": target_dest_id}'`.
* `--dataset-map`: A JSON string mapping dataset IDs: `'{"source_ds_id": target_ds_id}'`.
* `--sync-label`: (Optional) Overrides the migrated Sync's label.
* `--output`: Filepath to write the migration results.

---

## Verification & reporting

After successful execution, the tool outputs a structured JSON report documenting the status of all migrated components.

**Example report (`reports/migration_result.json`)**:
```json
{
  "metadata": {
    "source_workspace_id": 65881,
    "target_workspace_id": 77555
  },
  "datasets": [
    {
      "source_id": 131000,
      "target_id": 139176,
      "name": "fvv_feedback",
      "status": "success",
      "info": "already_mapped"
    }
  ],
  "syncs": [
    {
      "source_sync_id": 3454333,
      "target_sync_id": 3558917,
      "label": "fvv_migrate_test",
      "status": "success"
    }
  ]
}
```

> [!IMPORTANT]
> **Google Sheets editor sharing**: When migrating Google Sheets destinations, ensure that the target workspace's Google Service Account (which can be found in the connection settings on the Fivetran Activations dashboard) has **Editor** permissions to the target spreadsheet before running or executing the sync.
