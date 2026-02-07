# Local dbt DAG Rendering with Cosmos

> Render a dbt project as a native Apache Airflow DAG using Astronomer Cosmos local execution mode, mapping each dbt model to an Airflow task with full dependency preservation.

## Overview

### What is this?

This workflow converts a dbt (data build tool) project into a fully functional Airflow DAG automatically. Instead of manually creating Airflow tasks for each dbt model, Cosmos parses the dbt project graph and generates the corresponding Airflow operators — preserving the dependency structure from your dbt project. Each dbt model, seed, test, and snapshot becomes an individual Airflow task.

### Why use this?

Without this workflow, integrating dbt with Airflow requires either:
- Running `dbt run` as a single monolithic task (losing per-model observability and retries)
- Manually creating an Airflow task for every dbt model (tedious, error-prone, out of sync with dbt)

Cosmos solves both problems by automatically generating a 1:1 mapping between dbt nodes and Airflow tasks, giving you per-model visibility, retries, and lineage in the Airflow UI.

### When to use this?

Use this workflow when:
- Your dbt project runs on the same machine as your Airflow worker
- You want per-model Airflow tasks with dependency tracking
- You need Airflow's scheduling, retry, and monitoring capabilities for dbt
- Your project is small-to-medium sized and doesn't require isolated execution environments

**Example use cases:**
- Running a dbt project on a development Airflow instance with a local Postgres database
- Scheduling daily dbt transformations with Airflow's built-in scheduler
- Monitoring individual dbt model execution through the Airflow UI

---

## Quick Start

### Prerequisites

- Python 3.10+
- Apache Airflow 2.7+
- Astronomer Cosmos 1.5+
- A dbt project with `dbt_project.yml`
- A database connection configured in Airflow (e.g., Postgres, Snowflake, BigQuery)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-astronomer-astronomer-cosmos-local-dbt-dag-rendering.git
cd workflow-astronomer-astronomer-cosmos-local-dbt-dag-rendering
pip install -r requirements.txt
```

### Basic Usage

**Option 1: Use the example DAG directly**

Copy `dags/example_local_dag.py` to your Airflow DAGs folder and update the environment variables:

```bash
export DBT_PROJECT_PATH=/path/to/your/dbt/project
export DBT_CONN_ID=your_airflow_connection_id
export DBT_SCHEMA=your_target_schema
```

**Option 2: Validate and render from the command line**

```bash
# Validate your dbt project structure
python scripts/validate_project.py --project-path /path/to/your/dbt/project

# Render the DAG (requires Airflow context)
python scripts/render_dag.py --project-path /path/to/your/dbt/project --conn-id postgres_conn
```

---

## Project Structure

```
workflow-astronomer-astronomer-cosmos-local-dbt-dag-rendering/
├── README.md
├── requirements.txt
├── .gitignore
├── src/                          # Core library code
│   ├── __init__.py
│   ├── config/                   # Configuration builders (Steps 1-3)
│   │   ├── __init__.py
│   │   ├── project.py            # ProjectConfig: dbt project paths
│   │   ├── profile.py            # ProfileConfig: database connection mapping
│   │   ├── render.py             # RenderConfig: node selection, test behavior
│   │   ├── execution.py          # ExecutionConfig: execution and invocation mode
│   │   └── operator_args.py      # Operator arguments (install_deps, etc.)
│   ├── graph/                    # DAG construction (Steps 4-5)
│   │   ├── __init__.py
│   │   └── dag_builder.py        # Assembles DbtDag from config components
│   ├── operators/                # Operator reference and callbacks (Step 6)
│   │   ├── __init__.py
│   │   └── callbacks.py          # Test warning callbacks
│   └── profiles/                 # Profile mapping reference
│       └── __init__.py
├── dags/                         # Ready-to-use Airflow DAG files
│   ├── example_local_dag.py      # Basic local execution DAG
│   └── example_advanced_dag.py   # Advanced DAG with node selection
├── scripts/                      # CLI entry points
│   ├── render_dag.py             # Render and inspect a DbtDag
│   └── validate_project.py       # Validate dbt project structure
├── dbt_project/                  # Sample dbt project for testing
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── stg_customers.sql
│   │   │   ├── stg_orders.sql
│   │   │   └── schema.yml
│   │   └── marts/
│   │       └── customers.sql
│   └── seeds/
│       ├── raw_customers.csv
│       └── raw_orders.csv
└── tests/                        # Unit tests
    ├── test_config.py
    └── test_validate_project.py
```

**Why this structure?**

This is a data engineering orchestration workflow. The structure separates:
- **Configuration** (`src/config/`): Each of the four Cosmos config objects (Project, Profile, Render, Execution) gets its own module, matching the workflow steps.
- **Graph building** (`src/graph/`): The DAG assembly logic that ties config to the DbtDag constructor.
- **DAGs** (`dags/`): Drop-in Airflow DAG files that users can copy directly.
- **Scripts** (`scripts/`): CLI tools for validation and rendering outside of Airflow.

---

## Configuration

### Key Parameters

| Parameter | Config Object | Description | Default |
|-----------|--------------|-------------|---------|
| `dbt_project_path` | `ProjectConfig` | Path to the dbt project root | Required |
| `profile_name` | `ProfileConfig` | dbt profile name (must match dbt_project.yml) | Required |
| `target_name` | `ProfileConfig` | dbt target name | Required |
| `conn_id` | `ProfileConfig` | Airflow connection ID for profile mapping | Required |
| `install_deps` | `operator_args` | Run `dbt deps` before each task | `True` |
| `full_refresh` | `operator_args` | Force full refresh on incremental models | `False` |
| `test_behavior` | `RenderConfig` | How tests relate to models (`AFTER_EACH`, `AFTER_ALL`, `NONE`, `BUILD`) | `AFTER_EACH` |
| `load_method` | `RenderConfig` | How Cosmos discovers dbt nodes (`AUTOMATIC`, `DBT_LS`, `DBT_MANIFEST`, `CUSTOM`) | `AUTOMATIC` |
| `select` | `RenderConfig` | dbt select expressions for node filtering | `[]` (all) |
| `exclude` | `RenderConfig` | dbt exclude expressions | `[]` (none) |
| `execution_mode` | `ExecutionConfig` | Where dbt runs (`LOCAL`, `KUBERNETES`, `DOCKER`, etc.) | `LOCAL` |
| `invocation_mode` | `ExecutionConfig` | How dbt is invoked (`DBT_RUNNER`, `SUBPROCESS`) | Auto-detect |

---

## Detailed Usage

### Step-by-Step Guide

The workflow follows six steps that map directly to the source modules:

#### Step 1: Configure Project Paths (`src/config/project.py`)

```python
from cosmos import ProjectConfig

project_config = ProjectConfig(
    dbt_project_path="/opt/airflow/dbt/jaffle_shop",
    env_vars={"DBT_TARGET_SCHEMA": "analytics"},
    partial_parse=True,
)
```

The project path must be accessible at both DAG parse time (scheduler) and task runtime (worker). In local mode, these are typically the same path.

#### Step 2: Set Up Profile Configuration (`src/config/profile.py`)

```python
from cosmos import ProfileConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_conn",
        profile_args={"schema": "public"},
    ),
)
```

Cosmos supports 16+ database types. Common mappings:
- `PostgresUserPasswordProfileMapping`
- `SnowflakeUserPasswordProfileMapping`
- `BigQueryServiceAccountProfileMapping`
- `RedshiftUserPasswordProfileMapping`

Alternatively, pass `profiles_yml_filepath` to use an existing profiles.yml file.

#### Step 3: Configure Operator Arguments (`src/config/operator_args.py`)

```python
operator_args = {
    "install_deps": True,    # Run dbt deps before each task
    "full_refresh": True,    # Full refresh incremental models
}
```

#### Step 4: Instantiate DbtDag (`src/graph/dag_builder.py`)

```python
from cosmos import DbtDag

dag = DbtDag(
    project_config=project_config,
    profile_config=profile_config,
    operator_args=operator_args,
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    dag_id="my_dbt_dag",
)
```

On instantiation, DbtDag automatically triggers Steps 5 and 6.

#### Step 5: Graph Parsing and Task Generation (automatic)

Cosmos runs `dbt ls` (or reads a manifest) to discover all dbt nodes, then calls `build_airflow_graph()` to create Airflow operators and wire dependencies. Each dbt model becomes a `DbtRunLocalOperator`, each test becomes a `DbtTestLocalOperator`, etc.

#### Step 6: Runtime Execution (automatic)

When Airflow triggers the DAG, each operator executes its dbt command locally. The operator:
1. Generates a temporary profiles.yml from the profile mapping.
2. Sets up environment variables.
3. Invokes dbt via the dbtRunner API (in-process) or as a subprocess.
4. Captures results, logs, and status for Airflow.

### Advanced Options

**Node selection** — render only specific models:
```python
from cosmos.config import RenderConfig
render_config = RenderConfig(
    select=["path:models/staging", "tag:daily"],
    exclude=["model_name"],
)
```

**Test behavior** — control how tests are organized:
```python
from cosmos.constants import TestBehavior
render_config = RenderConfig(test_behavior=TestBehavior.AFTER_ALL)
```

**Invocation mode** — use in-process dbtRunner for speed:
```python
from cosmos.config import ExecutionConfig
from cosmos.constants import InvocationMode
execution_config = ExecutionConfig(invocation_mode=InvocationMode.DBT_RUNNER)
```

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

### Validating the Sample Project

```bash
python scripts/validate_project.py --project-path dbt_project
```

---

## References

- [Astronomer Cosmos Documentation](https://astronomer.github.io/astronomer-cosmos)
- [Cosmos GitHub Repository](https://github.com/astronomer/astronomer-cosmos)
- [Cosmos Execution Modes](https://astronomer.github.io/astronomer-cosmos/getting_started/execution-modes.html)
- [dbt Documentation](https://docs.getdbt.com/)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)

---

## License

This project is provided under the MIT License.
