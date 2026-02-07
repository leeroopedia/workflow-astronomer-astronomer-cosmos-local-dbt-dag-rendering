"""
Operator reference module documenting the Airflow operators created by Cosmos.

In local execution mode, Cosmos maps dbt resource types to these operators:
- DbtRunLocalOperator: Executes ``dbt run`` for a single model.
- DbtTestLocalOperator: Executes ``dbt test`` for a single model or test node.
- DbtSeedLocalOperator: Executes ``dbt seed`` to load CSV seed files.
- DbtSnapshotLocalOperator: Executes ``dbt snapshot`` for SCD-2 snapshots.

These operators are instantiated automatically by ``build_airflow_graph()``
during DbtDag construction. Users typically do not need to create them directly.
"""
