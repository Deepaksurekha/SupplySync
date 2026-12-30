
from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_PATH = "/opt/airflow/supply-sync"

DEFAULT_ARGS = {
    "owner": "Deepak",
    "retries": 1,
}


with DAG(
    dag_id="supplysync_pipeline",
    description="End-to-end SupplySync Data Engineering Pipeline",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["SupplySync", "Data Engineering", "PySpark", "Delta Lake"],
) as dag:

    bronze_ingestion = BashOperator(
        task_id="bronze_ingestion",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.ingestion.bronze_ingestion"
        ),
    )

    silver_cleaning = BashOperator(
        task_id="silver_cleaning",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.silver_cleaning"
        ),
    )

    cdc_processing = BashOperator(
        task_id="cdc_processing",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.cdc_processing"
        ),
    )

    scd_type1 = BashOperator(
        task_id="scd_type1",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.scd_processing"
        ),
    )

    scd_type2 = BashOperator(
        task_id="scd_type2",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.scd_type2"
        ),
    )

    gold_layer = BashOperator(
        task_id="gold_layer",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.gold_layer"
        ),
    )

    dim_supplier = BashOperator(
        task_id="dim_supplier",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.dim_supplier"
        ),
    )

    dim_product = BashOperator(
        task_id="dim_product",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.dim_product"
        ),
    )

    dim_warehouse = BashOperator(
        task_id="dim_warehouse",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.dim_warehouse"
        ),
    )

    dim_date = BashOperator(
        task_id="dim_date",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.dim_date"
        ),
    )

    fact_procurement = BashOperator(
        task_id="fact_procurement",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.fact_procurement"
        ),
    )

    fact_inventory = BashOperator(
        task_id="fact_inventory",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.fact_inventory"
        ),
    )

    fact_shipment = BashOperator(
        task_id="fact_shipment",
        bash_command=(
            f"cd {PROJECT_PATH} && "
            f"PYTHONPATH={PROJECT_PATH} "
            "python -m src.transformations.fact_shipment"
        ),
    )

    # Pipeline execution order
    bronze_ingestion >> silver_cleaning >> cdc_processing
    cdc_processing >> scd_type1 >> scd_type2 >> gold_layer

    # Create dimensions
    gold_layer >> [
        dim_supplier,
        dim_product,
        dim_warehouse,
        dim_date,
    ]

    # Create fact tables after required dimensions
    [dim_supplier, dim_product, dim_date] >> fact_procurement

    [dim_product, dim_warehouse, dim_date] >> fact_inventory

    [dim_warehouse, dim_date] >> fact_shipment
