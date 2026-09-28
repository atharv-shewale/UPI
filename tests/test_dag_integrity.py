import os
import pytest
from airflow.models import DagBag

def test_dag_loaded_without_errors():
    """
    Test that the Airflow DAG loads cleanly with zero syntax/import errors.
    """
    dags_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "dags"))
    dag_bag = DagBag(dag_folder=dags_dir, include_examples=False)

    assert len(dag_bag.import_errors) == 0, f"DAG import errors: {dag_bag.import_errors}"

    dag_id = "upi_daily_lakehouse"
    assert dag_id in dag_bag.dags, f"DAG '{dag_id}' not found in DagBag"

    dag = dag_bag.get_dag(dag_id)
    assert dag is not None
    assert dag.catchup is True
    assert dag.max_active_runs == 1

def test_dag_tasks_and_dependencies():
    """
    Test that all required tasks exist in the exact pipeline order:
    extract_to_raw -> dq_raw_checks -> transform_curated -> dq_curated_checks -> publish_views
    """
    dags_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "dags"))
    dag_bag = DagBag(dag_folder=dags_dir, include_examples=False)
    dag = dag_bag.get_dag("upi_daily_lakehouse")

    expected_tasks = [
        "extract_to_raw",
        "dq_raw_checks",
        "transform_curated",
        "dq_curated_checks",
        "publish_views",
    ]
    actual_tasks = dag.task_ids
    assert set(actual_tasks) == set(expected_tasks)

    # Verify task order
    t1 = dag.get_task("extract_to_raw")
    t2 = dag.get_task("dq_raw_checks")
    t3 = dag.get_task("transform_curated")
    t4 = dag.get_task("dq_curated_checks")
    t5 = dag.get_task("publish_views")

    assert t2 in t1.downstream_list
    assert t3 in t2.downstream_list
    assert t4 in t3.downstream_list
    assert t5 in t4.downstream_list
