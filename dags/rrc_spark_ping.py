"""Prueba de humo: Airflow -> SSH restringido -> run-spark-job.sh ping."""
from datetime import datetime

from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG

with DAG(
    dag_id="rrc_spark_ping",
    start_date=datetime(2026, 12, 1),
    schedule=None,          # solo manual
    catchup=False,
    tags=["rrc", "smoke"],
) as dag:
    SSHOperator(
        task_id="ping",
        ssh_conn_id="spark_host",
        command="ping",     # el servidor ignora todo salvo la lista blanca
        cmd_timeout=60,     # por defecto son 10 s; los jobs reales usarán más
    )
