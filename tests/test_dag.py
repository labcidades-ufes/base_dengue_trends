"""Valida com o Airflow/provider reais da imagem instalada, sem disparar a DAG."""
import json
import os
from pathlib import Path
from types import SimpleNamespace

from airflow.models import DagBag
from airflow.providers.docker.operators.docker import DockerOperator

root = Path(os.environ.get("TRENDS_TEST_ROOT", "/candidate"))
bag = DagBag(dag_folder=str(root), include_examples=False, safe_mode=False)
assert not bag.import_errors, bag.import_errors
dag = bag.dags["base_dengue_trends"]
ids = ["coleta_trends", "pre_processamento_trends", "processamento_trends"]
assert set(dag.task_ids) == set(ids)
assert all(isinstance(t, DockerOperator) for t in dag.tasks)
# A base nao pode exigir nada do datalake: sem volume e sem variavel propria
# de caminho. So MINIO_*, que o datalake ja padroniza.
for task in dag.tasks:
    assert not getattr(task, "mounts", None), task.task_id
    assert not [k for k in task.environment if k.startswith("GOOGLE_TRENDS_")], task.task_id
    assert task.environment["MINIO_BUCKET"]
assert dag.get_task(ids[0]).downstream_task_ids == {ids[1]}
assert dag.get_task(ids[1]).downstream_task_ids == {ids[2]}
assert dag.get_task(ids[2]).downstream_task_ids == set()
assert dag.max_active_runs == 1 and not dag.catchup
assert dag.get_task(ids[1]).image == "base_dengue_trends-pre_processamento:latest"
conf = {"data_inicio": "2024-06-27", "data_fim": "2024-07-10"}
for task in dag.tasks:
    task.render_template_fields({"run_id": "manual__teste", "dag_run": SimpleNamespace(conf=conf)})
    assert json.loads(task.environment["TRENDS_CONFIG_JSON"]) == conf
    assert task.environment["TRENDS_RUN_ID"] == "manual__teste"
assert dag.get_task(ids[2]).environment["TRENDS_GOLD_PUBLICAR"] == "true"
assert dag.get_task(ids[2]).environment["TRENDS_GOLD_PERMITIR_COMPONENTES"] == "false"
# Agendada: a execucao sem dag_run.conf e a rotina diaria, as 05:23 locais.
resumo = getattr(dag.timetable, "summary", None) or getattr(dag, "schedule_interval", None)
assert resumo == "23 5 * * *", resumo
assert "Sao_Paulo" in str(dag.timezone), dag.timezone
# [G-4.1]: curador nominal no owner. [G-13.1]: alerta de falha configurado.
for task in dag.tasks:
    assert task.owner not in ("airflow", "labcidades", ""), task.owner
    assert task.on_failure_callback, task.task_id
# O primeiro laco ja renderizou os campos; recarrega a DAG para testar o modelo sem conf.
dag = DagBag(dag_folder=str(root), include_examples=False, safe_mode=False).dags["base_dengue_trends"]
for task in dag.tasks:
    task.render_template_fields({"run_id": "manual__teste", "dag_run": SimpleNamespace(conf=None)})
    assert task.environment["TRENDS_CONFIG_JSON"] == "{}"
print("TESTES_DAG_AIRFLOW_OK")
