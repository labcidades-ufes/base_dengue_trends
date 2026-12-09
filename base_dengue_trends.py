"""LabCidades: Dengue ES, Google Trends - 3 tarefas DockerOperator.

A coleta e o pre-processamento percorrem as janelas dentro dos respectivos
containers R. A Gold e executada apenas uma vez apos a Silver.
Os casos de dengue (InfoDengue e SINAN) ficam na base irma base_dengue_casos. A
comparacao entre buscas e casos fica no painel_dengue, em etapa posterior.

A base nao declara servico, volume ou variavel propria no stack do datalake:
o navegador roda dentro da imagem de coleta e o acesso ao MinIO usa as
variaveis MINIO_* que o datalake ja padroniza.
"""

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

TZ = "America/Sao_Paulo"

# "or" e nao o default de getenv: uma variavel definida como vazia no Compose
# chegaria como "" e viraria um network_mode invalido.
REDE = os.getenv("GOOGLE_TRENDS_DOCKER_NETWORK") or os.getenv("DOCKER_NETWORK")


def minio_env():
    """Credenciais do MinIO vindas das variaveis ja padronizadas do datalake."""
    return {
        "MINIO_ENDPOINT": os.getenv("MINIO_ENDPOINT", "minio:9000"),
        "MINIO_ACCESS_KEY": os.getenv("MINIO_ACCESS_KEY", ""),
        "MINIO_SECRET_KEY": os.getenv("MINIO_SECRET_KEY", ""),
        "MINIO_BUCKET": os.getenv("MINIO_BUCKET", "airflow"),
        "MINIO_USE_SSL": os.getenv("MINIO_USE_SSL", "false"),
    }


def alertar_falha(contexto):
    """Alerta de falha exigido pela [G-13.1] da governanca do datalake.

    Sempre registra no log uma linha unica e localizavel. Se
    GOOGLE_TRENDS_ALERTA_EMAIL estiver definida e o Airflow tiver SMTP, tambem
    envia o aviso. A falta de SMTP nunca derruba o callback nem mascara a
    falha original da tarefa.
    """
    instancia = contexto.get("task_instance")
    assunto = "ALERTA_FALHA_BASE_DENGUE_TRENDS: %s" % getattr(
        instancia, "task_id", "desconhecida"
    )
    corpo = "dag=base_dengue_trends task=%s run=%s tentativa=%s log=%s" % (
        getattr(instancia, "task_id", "?"),
        contexto.get("run_id"),
        getattr(instancia, "try_number", "?"),
        getattr(instancia, "log_url", ""),
    )
    print(assunto, corpo, flush=True)
    destinatarios = [
        d.strip()
        for d in os.getenv("GOOGLE_TRENDS_ALERTA_EMAIL", "").split(",")
        if d.strip()
    ]
    if not destinatarios:
        return
    try:
        from airflow.utils.email import send_email

        send_email(to=destinatarios, subject=assunto, html_content=corpo)
    except Exception as erro:
        print("ALERTA_EMAIL_NAO_ENVIADO:", erro, flush=True)


# A configuracao manual e validada dentro dos containers R.
ENV_LOTE = {
    "TZ": TZ,
    "TRENDS_TERMO": "Dengue",
    "TRENDS_GEO": "BR-ES",
    "TRENDS_RUN_ID": "{{ run_id }}",
    "TRENDS_CONFIG_JSON": "{{ (dag_run.conf or {}) | tojson }}",
}

DEFAULT_ARGS = {
    # [G-4.1]: o owner e o curador nominal, nao a equipe nem "airflow".
    "owner": "Maycon Ricardo Carneiro Brendler",
    "depends_on_past": False,
    "retries": 0,
    "on_failure_callback": alertar_falha,
}

with DAG(
    dag_id="base_dengue_trends",
    description=(
        "Dengue ES, Google Trends: "
        "Bronze, Silver e Gold"
    ),
    start_date=pendulum.datetime(2024, 1, 1, tz=TZ),
    # Diaria as 05:23 no fuso da DAG (America/Sao_Paulo). Hora fora do
    # horario comercial e fora da hora cheia, para nao disputar o agendador
    # com as outras DAGs. A janela termina em D-4, entao nao ha urgencia de
    # frescor. Sem dag_run.conf o lote coleta as ultimas janelas terminando em
    # D-4, reutilizando as que ja estao completas. Para recuperar historico,
    # disparar manualmente com data_inicio e data_fim no dag_run.conf.
    schedule="23 5 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    tags=[
        "labcidades",
        "google-trends",
        "dengue",
        "bronze",
        "silver",
        "gold",
    ],
) as dag:

    coleta = DockerOperator(
        task_id="coleta_trends",
        image="base_dengue_trends-coleta:latest",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=REDE,
        mount_tmp_dir=False,
        auto_remove="success",
        # shm pequeno demais derruba o Firefox dentro do container.
        shm_size=2147483648,
        environment={
            **ENV_LOTE,
            **minio_env(),
            # true troca o headless por um servidor X virtual dentro da imagem,
            # caso o Trends nao renderize sem ele.
            "TRENDS_XVFB": os.getenv("GOOGLE_TRENDS_XVFB", "false"),
        },
        do_xcom_push=False,
        execution_timeout=timedelta(hours=24),
    )

    pre_processamento = DockerOperator(
        task_id="pre_processamento_trends",
        image="base_dengue_trends-pre_processamento:latest",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=REDE,
        mount_tmp_dir=False,
        auto_remove="success",
        environment={**ENV_LOTE, **minio_env()},
        do_xcom_push=False,
        execution_timeout=timedelta(hours=24),
    )

    processamento = DockerOperator(
        task_id="processamento_trends",
        image="base_dengue_trends-processamento:latest",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=REDE,
        mount_tmp_dir=False,
        auto_remove="success",
        environment={
            "TZ": TZ,
            "TRENDS_TERMO": "Dengue",
            "TRENDS_GEO": "BR-ES",
            "TRENDS_RUN_ID": "{{ run_id }}",
            "TRENDS_GOLD_PUBLICAR": "true",
            "TRENDS_GOLD_RESULTADOS": "/resultados_gold",
            "TRENDS_CONFIG_JSON": "{{ (dag_run.conf or {}) | tojson }}",
            # Liberacao deliberada do portao de comparabilidade da Gold.
            # Mantenha "false": mais de um componente com sinal positivo
            # produz uma serie que so pode ser lida por componente.
            "TRENDS_GOLD_PERMITIR_COMPONENTES": os.getenv(
                "GOOGLE_TRENDS_GOLD_PERMITIR_COMPONENTES",
                "false",
            ),
            # Gold municipal: participacao ponderada por Populacao x PIB sobre
            # o nivel estadual. Exige escala unica, entao e ignorada sozinha
            # quando a serie estadual tem mais de um componente.
            "TRENDS_GOLD_MUNICIPAL": os.getenv(
                "GOOGLE_TRENDS_GOLD_MUNICIPAL",
                "true",
            ),
            # Trava de qualidade da Gold municipal: com "true", a execucao falha
            # quando as ultimas semanas (limite abaixo) nao tem sinal em nenhum
            # municipio. Com "false" so registra o ALERTA_SINAL_MUNICIPAL no log.
            "TRENDS_GOLD_EXIGIR_SINAL_MUNICIPAL": os.getenv(
                "GOOGLE_TRENDS_GOLD_EXIGIR_SINAL_MUNICIPAL",
                "false",
            ),
            "TRENDS_GOLD_LIMITE_SEMANAS_SEM_SINAL": os.getenv(
                "GOOGLE_TRENDS_GOLD_LIMITE_SEMANAS_SEM_SINAL",
                "4",
            ),
            # Largura das janelas que alimentam a SERIE ESTADUAL. Vazio usa o
            # acervo inteiro. O recorte municipal usa sempre as de sete dias,
            # porque o mapa por cidade nao produz serie numa janela larga.
            "TRENDS_GOLD_LARGURA": os.getenv(
                "GOOGLE_TRENDS_GOLD_LARGURA",
                "",
            ),
            **minio_env(),
        },
        do_xcom_push=False,
        execution_timeout=timedelta(hours=30),
    )

    # Reformata a Gold (CSV e XLSX em dataviz/base_dengue_trends/); nao calcula nada.
    exportacao = DockerOperator(
        task_id="exportacao_trends",
        image="base_dengue_trends-exportacao:latest",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=REDE,
        mount_tmp_dir=False,
        auto_remove="success",
        environment={"TZ": TZ, **minio_env()},
        do_xcom_push=False,
        execution_timeout=timedelta(hours=1),
    )

    # Padrao do dag_template do datalake.
    coleta >> pre_processamento >> processamento >> exportacao


# ---------------------------------------------------------------------------
# Atualizacao mensal da SERIE ESTADUAL.
#
# A rotina diaria (acima) coleta janelas de sete dias, que alimentam so o recorte
# municipal; a Gold estadual vem das janelas largas e so avanca quando uma janela larga
# nova e coletada. Esta DAG faz essa coleta uma vez por mes: duas janelas de 240 dias
# terminando em D-4, com passo de 120 (a segunda se sobrepoe a primeira em 120 dias e a
# ultima janela larga do acervo em boa parte). Usa as mesmas imagens e a mesma Gold; o
# portao de comparabilidade continua valendo (TRENDS_GOLD_PERMITIR_COMPONENTES=false):
# se uma janela nova nao se ligar ao acervo por falta de sobreposicao com sinal, a Gold
# bloqueia o snapshot em vez de publicar uma serie sem ligacao. Em baixa temporada isso
# pode acontecer; nesse caso a Gold anterior continua valendo e basta repetir no mes seguinte.
# Fica PAUSADA na criacao: ligar so depois de uma execucao manual bem-sucedida.
# O horario (dia 2, 11:17) foge do da rotina diaria (05:23), que termina em minutos,
# porque as duas DAGs escrevem na mesma Gold.
# ---------------------------------------------------------------------------
CONFIG_SERIE_ESTADUAL = (
    '{"largura_dias": 240, "passo_dias": 120, "limite_janelas": 2, '
    '"pausa_entre_coletas_segundos": 60}'
)
ENV_LOTE_ESTADUAL = {**ENV_LOTE, "TRENDS_CONFIG_JSON": CONFIG_SERIE_ESTADUAL}

with DAG(
    dag_id="base_dengue_trends_estadual",
    description="Dengue ES, Google Trends: atualizacao mensal da serie estadual (janelas de 240 dias)",
    start_date=pendulum.datetime(2024, 1, 1, tz=TZ),
    schedule="17 11 2 * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args=DEFAULT_ARGS,
    tags=["labcidades", "google-trends", "dengue", "serie-estadual"],
) as dag_estadual:

    coleta_estadual = DockerOperator(
        task_id="coleta_trends_estadual",
        image="base_dengue_trends-coleta:latest",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=REDE,
        mount_tmp_dir=False,
        auto_remove="success",
        shm_size=2147483648,
        environment={
            **ENV_LOTE_ESTADUAL,
            **minio_env(),
            "TRENDS_XVFB": os.getenv("GOOGLE_TRENDS_XVFB", "false"),
        },
        do_xcom_push=False,
        execution_timeout=timedelta(hours=6),
    )

    pre_processamento_estadual = DockerOperator(
        task_id="pre_processamento_trends_estadual",
        image="base_dengue_trends-pre_processamento:latest",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=REDE,
        mount_tmp_dir=False,
        auto_remove="success",
        environment={**ENV_LOTE_ESTADUAL, **minio_env()},
        do_xcom_push=False,
        execution_timeout=timedelta(hours=6),
    )

    processamento_estadual = DockerOperator(
        task_id="processamento_trends_estadual",
        image="base_dengue_trends-processamento:latest",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=REDE,
        mount_tmp_dir=False,
        auto_remove="success",
        environment={
            **ENV_LOTE_ESTADUAL,
            "TRENDS_GOLD_PUBLICAR": "true",
            "TRENDS_GOLD_RESULTADOS": "/resultados_gold",
            "TRENDS_GOLD_PERMITIR_COMPONENTES": "false",
            "TRENDS_GOLD_MUNICIPAL": os.getenv("GOOGLE_TRENDS_GOLD_MUNICIPAL", "true"),
            "TRENDS_GOLD_LARGURA": os.getenv("GOOGLE_TRENDS_GOLD_LARGURA", ""),
            "TRENDS_GOLD_EXIGIR_SINAL_MUNICIPAL": "false",
            **minio_env(),
        },
        do_xcom_push=False,
        execution_timeout=timedelta(hours=6),
    )

    exportacao_estadual = DockerOperator(
        task_id="exportacao_trends_estadual",
        image="base_dengue_trends-exportacao:latest",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        network_mode=REDE,
        mount_tmp_dir=False,
        auto_remove="success",
        environment={"TZ": TZ, **minio_env()},
        do_xcom_push=False,
        execution_timeout=timedelta(hours=1),
    )

    coleta_estadual >> pre_processamento_estadual >> processamento_estadual >> exportacao_estadual
