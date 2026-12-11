import asyncio
from uuid import UUID

from prefect import flow
from prefect.automations import Automation
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import WorkPoolCreate
from prefect.events.actions import RunDeployment
from prefect.events.schemas.automations import EventTrigger, Posture
from prefect.exceptions import ObjectAlreadyExists
from prefect.schedules import Cron

WORK_POOL_NAME = "calango-pool"
AUTOMATION_NAME = "disparar-indenizacao-apos-coleta"


async def garantir_work_pool() -> None:
    async with get_client() as client:
        try:
            await client.create_work_pool(
                WorkPoolCreate(name=WORK_POOL_NAME, type="process")
            )
            print(f"Work pool '{WORK_POOL_NAME}' criado.")
        except ObjectAlreadyExists:
            print(f"Work pool '{WORK_POOL_NAME}' ja existe.")


def registrar_deployments() -> tuple[UUID, UUID]:
    coleta_id = flow.from_source(
        source="/app",
        entrypoint="src/flow_coleta.py:coleta_climatica",
    ).deploy(
        name="coleta-diaria",
        work_pool_name=WORK_POOL_NAME,
        schedules=[Cron("0 6 * * *", timezone="America/Sao_Paulo")],
        tags=["calango-agro", "coleta"],
        description="Coleta diaria de chuva e temperatura em Open-Meteo e OpenWeatherMap.",
        ignore_warnings=True,
    )
    print(f"Deployment 'coleta-climatica/coleta-diaria' registrado ({coleta_id}).")

    indenizacao_id = flow.from_source(
        source="/app",
        entrypoint="src/flow_indenizacao.py:calculo_indenizacao",
    ).deploy(
        name="calculo-indenizacao",
        work_pool_name=WORK_POOL_NAME,
        schedules=[],
        tags=["calango-agro", "indenizacao"],
        description="Calculo de indenizacoes, alertas e conferencia manual disparado apos a coleta.",
        ignore_warnings=True,
    )
    print(
        f"Deployment 'calculo-indenizacao/calculo-indenizacao' registrado ({indenizacao_id})."
    )

    return UUID(str(coleta_id)), UUID(str(indenizacao_id))


async def configurar_automation(
    coleta_deployment_id: UUID,
    indenizacao_deployment_id: UUID,
) -> None:
    async with get_client() as client:
        existentes = await client.read_automations_by_name(name=AUTOMATION_NAME)
        for auto in existentes:
            await client.delete_automation(auto.id)

    automation = Automation(
        name=AUTOMATION_NAME,
        description=(
            "Dispara o pipeline de indenizacao automaticamente quando a coleta "
            "climatica terminar com estado Completed."
        ),
        enabled=True,
        trigger=EventTrigger(
            expect={"prefect.flow-run.Completed"},
            match={"prefect.resource.id": "prefect.flow-run.*"},
            match_related={
                "prefect.resource.id": f"prefect.deployment.{coleta_deployment_id}",
                "prefect.resource.role": "deployment",
            },
            posture=Posture.Reactive,
            threshold=1,
        ),
        actions=[
            RunDeployment(
                source="selected",
                deployment_id=indenizacao_deployment_id,
                parameters={
                    "data_referencia": (
                        "{{ flow_run.parameters.get('data_referencia') "
                        "or event.occurred.in_timezone('America/Sao_Paulo').to_date_string() }}"
                    )
                },
            )
        ],
    )

    criada = await automation.acreate()
    print(f"Automation '{AUTOMATION_NAME}' configurada ({criada.id}).")


def main() -> None:
    asyncio.run(garantir_work_pool())
    coleta_id, indenizacao_id = registrar_deployments()
    asyncio.run(configurar_automation(coleta_id, indenizacao_id))
    print("Deploy concluido.")


if __name__ == "__main__":
    main()
