import getpass
import os

from prefect.blocks.system import Secret

from src.config import OWM_SECRET_BLOCK


def main() -> None:
    chave = os.getenv("OWM_API_KEY")
    if not chave:
        chave = getpass.getpass("Informe a API key do OpenWeatherMap: ").strip()

    if not chave:
        raise SystemExit("Nenhuma chave informada.")

    Secret(value=chave).save(OWM_SECRET_BLOCK, overwrite=True)
    print(f"Secret Block '{OWM_SECRET_BLOCK}' salvo com sucesso.")


if __name__ == "__main__":
    main()
