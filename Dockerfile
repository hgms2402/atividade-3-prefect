FROM prefecthq/prefect:3.7.6-python3.11

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY carteira.csv ./carteira.csv
COPY src/ ./src/
COPY scripts/ ./scripts/

ENV PYTHONPATH=/app
ENV TZ=America/Sao_Paulo
