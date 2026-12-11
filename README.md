# Atividade 03 - Prefect (Calango Agro)

Pipeline de monitoramento climatico feito no Prefect 3.7.6 para a operacao de seguro parametrico da Calango Agro. O projeto coleta dados de chuva e temperatura dos municipios de `carteira.csv` em duas APIs (Open-Meteo e OpenWeatherMap), verifica divergencias entre elas e calcula as indenizacoes, alertas e casos de conferencia manual do dia.

## Como subir e rodar

Requisitos: Docker e Docker Compose instalados, alem de uma API key do OpenWeatherMap.

Suba os containers (Postgres, Prefect Server e dois workers com o codigo dos flows dentro da imagem):

```bash
docker compose up -d --build
```

A interface do Prefect fica disponivel em `http://localhost:4200`.

Antes de rodar a coleta, cadastre a chave do OpenWeatherMap no Secret Block `openweathermap-api-key`. Isso pode ser feito pela interface web em **Blocks -> Secret** ou pelo script auxiliar dentro do container:

```bash
docker compose exec -it worker-1 python scripts/configurar_secret.py
```

Depois, rode o script de deploy para criar o work pool `calango-pool`, registrar os deployments (coleta agendada as 06:00 em `America/Sao_Paulo` e indenizacao sem agendamento) e configurar a Automation:

```bash
docker compose exec worker-1 python scripts/deploy.py
```

Para testar manualmente sem esperar o horario do agendamento:

```bash
docker compose exec worker-1 prefect deployment run "coleta-climatica/coleta-diaria"
```

Quando a coleta termina com sucesso, a Automation dispara o calculo de indenizacao automaticamente. Para conferir os dados salvos no banco de auditoria:

```bash
docker compose exec postgres psql -U prefect -d calango_agro -c "SELECT * FROM coleta_municipios ORDER BY data_referencia DESC, municipio;"
docker compose exec postgres psql -U prefect -d calango_agro -c "SELECT * FROM decisao_apolices ORDER BY data_referencia DESC, apolice;"
```

## Arquitetura

O ambiente roda em quatro containers definidos no `docker-compose.yml`: um Postgres (que guarda o banco interno do Prefect e o banco `calango_agro`, usado para auditoria), o `prefect-server` e dois workers (`worker-1` e `worker-2`) conectados ao work pool `calango-pool`. O codigo em `src/`, `scripts/` e o arquivo `carteira.csv` sao copiados para dentro da imagem dos workers no `Dockerfile`.

A solucao foi dividida em dois flows independentes:

- **Coleta (`src/flow_coleta.py`)**: le `carteira.csv`, extrai os 20 municipios unicos e dispara uma task por municipio em paralelo usando `.submit()` com `ThreadPoolTaskRunner`. Cada task busca a chuva acumulada dos 30 dias anteriores e a previsao de 7 dias no Open-Meteo, alem da temperatura atual nas duas fontes (Open-Meteo e OpenWeatherMap). Se a diferenca de temperatura passar de 3 °C, o municipio e marcado como `suspeito`. Falhas pontuais sao registradas e nao derrubam a execucao, mas se mais de 20% dos municipios falharem o flow encerra com erro. Ao final, os registros sao gravados em `calango_agro.coleta_municipios` indexados por `data_referencia`.
- **Indenizacao (`src/flow_indenizacao.py`)**: nao tem agendamento proprio e nao e chamado diretamente pela coleta. Ele e acionado pela Automation `disparar-indenizacao-apos-coleta` sempre que `coleta-climatica/coleta-diaria` termina em `Completed`, recebendo apenas `data_referencia`. O flow le os dados daquele dia no Postgres, aplica as regras em cada apolice da carteira (conferencia manual para municipio suspeito ou com falha; indenizacao quando `acumulado < limite`; alerta quando `limite <= acumulado <= 1,2 * limite` e previsao de 7 dias `< 5 mm`) e grava as decisoes em `calango_agro.decisao_apolices`.

## Decisões frente aos problemas do piloto

- **Não termina a tempo:** as apólices são deduplicadas por município antes da coleta (20 consultas em vez de 40) e as capturas rodam em paralelo via `.submit()` com `ThreadPoolTaskRunner`. O uso de work pool permite escalar workers conforme a carteira crescer para 400 municípios.
- **Um erro para tudo:** cada município roda em uma task isolada com `retries=2` (espera de 5s). Falhas pontuais são registradas com status `falha` sem interromper o restante; acima de 20% de falhas, a coleta falha por inteiro para não mascarar queda da API ou chave inválida e evitar o disparo da indenização.
- **Dados perdidos:** o ambiente roda em containers Docker com Postgres e agendamento diário (`0 6 * * *`, `America/Sao_Paulo`), eliminando a dependência de máquina pessoal ligada.
- **Pagamento indevido:** a temperatura atual é comparada entre Open-Meteo e OpenWeatherMap; divergência acima de 3 °C marca o município como `suspeito`. Municípios suspeitos ou com falha vão para `conferencia_manual` e não geram indenização nem alerta.
- **Sem prova:** os dados coletados e as decisões por apólice são gravados no PostgreSQL (`calango_agro`), nas tabelas `coleta_municipios` e `decisao_apolices`, indexados por `data_referencia` com timestamp. Fica acessível a qualquer worker na rede, sem o limite de 5.000 caracteres das Variables do Prefect.
- **Chave exposta:** a API key do OpenWeatherMap fica apenas no Secret Block `openweathermap-api-key`, carregado dentro da task. Em `src/clima.py`, o `status_code` é tratado manualmente sem `raise_for_status()`, evitando que a URL com `appid` vaze nos logs.
