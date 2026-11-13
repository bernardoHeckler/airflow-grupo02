# Grupo 02: Parquet → Alarik → Airflow → Kafka

## Integrantes

| Nome | Matrícula |
|---|---|
| Bernardo Heckler | a preencher na entrega |
| Augusto Godoy | a preencher na entrega |
| Vitor Hugo | a preencher na entrega |

## Como rodar

`GRUPO_ID=02`. A `CHAVE_GRUPO` fica só no `.env` da máquina oficial, dentro de `bigdata_airflow`. Esse arquivo não entra neste repositório.

```bash
cd bigdata_docker && docker compose up -d --pull=always kafka kafbat-ui
cd ../bigdata_datalake_docker && docker compose up -d --pull=always --force-recreate
cd ../bigdata_airflow
cp atividade/.env.exemplo .env
docker compose pull
docker compose up -d --force-recreate
```

No `.env`, as duas linhas são `GRUPO_ID=02` e a chave da folha do grupo. A DAG deste repositório é `airflow/dags/dag_grupo.py`. Na máquina que roda o Airflow, esse arquivo precisa estar em `bigdata_airflow/airflow/dags/`.

Interfaces: Airflow http://localhost:8086 (`admin` / `admin`), Kafbat http://localhost:8085, Alarik http://localhost:3000 (`alarik` / `alarik`, bucket `default`).

A DAG `parquet_para_kafka_g02` nasce pausada. Ela continua pausada enquanto a task do meio e o sensor do Kafka não estiverem implementados: já existe um Parquet de teste em `entrada/`.

## O que a DAG faz

`parquet_para_kafka_g02` vigia o bucket `default` do Alarik. O `S3KeySensor` (`aguarda_parquet`) espera um `.parquet` em `entrada/`. A task `parquet_para_kafka_task` ainda será implementada: ela deve ler o arquivo, publicar cada linha no tópico `g02_parquet` e mover o arquivo para `processados/`. O `PythonSensor` (`confirma_kafka`) ainda será implementado para conferir se as mensagens chegaram. O Kafbat mostra o tópico em http://localhost:8085.

## Decisões e justificativas

- **S3KeySensor:** `mode=reschedule`, `poke_interval=15`, `timeout=300`, `soft_fail=True`, `wildcard_match=True`, `bucket_key=entrada/*.parquet`, `aws_conn_id=alarik_s3`. O curinga pega qualquer Parquet novo em `entrada/`, não um nome fixo. `wildcard_match=True` faz o `*` valer como curinga. `reschedule` devolve a vaga do worker entre as checagens; `poke` a seguraria o tempo todo numa DAG que fica de vigia. Quinze segundos cabem na demonstração sem consultar o Alarik a cada segundo. O timeout de 300 segundos dá tempo de enviar o arquivo no teste. `soft_fail=True` transforma esse timeout em skipped, e a execução contínua seguinte volta a olhar a pasta.
- **Agendamento (`schedule`):** `@continuous`, com `max_active_runs=1` e `catchup=False`. A DAG abre outra execução assim que a anterior termina, uma por vez, sem reprocessar o passado.
- **Leitura com PyArrow:** pendente — Augusto.
- **Serialização:** pendente — Augusto.
- **Idempotência:** pendente — Augusto implementa (publicar, `flush`, só então mover). Vitor prova com uma segunda execução sem arquivo novo.
- **PythonSensor:** pendente — Vitor.

## Evidências

Pendente — Vitor. GIF em `evidencias/` (até 20 MB) ou vídeo de até 2 minutos no Google Drive, compartilhado com fahad.kalil@atitus.edu.br. A gravação usa um lote novo, não o `g02_lote01.parquet` do teste.

O vídeo mostra: (1) upload no Alarik, (2) DAG no Airflow, (3) mensagens no Kafbat.

## Problemas que enfrentamos

- O clone local de `bigdata_airflow` estava em agosto e não tinha a pasta `atividade/`. Um fast-forward trouxe `modelo_dag.py`, `gerar_parquet.py` e `exportar_amostra.py`.
- O Docker Desktop estava fechado. Sem o daemon, as três stacks não sobem.
- Esta máquina já tinha contêineres do Alarik de outra aula. Subimos o datalake com `--force-recreate`, como o edital pede quando as chaves antigas podem causar `InvalidAccessKeyId`.

## Divisão do trabalho

- Bernardo Heckler: ambiente, `S3KeySensor` e agendamento. DAG pausada em `parquet_para_kafka_g02`.
- Augusto Godoy: leitura do Parquet em lotes, serialização de Decimal e data, publicação no `g02_parquet`, `flush` e move para `processados/`.
- Vitor Hugo: `PythonSensor`, prova de que uma segunda execução não duplica mensagens, `atividade/amostra_kafka.json` gerado pelo script (sem edição), evidência e fechamento deste README.
