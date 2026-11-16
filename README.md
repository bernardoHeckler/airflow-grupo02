# Grupo 02: Parquet → Alarik → Airflow → Kafka

## Integrantes

| Nome | Matrícula |
|---|---|
| Bernardo Heckler | a preencher na entrega |
| Augusto Godoy | a preencher na entrega |
| Vitor Hugo | a preencher na entrega |

## Como rodar

O arquivo [`.env.exemplo`](.env.exemplo) já traz `GRUPO_ID=02`. A chave de verdade não está nele. Quem for subir a máquina copia o exemplo, cola a chave da folha e não commita o resultado.

```bash
cd bigdata_docker && docker compose up -d --pull=always kafka kafbat-ui
cd ../bigdata_datalake_docker && docker compose up -d --pull=always --force-recreate
cd ../bigdata_airflow
cp /caminho/deste/repositorio/.env.exemplo .env
# edite .env: troque COLOQUE_A_CHAVE_DA_FOLHA pela chave da folha do grupo
docker compose pull
docker compose up -d --force-recreate
cp /caminho/deste/repositorio/airflow/dags/dag_grupo.py airflow/dags/dag_grupo.py
```

Na máquina do Bernardo as três stacks já estão no ar e o `.env` já está preenchido. Augusto e Vitor, nessa mesma máquina, só precisam editar `airflow/dags/dag_grupo.py` dentro de `bigdata_airflow` e manter a cópia igual à deste repositório. Não rode `docker compose up` de novo sem combinar.

Interfaces: Airflow http://localhost:8086 (`admin` / `admin`), Kafbat http://localhost:8085, Alarik http://localhost:3000 (`alarik` / `alarik`, bucket `default`).

Com as stacks no ar, dentro de `bigdata_airflow`:

```bash
# confere que a DAG carrega sem Broken DAG
docker compose exec airflow-scheduler python /opt/airflow/dags/dag_grupo.py
# gera um Parquet do grupo 02 e envia para entrada/ no Alarik
docker compose exec airflow-scheduler python /opt/airflow/atividade/gerar_parquet.py --upload --lote 3
# despause parquet_para_kafka_g02 na interface do Airflow; depois da execução final:
docker compose exec airflow-scheduler python /opt/airflow/atividade/exportar_amostra.py
```

A DAG nasce pausada. Ao despausar, qualquer `.parquet` que já esteja em `entrada/` é processado na primeira run.

## O que a DAG faz

`parquet_para_kafka_g02` vigia o bucket `default` do Alarik. O `S3KeySensor` (`aguarda_parquet`) espera um `.parquet` em `entrada/`. A task `parquet_para_kafka_task` lista os `.parquet` de `entrada/`, lê cada um com PyArrow em lotes, publica cada linha como JSON no tópico `g02_parquet`, dá `flush()` e só então move o arquivo para `processados/`. Ela devolve o total publicado, que segue por XCom para o `PythonSensor` (`confirma_kafka`), que confere se essas mensagens chegaram ao tópico. O Kafbat mostra o tópico em http://localhost:8085.

## Decisões e justificativas

- **S3KeySensor:** `mode=reschedule`, `poke_interval=15`, `timeout=300`, `soft_fail=True`, `wildcard_match=True`, `bucket_key=entrada/*.parquet`, `aws_conn_id=alarik_s3`. O curinga pega qualquer Parquet novo em `entrada/`, não um nome fixo. `wildcard_match=True` faz o `*` valer como curinga. `reschedule` devolve a vaga do worker entre as checagens; `poke` a seguraria o tempo todo numa DAG que fica de vigia. Quinze segundos cabem na demonstração sem consultar o Alarik a cada segundo. O timeout de 300 segundos dá tempo de enviar o arquivo no teste. `soft_fail=True` transforma esse timeout em skipped, e a execução contínua seguinte volta a olhar a pasta.
- **Agendamento (`schedule`):** `@continuous`, com `max_active_runs=1` e `catchup=False`. A DAG abre outra execução assim que a anterior termina, uma por vez, sem reprocessar o passado.
- **Leitura com PyArrow:** `pq.ParquetFile(io.BytesIO(conteudo)).iter_batches(batch_size=500)` (constante `TAMANHO_LOTE=500`) e `lote.to_pylist()` com `yield` de um dict por vez. Só um lote de 500 linhas fica na memória; o arquivo nunca vira uma lista gigante. Um Parquet de 1000 linhas é lido em 2 lotes.
- **Serialização:** `json.dumps(linha, default=str, ensure_ascii=False).encode("utf-8")`. `Decimal` vira texto com a escala original (`"110.51"`, nunca `float`, sem arredondar); `datetime` vira texto (`"2026-11-13 22:11:10"`); `None` continua `null`. É o mesmo formato com que o gerador do professor assina a linha (`HMAC` de `grupo|id_evento|pedido_id|valor|criado_em`), então a `assinatura` chega ao Kafka intacta: a função não a recalcula nem a altera.
- **Idempotência:** a task publica **todas** as linhas do arquivo, chama `producer.flush()`, confere se algum envio falhou (`add_errback`) e **só então** copia para `processados/` e apaga de `entrada/`. Se um envio falhar, a task levanta erro antes de mover e o arquivo permanece em `entrada/` para a próxima execução tentar de novo. Sem arquivo novo em `entrada/`, a task não publica nada e devolve `0`. Vitor prova com uma segunda execução sem arquivo novo (offset do tópico igual).
- **PythonSensor:** `confirma_kafka` chama `kafka_recebeu` com `esperado` = total devolvido pela task (XCom). A função abre um `KafkaConsumer`, pega todas as partições de `g02_parquet` (`partitions_for_topic` + `TopicPartition`), soma `end_offsets() - beginning_offsets()` e devolve `True` quando o tópico tem pelo menos `esperado` mensagens. O consumer é fechado num `finally`, mesmo se der erro. `poke_interval=5` e `timeout=120`, os valores do modelo: o `flush()` já garantiu o envio, então a confirmação costuma passar na primeira checagem, e dois minutos sobram para o broker responder. Isso importa porque a task Python termina verde assim que o produtor confirma o envio; o sensor confere, do lado do Kafka, que as mensagens estão de fato no tópico.

## Evidências

Pendente — Vitor. GIF em `evidencias/` (até 20 MB) ou vídeo de até 2 minutos no Google Drive, compartilhado com fahad.kalil@atitus.edu.br. A gravação usa um lote novo, não o `g02_lote01.parquet` do teste.

O vídeo mostra: (1) upload no Alarik, (2) DAG no Airflow, (3) mensagens no Kafbat.

## Problemas que enfrentamos

- O clone local de `bigdata_airflow` estava em agosto e não tinha a pasta `atividade/`. Um fast-forward trouxe `modelo_dag.py`, `gerar_parquet.py` e `exportar_amostra.py`.
- O Docker Desktop estava fechado. Sem o daemon, as três stacks não sobem.
- Esta máquina já tinha contêineres do Alarik de outra aula. Subimos o datalake com `--force-recreate`, como o edital pede quando as chaves antigas podem causar `InvalidAccessKeyId`.
- Augusto: o `json.dumps` padrão quebra com `Decimal` e `datetime`. Usamos `default=str` porque é o formato em que a `assinatura` foi calculada; `isoformat()` (com `T`) teria quebrado a conferência.

## Divisão do trabalho

- Bernardo Heckler: ambiente, `S3KeySensor`, agendamento e o [`.env.exemplo`](.env.exemplo). DAG pausada em `parquet_para_kafka_g02`.
- Augusto Godoy: `criar_producer`, `linhas_do_parquet`, `serializar`, `mover_para_processados` e `parquet_para_kafka_task` em `dag_grupo.py` (concluído, itens de PyArrow, serialização e idempotência acima).
- Vitor Hugo: `kafka_recebeu`, prova de que uma segunda execução não duplica mensagens, `atividade/amostra_kafka.json` gerado pelo script (sem edição), evidência, matrículas e o fechamento desta página.
