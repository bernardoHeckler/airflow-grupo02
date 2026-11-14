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

A DAG `parquet_para_kafka_g02` está pausada. Não liguem a chave na interface enquanto `parquet_para_kafka_task` ou `kafka_recebeu` ainda levantarem `NotImplementedError`. Já existe `entrada/g02_lote01.parquet`: o sensor acharia o arquivo e a task seguinte quebraria.

## O que falta no código

Tudo está em `airflow/dags/dag_grupo.py`. O sensor e o `schedule` já estão prontos. Não mudem `bucket_key`, `mode`, `poke_interval`, `timeout`, `soft_fail` nem o `@continuous`.

Augusto completa, nesta ordem:

1. `linhas_do_parquet`: PyArrow em lotes de 500, um dict por vez. Não carregue o arquivo inteiro numa lista.
2. `serializar`: JSON em bytes. `Decimal` e `datetime` viram texto, sem `float` e sem arredondar. `None` continua `null`. A coluna `assinatura` não se recalcula.
3. `criar_producer`: `KafkaProducer` em `kafka:9092` (variável `KAFKA`).
4. `mover_para_processados`: copiar para `processados/` e só então apagar o original.
5. `parquet_para_kafka_task`: listar os `.parquet` de `entrada/` com `S3Hook`. O sensor não entrega o nome do arquivo. Publicar cada linha no tópico `g02_parquet`, chamar `flush()` e só depois mover. Se uma linha falhar, o arquivo fica em `entrada/`. Devolver o total de mensagens (inteiro). Esse número já segue para o Vitor em `op_kwargs={"esperado": total}`.

Vitor completa `kafka_recebeu`: `True` quando o tópico tem pelo menos `esperado` mensagens, comparando fim e início dos offsets de todas as partições, e fecha o consumer. Depois liga a DAG, confere uma segunda execução sem arquivo novo (o offset no Kafbat não pode crescer), roda `exportar_amostra.py` e não edita o JSON. O vídeo usa um lote novo (`--lote 3`), não o `g02_lote01`.

## O que a DAG faz

`parquet_para_kafka_g02` vigia o bucket `default` do Alarik. O `S3KeySensor` (`aguarda_parquet`) espera um `.parquet` em `entrada/`. A task `parquet_para_kafka_task` ainda será implementada: ela deve ler o arquivo, publicar cada linha no tópico `g02_parquet` e mover o arquivo para `processados/`. O `PythonSensor` (`confirma_kafka`) ainda será implementado para conferir se as mensagens chegaram. O Kafbat mostra o tópico em http://localhost:8085.

## Decisões e justificativas

- **S3KeySensor:** `mode=reschedule`, `poke_interval=15`, `timeout=300`, `soft_fail=True`, `wildcard_match=True`, `bucket_key=entrada/*.parquet`, `aws_conn_id=alarik_s3`. O curinga pega qualquer Parquet novo em `entrada/`, não um nome fixo. `wildcard_match=True` faz o `*` valer como curinga. `reschedule` devolve a vaga do worker entre as checagens; `poke` a seguraria o tempo todo numa DAG que fica de vigia. Quinze segundos cabem na demonstração sem consultar o Alarik a cada segundo. O timeout de 300 segundos dá tempo de enviar o arquivo no teste. `soft_fail=True` transforma esse timeout em skipped, e a execução contínua seguinte volta a olhar a pasta.
- **Agendamento (`schedule`):** `@continuous`, com `max_active_runs=1` e `catchup=False`. A DAG abre outra execução assim que a anterior termina, uma por vez, sem reprocessar o passado.
- **Leitura com PyArrow:** `pq.ParquetFile(io.BytesIO(conteudo)).iter_batches(batch_size=500)` (constante `TAMANHO_LOTE=500`) e `lote.to_pylist()` com `yield` de um dict por vez. Só um lote de 500 linhas fica na memória; o arquivo nunca vira uma lista gigante. Um Parquet de 1000 linhas é lido em 2 lotes.
- **Serialização:** `json.dumps(linha, default=str, ensure_ascii=False).encode("utf-8")`. `Decimal` vira texto com a escala original (`"110.51"`, nunca `float`, sem arredondar); `datetime` vira texto (`"2026-11-13 22:11:10"`); `None` continua `null`. É o mesmo formato com que o gerador do professor assina a linha (`HMAC` de `grupo|id_evento|pedido_id|valor|criado_em`), então a `assinatura` chega ao Kafka intacta: a função não a recalcula nem a altera.
- **Idempotência:** a task publica **todas** as linhas do arquivo, chama `producer.flush()`, confere se algum envio falhou (`add_errback`) e **só então** copia para `processados/` e apaga de `entrada/`. Se um envio falhar, a task levanta erro antes de mover e o arquivo permanece em `entrada/` para a próxima execução tentar de novo. Sem arquivo novo em `entrada/`, a task não publica nada e devolve `0`. Vitor prova com uma segunda execução sem arquivo novo (offset do tópico igual).
- **PythonSensor:** pendente — Vitor.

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
