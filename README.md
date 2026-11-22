# Grupo 02: Parquet → Alarik → Airflow → Kafka

## Integrantes

| Nome | Matrícula |
|---|---|
| Bernardo Heckler | 1137118 |
| Augusto Godoy | 1136630 |
| Vitor Hugo | 1136221 |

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
- **Idempotência:** a task publica **todas** as linhas do arquivo, chama `producer.flush()`, confere se algum envio falhou (`add_errback`) e **só então** copia para `processados/` e apaga de `entrada/`. Se um envio falhar, a task levanta erro antes de mover e o arquivo permanece em `entrada/` para a próxima execução tentar de novo. Sem arquivo novo em `entrada/`, a task não publica nada e devolve `0`. A prova está em "Evidências": numa segunda execução sem arquivo novo, o offset do tópico não muda.
- **PythonSensor:** `confirma_kafka` chama `kafka_recebeu` com `esperado` = total devolvido pela task (XCom). A função abre um `KafkaConsumer`, pega todas as partições de `g02_parquet` (`partitions_for_topic` + `TopicPartition`), soma `end_offsets() - beginning_offsets()` e devolve `True` quando o tópico tem pelo menos `esperado` mensagens. O consumer é fechado num `finally`, mesmo se der erro. `poke_interval=5` e `timeout=120`, os valores do modelo: o `flush()` já garantiu o envio, então a confirmação costuma passar na primeira checagem, e dois minutos sobram para o broker responder. Isso importa porque a task Python termina verde assim que o produtor confirma o envio; o sensor confere, do lado do Kafka, que as mensagens estão de fato no tópico.

## Evidências

### Teste de ponta a ponta (16/11/2026, máquina do Vitor)

As três stacks subiram do zero com `GRUPO_ID=02`. A DAG carregou sem *Broken DAG* e foi despausada com `g02_lote01.parquet` (1000 linhas) em `entrada/`.

| Verificação | Resultado |
|---|---|
| 1ª execução, sem clique no meio | `aguarda_parquet`, `parquet_para_kafka_task` e `confirma_kafka` verdes; a task devolveu `1000` |
| Log do `confirma_kafka` | `Tópico g02_parquet: 1000 mensagem(ns) em 3 partição(ões); esperado=1000` |
| Alarik depois da execução | `entrada/` vazia; `processados/g02_lote01.parquet` |
| Assinaturas no tópico | 1000 de 1000 conferem com o HMAC de `gerar_parquet.py`, nenhuma inválida |
| 2ª execução, sem arquivo novo | sensor estourou os 300 s e virou *skipped* (`soft_fail`); as tasks seguintes também ficaram *skipped* |
| **Offset de `g02_parquet` antes / depois da 2ª execução** | **1000 / 1000** (partições 0, 1 e 2 com fim 326, 321 e 353) |

### Execução final e vídeo (22/11/2026, máquina oficial)

- Vídeo: [video.mov](https://drive.google.com/drive/folders/1CDBv-T04i7YBhyGUnsYTwim6--R084C5?usp=sharing), compartilhado com fahad.kalil@atitus.edu.br. A gravação usa o `g02_lote04.parquet`, com a pasta `entrada/` visível antes de a DAG mover o arquivo. O `g02_lote03.parquet` também foi processado nessa máquina.
- O vídeo mostra, nesta ordem: (1) o arquivo em `entrada/` no Alarik, (2) a DAG no Airflow, com o sensor esperando e depois as tasks verdes, (3) o tópico `g02_parquet` no Kafbat com as mensagens e o arquivo em `processados/`.
- Depois dos dois arquivos (1000 linhas cada), o tópico ficou com **2000** mensagens: partição 0 com fim 698, partição 1 com fim 631, partição 2 com fim 671. `entrada/` vazia e os dois arquivos em `processados/`. A prova de que uma segunda execução sem arquivo novo não aumenta o offset continua a da tabela acima: **1000 / 1000**.
- `atividade/amostra_kafka.json` foi gerado por `exportar_amostra.py` depois dessa execução. São as 30 primeiras mensagens do tópico (o script avisa que há pelo menos 2000). O arquivo não foi editado.

## Problemas que enfrentamos

- O clone local de `bigdata_airflow` estava em agosto e não tinha a pasta `atividade/`. Um fast-forward trouxe `modelo_dag.py`, `gerar_parquet.py` e `exportar_amostra.py`.
- Augusto: o `json.dumps` padrão quebra com `Decimal` e `datetime`. Usamos `default=str` porque é o formato em que a `assinatura` foi calculada; `isoformat()` (com `T`) teria quebrado a conferência.
- Vitor: no Git Bash do Windows, `docker compose exec airflow-scheduler python /opt/airflow/...` virava `C:/Program Files/Git/opt/airflow/...` e o Python não achava o arquivo. Resolvemos com `MSYS_NO_PATHCONV=1` (ou rodando pelo PowerShell).

## Divisão do trabalho

- Bernardo Heckler: ambiente, `S3KeySensor`, agendamento e o [`.env.exemplo`](.env.exemplo). DAG pausada em `parquet_para_kafka_g02`.
- Augusto Godoy: `criar_producer`, `linhas_do_parquet`, `serializar`, `mover_para_processados` e `parquet_para_kafka_task` em `dag_grupo.py` (concluído, itens de PyArrow, serialização e idempotência acima).
- Vitor Hugo: `kafka_recebeu` (`PythonSensor`), teste de ponta a ponta com as três stacks e prova de que uma segunda execução não duplica mensagens (offset 1000 / 1000), seções de PythonSensor, "O que a DAG faz" e "Como rodar" deste README.
- Bernardo Heckler, fechamento: execução final na máquina oficial, vídeo, `atividade/amostra_kafka.json` gerado pelo script (sem edição) e matrículas. A `main` e o convite ao `fahadkalil` fecham a entrega.
