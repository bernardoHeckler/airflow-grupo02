"""
DAG do grupo 02. Partiu de atividade/modelo_dag.py.

Fluxo esperado:

   aguarda_parquet (S3KeySensor)  ->  parquet_para_kafka (@task)  ->  confirma_kafka (PythonSensor)

Bernardo: agendamento e S3KeySensor.
Augusto: criar_producer, linhas_do_parquet, serializar, mover_para_processados, parquet_para_kafka_task.
Vitor: kafka_recebeu.

A DAG nasce pausada. Não ligar enquanto as funções do Augusto e do Vitor levantarem NotImplementedError:
já existe um Parquet em entrada/ e o sensor encontraria o arquivo na hora.
"""
import io
import json
import os
from datetime import datetime, timedelta

import pyarrow.parquet as pq
from airflow.decorators import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sensors.python import PythonSensor

# ---------------------------------------------------------------- configuração do grupo
GRUPO = os.environ.get("GRUPO_ID", "00")
CONEXAO_S3 = "alarik_s3"                      # já criada pelo docker-compose (Admin > Connections)
BUCKET = "default"
PREFIXO_ENTRADA = "entrada/"
PREFIXO_PROCESSADOS = "processados/"
TOPICO = f"g{GRUPO}_parquet"                  # tópico do seu grupo (o Kafka cria sozinho no primeiro envio)
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TAMANHO_LOTE = 500                            # linhas por lote lido pelo PyArrow


# ---------------------------------------------------------------- funções de apoio
def criar_producer():
    """Devolve um kafka.KafkaProducer apontando para KAFKA (kafka:9092 dentro do contêiner)."""
    from kafka import KafkaProducer  # só existe dentro do contêiner do Airflow

    # acks="all": o broker confirma a gravação; retries: reenvia em falha transitória.
    return KafkaProducer(bootstrap_servers=KAFKA, acks="all", retries=5)


def linhas_do_parquet(conteudo: bytes, tamanho_lote: int = TAMANHO_LOTE):
    """Lê os bytes de um Parquet com PyArrow e devolve (yield) UMA LINHA POR VEZ, como dict.

    Usa iter_batches: só um lote de `tamanho_lote` linhas fica na memória por vez,
    nunca o arquivo inteiro convertido em lista.
    """
    arquivo = pq.ParquetFile(io.BytesIO(conteudo))
    for lote in arquivo.iter_batches(batch_size=tamanho_lote):
        yield from lote.to_pylist()


def serializar(linha: dict) -> bytes:
    """Transforma o dict em JSON (bytes UTF-8).

    Decimal e datetime viram texto com default=str, exatamente como o gerador do professor assina a linha
    (str(Decimal) mantém a escala, ex.: "45.90"; str(datetime) é "2026-11-13 19:35:00"). Nada de float,
    nada de arredondar. None continua null. A coluna `assinatura` segue como veio do Parquet.
    """
    return json.dumps(linha, default=str, ensure_ascii=False).encode("utf-8")


def mover_para_processados(hook: S3Hook, chave: str) -> None:
    """Move entrada/x.parquet -> processados/x.parquet: copia e só depois apaga a original.

    Chamada só depois de publicar todas as linhas e dar flush(). Se a cópia falhar, a original continua em entrada/.
    """
    destino = PREFIXO_PROCESSADOS + chave[len(PREFIXO_ENTRADA):]
    hook.copy_object(
        source_bucket_key=chave,
        dest_bucket_key=destino,
        source_bucket_name=BUCKET,
        dest_bucket_name=BUCKET,
    )
    hook.delete_objects(bucket=BUCKET, keys=[chave])


def kafka_recebeu(esperado: int, **_) -> bool:
    """TODO Vitor (PythonSensor): True quando o tópico já tem pelo menos `esperado` mensagens.

    Dica: kafka.KafkaConsumer(bootstrap_servers=KAFKA).  Compare end_offsets() com beginning_offsets()
    de todas as partições do tópico (consumer.partitions_for_topic(TOPICO), kafka.TopicPartition).
    Lembre de fechar o consumer.
    """
    raise NotImplementedError("TODO: kafka_recebeu")


# ---------------------------------------------------------------- a DAG
@dag(
    dag_id=f"parquet_para_kafka_g{GRUPO}",
    start_date=datetime(2026, 11, 1),
    schedule="@continuous",
    catchup=False,
    max_active_runs=1,
    tags=["atividade", f"grupo{GRUPO}"],
)
def parquet_para_kafka():

    aguarda_parquet = S3KeySensor(
        task_id="aguarda_parquet",
        bucket_name=BUCKET,
        bucket_key=f"{PREFIXO_ENTRADA}*.parquet",
        wildcard_match=True,
        aws_conn_id=CONEXAO_S3,
        mode="reschedule",
        poke_interval=15,
        timeout=300,
        soft_fail=True,
    )

    @task
    def parquet_para_kafka_task() -> int:
        """Lista os .parquet de entrada/, publica cada linha no Kafka, dá flush e só então move o arquivo.

        O sensor não entrega o nome do arquivo, por isso a task lista entrada/ com S3Hook.
        Devolve o total de mensagens publicadas (segue por XCom para o confirma_kafka).
        Se qualquer envio falhar, levanta erro ANTES de mover: o arquivo fica em entrada/ para a próxima execução.
        """
        hook = S3Hook(aws_conn_id=CONEXAO_S3)
        chaves = sorted(
            k for k in (hook.list_keys(bucket_name=BUCKET, prefix=PREFIXO_ENTRADA) or [])
            if k.endswith(".parquet")
        )
        producer = criar_producer()
        total = 0
        try:
            for chave in chaves:
                conteudo = hook.get_key(chave, bucket_name=BUCKET).get()["Body"].read()
                falhas = []
                enviadas = 0
                for linha in linhas_do_parquet(conteudo):
                    producer.send(TOPICO, serializar(linha)).add_errback(falhas.append)
                    enviadas += 1
                producer.flush()  # send() é assíncrono: sem flush a task terminaria antes das mensagens saírem
                if falhas:
                    raise RuntimeError(f"{len(falhas)} mensagem(ns) falharam em {chave}; arquivo mantido em entrada/")
                mover_para_processados(hook, chave)  # só depois de publicar tudo e dar flush
                total += enviadas
        finally:
            producer.close()
        return total

    total = parquet_para_kafka_task()

    confirma_kafka = PythonSensor(
        task_id="confirma_kafka",
        python_callable=kafka_recebeu,
        op_kwargs={"esperado": total},       # o valor devolvido pela task chega aqui (XCom)
        poke_interval=5,
        timeout=120,
    )

    aguarda_parquet >> total >> confirma_kafka


parquet_para_kafka()
