"""Utilitarios de leitura/escrita e integracao com o Glue Data Catalog.

As tabelas Bronze e Silver ja existem no catalogo (conforme enunciado do
teste - "considere que ambas as tabelas ja foram criadas"), portanto
aqui apenas registramos a NOVA particao logica (anomesdia) apos escrever
os arquivos fisicos no S3. Nao criamos a tabela nem alteramos o schema.
"""

import boto3
from pyspark.sql import DataFrame


def escrever_particionado(df: DataFrame, path: str, mode: str = "append") -> None:
    """Escreve o DataFrame em Parquet, particionado fisicamente por anomesdia.

    partitionBy("anomesdia") faz o Spark criar uma subpasta
    "anomesdia=YYYYMMDD/" no destino - essa e a particao FISICA pedida no
    enunciado. A particao LOGICA (o metadado que o Athena/Glue usa para
    saber que essa subpasta existe) e registrada separadamente em
    registrar_particao_glue, ja que escrever arquivo no S3 nao atualiza o
    catalogo automaticamente.
    """
    df.write.mode(mode).partitionBy("anomesdia").parquet(path)


def registrar_particao_glue(
    database: str,
    table: str,
    anomesdia: str,
    s3_location: str,
    glue_client=None,
) -> None:
    """Registra a particao logica `anomesdia` na tabela do Glue Data Catalog.

    Passo a passo:
    1. Busca a definicao atual da tabela (get_table) so para reaproveitar
       o StorageDescriptor dela (formato do arquivo, serde, colunas etc.)
       - isso evita duplicar essa configuracao aqui no codigo.
    2. Troca apenas a Location para apontar para a subpasta desta
       particao especifica (s3_location).
    3. Chama create_partition para registrar oficialmente a particao no
       catalogo, o que a torna visivel/consultavel via Athena, Redshift
       Spectrum, etc.

    glue_client e injetavel (parametro opcional) para permitir testes com
    um cliente boto3 "fake"/mockado, sem precisar de credenciais AWS reais.
    """
    client = glue_client or boto3.client("glue")

    tabela = client.get_table(DatabaseName=database, Name=table)["Table"]
    storage_descriptor = dict(tabela["StorageDescriptor"])
    storage_descriptor["Location"] = s3_location

    try:
        client.create_partition(
            DatabaseName=database,
            TableName=table,
            PartitionInput={
                "Values": [anomesdia],
                "StorageDescriptor": storage_descriptor,
            },
        )
    except client.exceptions.AlreadyExistsException:
        # Se o job for reprocessado no mesmo dia, a particao ja existe:
        # isso e esperado e nao deve derrubar o job (idempotencia).
        pass
