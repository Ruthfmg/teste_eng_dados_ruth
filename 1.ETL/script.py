"""ETL de clientes: CSV -> Bronze (S3) -> Silver (S3), catalogados no Glue.

Fluxo (ver 1.ETL/../3.DesenhodeArquitetura para o desenho completo):
    CSV origem
      -> Bronze: nomes em maiusculas + coluna renomeada + particao anomesdia
         (dado bruto, fiel a origem, sem descartar nenhuma linha)
      -> Silver: Bronze deduplicada (so o cadastro mais recente por
         cliente) + telefones invalidos nulados (dado pronto para consumo)

Cada camada e escrita no S3 e tem sua particao registrada no Glue Data
Catalog logo em seguida (ver common/io_utils.py).

Uso:
    spark-submit script.py \
        --input-path /mnt/notebooks/clientes_sinteticos.csv \
        --bronze-path s3://bucket-bronze/tabela_cliente_landing \
        --silver-path s3://bucket-silver/tb_cliente \
        --glue-database db_clientes

Uso local (sem AWS, para teste/dev - ver instrucoes no chat/README):
    spark-submit script.py \
        --input-path ../datasets/clientes_sinteticos.csv \
        --bronze-path ./out/bronze \
        --silver-path ./out/silver \
        --skip-catalog-registration
"""

import argparse

from pyspark.sql import SparkSession

from common.io_utils import escrever_particionado, registrar_particao_glue
from common.schema import CLIENTES_SCHEMA
from common.transformations import (
    adicionar_particao_processamento,
    deduplicar_clientes,
    padronizar_nome,
    renomear_telefone,
    validar_telefone,
)

# Nomes das tabelas no Glue Data Catalog (ja existem, conforme enunciado).
BRONZE_TABLE = "tabela_cliente_landing"
SILVER_TABLE = "tb_cliente"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ETL de clientes (Bronze/Silver)")
    parser.add_argument("--input-path", required=True, help="Caminho do CSV de origem")
    parser.add_argument(
        "--bronze-path",
        default="s3://bucket-bronze/tabela_cliente_landing",
        help="Caminho base da tabela Bronze no S3",
    )
    parser.add_argument(
        "--silver-path",
        default="s3://bucket-silver/tb_cliente",
        help="Caminho base da tabela Silver no S3",
    )
    parser.add_argument("--glue-database", default="db_clientes", help="Database no Glue Data Catalog")
    parser.add_argument(
        "--skip-catalog-registration",
        action="store_true",
        help="Nao registra a particao no Glue Data Catalog (util para execucao/teste local, "
        "quando nao ha credenciais AWS/tabela real disponivel)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    spark = (
        SparkSession.builder.appName("etl_clientes")
        # Por padrao, um write com mode="overwrite" + partitionBy apaga a
        # TABELA INTEIRA antes de escrever. Com "dynamic", o Spark apaga
        # e reescreve somente as particoes (anomesdia) presentes no
        # DataFrame que esta sendo gravado agora - assim, reprocessar o
        # dia de hoje nao apaga o historico de dias anteriores na Silver.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    # Le o CSV de origem com o schema fixo (ver common/schema.py) -
    # nao usamos inferSchema para nao ler o arquivo duas vezes.
    df_raw = spark.read.csv(args.input_path, header=True, schema=CLIENTES_SCHEMA)

    # --- Bronze: dado fiel a origem, apenas com padronizacoes estruturais ---
    # (uppercase do nome, rename da coluna de telefone e a coluna de
    # particao). Nao ha dedup nem descarte de linha aqui: a Bronze deve
    # refletir tudo que chegou da origem, para permitir auditoria.
    df_bronze = (
        df_raw.transform(padronizar_nome)
        .transform(renomear_telefone)
        .transform(adicionar_particao_processamento)
    )

    # Todas as linhas desta execucao compartilham o mesmo anomesdia (a
    # data de hoje), entao basta ler o valor de uma linha qualquer para
    # saber qual particao acabou de ser escrita e registra-la no catalogo.
    anomesdia = df_bronze.select("anomesdia").first()["anomesdia"]

    escrever_particionado(df_bronze, args.bronze_path, mode="append")
    if not args.skip_catalog_registration:
        registrar_particao_glue(
            database=args.glue_database,
            table=BRONZE_TABLE,
            anomesdia=anomesdia,
            s3_location=f"{args.bronze_path}/anomesdia={anomesdia}",
        )

    # --- Silver: deduplicado, validado e conformado para consumo ---
    # Parte da Bronze que acabou de ser gerada nesta mesma execucao (nao
    # relemos do S3), o que evita uma volta extra de I/O.
    df_silver = df_bronze.transform(deduplicar_clientes).transform(validar_telefone)

    escrever_particionado(df_silver, args.silver_path, mode="overwrite")
    if not args.skip_catalog_registration:
        registrar_particao_glue(
            database=args.glue_database,
            table=SILVER_TABLE,
            anomesdia=anomesdia,
            s3_location=f"{args.silver_path}/anomesdia={anomesdia}",
        )

    spark.stop()


if __name__ == "__main__":
    main()
