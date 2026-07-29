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
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    # Le o CSV de origem com o schema fixo (ver common/schema.py) -
    # nao usamos inferSchema para nao ler o arquivo duas vezes.
    df_raw = spark.read.csv(args.input_path, header=True, schema=CLIENTES_SCHEMA)

   
    df_bronze = (
        df_raw.transform(padronizar_nome)
        .transform(renomear_telefone)
        .transform(adicionar_particao_processamento)
   
        .cache()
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

    df_silver = df_bronze.transform(deduplicar_clientes).transform(validar_telefone)

    escrever_particionado(df_silver, args.silver_path, mode="overwrite")
    if not args.skip_catalog_registration:
        registrar_particao_glue(
            database=args.glue_database,
            table=SILVER_TABLE,
            anomesdia=anomesdia,
            s3_location=f"{args.silver_path}/anomesdia={anomesdia}",
        )

    # Libera a memoria/disco usados pelo cache assim que nao precisamos
    # mais de df_bronze - boa pratica mesmo no fim do job, especialmente
    # se este script crescer para processar mais tabelas na mesma sessao.
    df_bronze.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()
