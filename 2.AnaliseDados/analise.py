"""Analise exploratoria do dataset de clientes sinteticos.

1. Top 5 clientes que mais sofreram atualizacoes na base (mais linhas
   de historico por cod_cliente no dataset BRUTO - cada linha do CSV e
   uma versao/atualizacao de cadastro, entao contar linhas por
   cod_cliente equivale a contar atualizacoes).
2. Media de idade dos clientes (um registro por cliente - reaproveita a
   funcao deduplicar_clientes do ETL para nao contar o mesmo cliente
   varias vezes, uma para cada versao de cadastro que ele tenha no CSV).
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Este script vive fora da pasta 1.ETL, mas reaproveita as funcoes de la
# (schema e regra de dedup) para nao duplicar logica. Como nao e um
# pacote Python instalado, precisamos adicionar a pasta 1.ETL ao path de
# import manualmente antes do "from common...".
sys.path.append(str(Path(__file__).resolve().parents[1] / "1.ETL"))

from common.schema import CLIENTES_SCHEMA  # noqa: E402
from common.transformations import deduplicar_clientes  # noqa: E402


def top5_clientes_mais_atualizados(df):
    """Agrupa por cliente, conta quantas linhas (=atualizacoes) cada um tem
    no CSV bruto e retorna os 5 com mais atualizacoes.

    Em caso de empate na quantidade, ordena tambem por cod_cliente para
    que o resultado seja deterministico entre execucoes.
    """
    return (
        df.groupBy("cod_cliente")
        .agg(F.count("*").alias("qtd_atualizacoes"))
        .orderBy(F.col("qtd_atualizacoes").desc(), F.col("cod_cliente"))
        .limit(5)
    )


def media_idade_clientes(df):
    """Calcula a idade atual de cada cliente (unico, pos-dedup) e tira a media.

    idade = dias entre o nascimento e hoje, dividido por 365.25 (conta os
    anos bissextos) e arredondado para baixo (floor), igual ao calculo
    de idade "em anos completos" que usamos no dia a dia.
    """
    df_unico = deduplicar_clientes(df)
    df_idade = df_unico.withColumn(
        "idade", F.floor(F.datediff(F.current_date(), F.col("dt_nascimento_cliente")) / 365.25)
    )
    return df_idade.select(F.avg("idade").alias("media_idade")).first()["media_idade"]


def main():
    parser = argparse.ArgumentParser(description="Analise dos dados de clientes")
    parser.add_argument(
        "--input-path",
        default="../datasets/clientes_sinteticos.csv",
        help="Caminho do CSV de origem",
    )
    parser.add_argument("--output-path", default="analise.txt", help="Arquivo de saida")
    args = parser.parse_args()

    # master("local[*]") roda o Spark localmente (todos os cores da
    # maquina), sem precisar de um cluster - adequado para este volume
    # de dados (poucas centenas de linhas) e para rodar fora do docker-compose.
    spark = SparkSession.builder.master("local[*]").appName("analise_clientes").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.csv(args.input_path, header=True, schema=CLIENTES_SCHEMA)

    # .collect() traz os 5 resultados para o driver (memoria local) - com
    # apenas 5 linhas isso e seguro; nunca faria isso com um DataFrame
    # grande, pois estouraria a memoria do driver.
    top5 = top5_clientes_mais_atualizados(df).collect()
    media_idade = media_idade_clientes(df)

    # Monta o relatorio como texto simples e grava em analise.txt (junto
    # de imprimir no console), conforme pedido no enunciado do teste.
    linhas = []
    linhas.append("Top 5 clientes com mais atualizacoes na base")
    linhas.append("-" * 50)
    for row in top5:
        linhas.append(f"cod_cliente={row['cod_cliente']}: {row['qtd_atualizacoes']} atualizacoes")
    linhas.append("")
    linhas.append(f"Media de idade dos clientes (unico registro/cliente): {media_idade:.2f} anos")

    resultado = "\n".join(linhas)
    print(resultado)
    Path(args.output_path).write_text(resultado + "\n", encoding="utf-8")

    spark.stop()


if __name__ == "__main__":
    main()
