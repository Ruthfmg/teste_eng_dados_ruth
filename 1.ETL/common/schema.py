"""Schema do dataset de clientes sinteticos.

Definimos o schema explicitamente (em vez de usar inferSchema=True na
leitura do CSV) por dois motivos:
1. Performance: inferSchema faz o Spark ler o arquivo inteiro duas vezes
   (uma para inferir os tipos, outra para carregar os dados).
2. Previsibilidade: garante que os tipos fiquem sempre os mesmos entre
   execucoes, independente do conteudo do arquivo de entrada.
"""

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Ordem e nomes das colunas seguem exatamente o cabecalho do
# clientes_sinteticos.csv. dt_nascimento_cliente e dt_atualizacao usam
# DateType porque o CSV traz as datas no formato ISO (yyyy-MM-dd), que e
# o formato padrao que o Spark espera ao converter string -> DateType.
CLIENTES_SCHEMA = StructType(
    [
        StructField("cod_cliente", IntegerType(), nullable=False),
        StructField("nm_cliente", StringType(), nullable=True),
        StructField("nm_pais_cliente", StringType(), nullable=True),
        StructField("nm_cidade_cliente", StringType(), nullable=True),
        StructField("nm_rua_cliente", StringType(), nullable=True),
        StructField("num_casa_cliente", IntegerType(), nullable=True),
        StructField("telefone_cliente", StringType(), nullable=True),
        StructField("dt_nascimento_cliente", DateType(), nullable=True),
        StructField("dt_atualizacao", DateType(), nullable=True),
        StructField("tp_pessoa", StringType(), nullable=True),
        StructField("vl_renda", DoubleType(), nullable=True),
    ]
)
