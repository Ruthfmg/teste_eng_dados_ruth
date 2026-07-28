"""Testes unitarios de common.transformations.deduplicar_clientes.

Cobre:
- happy path: cliente com varias atualizacoes fica somente com a mais recente.
- casos de borda: cliente com um unico registro; empate de dt_atualizacao;
  DataFrame vazio.
- situacoes de erro: coluna obrigatoria ausente deve falhar de forma explicita.
"""

from datetime import date

import pytest
from pyspark.sql import Row
from pyspark.sql.types import DateType, IntegerType, StringType, StructField, StructType
from pyspark.sql.utils import AnalysisException

from common.transformations import deduplicar_clientes

# Schema minimo: so as colunas que deduplicar_clientes realmente usa
# (cod_cliente para agrupar, dt_atualizacao para ordenar). Nao precisamos
# recriar o CLIENTES_SCHEMA completo do ETL para testar essa funcao.
SCHEMA = StructType(
    [
        StructField("cod_cliente", IntegerType(), True),
        StructField("nm_cliente", StringType(), True),
        StructField("dt_atualizacao", DateType(), True),
    ]
)


def _df(spark, linhas):
    """Helper para criar um DataFrame de teste a partir de tuplas simples.

    Recebe uma lista de tuplas (cod_cliente, nm_cliente, "YYYY-MM-DD") e
    converte a data de string para datetime.date, que e o tipo Python que
    o Spark exige para preencher uma coluna DateType via createDataFrame.
    """
    return spark.createDataFrame(
        [
            Row(cod_cliente=c, nm_cliente=n, dt_atualizacao=date.fromisoformat(d))
            for c, n, d in linhas
        ],
        SCHEMA,
    )


# --- happy path -------------------------------------------------------
def test_mantem_apenas_a_atualizacao_mais_recente_por_cliente(spark):
    df = _df(
        spark,
        [
            (1, "JOAO ANTIGO", "2024-01-01"),
            (1, "JOAO RECENTE", "2024-06-01"),
            (2, "MARIA", "2024-03-15"),
        ],
    )

    resultado = deduplicar_clientes(df).collect()

    assert len(resultado) == 2
    cliente_1 = next(r for r in resultado if r.cod_cliente == 1)
    assert cliente_1.nm_cliente == "JOAO RECENTE"


# --- casos de borda ----------------------------------------------------
def test_cliente_com_registro_unico_e_mantido(spark):
    df = _df(spark, [(3, "UNICO", "2024-05-10")])

    resultado = deduplicar_clientes(df).collect()

    assert len(resultado) == 1
    assert resultado[0].nm_cliente == "UNICO"


def test_empate_na_data_de_atualizacao_mantem_apenas_um_registro(spark):
    df = _df(
        spark,
        [
            (4, "VERSAO A", "2024-07-01"),
            (4, "VERSAO B", "2024-07-01"),
        ],
    )

    resultado = deduplicar_clientes(df).collect()

    # Empate: a funcao nao garante qual das duas versoes sobrevive
    # (sem um criterio de desempate adicional, como um id de evento),
    # mas garante que o dataset final fica sem duplicatas.
    assert len(resultado) == 1
    assert resultado[0].nm_cliente in {"VERSAO A", "VERSAO B"}


def test_dataframe_vazio_retorna_dataframe_vazio(spark):
    df = _df(spark, [])

    resultado = deduplicar_clientes(df).collect()

    assert resultado == []


# --- situacao de erro ---------------------------------------------------
def test_coluna_dt_atualizacao_ausente_gera_erro(spark):
    schema_sem_data = StructType(
        [
            StructField("cod_cliente", IntegerType(), True),
            StructField("nm_cliente", StringType(), True),
        ]
    )
    df = spark.createDataFrame([Row(cod_cliente=1, nm_cliente="SEM DATA")], schema_sem_data)

    with pytest.raises(AnalysisException):
        deduplicar_clientes(df).collect()
