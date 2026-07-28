# conftest.py e um arquivo especial do pytest: tudo que esta aqui (fixtures,
# configuracao) fica automaticamente disponivel para qualquer teste desta
# pasta, sem precisar de import explicito.

import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

# Os testes importam "from common.transformations import ..." (o codigo
# real que esta sendo testado, em 1.ETL/common/). Como essa pasta nao e um
# pacote Python instalado via pip, precisamos adicionar 1.ETL ao path de
# import manualmente antes de qualquer teste rodar.
sys.path.append(str(Path(__file__).resolve().parents[1] / "1.ETL"))

# No Windows, o Spark as vezes tenta resolver "python" para o alias da
# Microsoft Store em vez do interpretador real, e o worker do PySpark
# falha ao subir. Forcar PYSPARK_PYTHON para o mesmo executavel que esta
# rodando o pytest evita esse problema.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark():
    """SparkSession compartilhada por toda a sessao de testes.

    scope="session" faz o pytest criar UMA unica SparkSession e reusa-la
    em todos os testes (em vez de subir/derrubar o Spark a cada funcao de
    teste, o que seria lento). master("local[2]") roda tudo localmente,
    sem depender de um cluster real.
    """
    spark_session = (
        SparkSession.builder.master("local[2]").appName("unit-tests").getOrCreate()
    )
    spark_session.sparkContext.setLogLevel("ERROR")
    yield spark_session
    spark_session.stop()
