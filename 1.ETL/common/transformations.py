"""Funcoes puras de transformacao do dataset de clientes.

Cada funcao recebe um DataFrame e retorna um novo DataFrame, sem efeitos
colaterais (nao alteram o df de entrada, nao fazem leitura/escrita em
disco). Isso e proposital: assim as mesmas funcoes podem ser encadeadas
no pipeline principal (script.py) e reaproveitadas nos testes unitarios
(ver 5.TesteUnitario/unit_test.py) sem precisar de um SparkSession real
apontando para S3.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Formato exigido pelo enunciado: (NN)NNNNN-NNNN
# Ex.: valido "(11)98888-7777" | invalido "723.957.2526x786", "(11)8888-7777"
TELEFONE_REGEX = r"^\(\d{2}\)\d{5}-\d{4}$"


def padronizar_nome(df: DataFrame) -> DataFrame:
    """Deixa nm_cliente em maiusculas, sem espacos nas bordas.

    upper() sozinho nao seria suficiente se o dado vier com espacos
    extras (" joao " -> " JOAO "), por isso o trim() e aplicado antes.
    """
    return df.withColumn("nm_cliente", F.upper(F.trim(F.col("nm_cliente"))))


def renomear_telefone(df: DataFrame) -> DataFrame:
    """Renomeia telefone_cliente para num_telefone_cliente (pedido do enunciado)."""
    return df.withColumnRenamed("telefone_cliente", "num_telefone_cliente")


def validar_telefone(df: DataFrame, coluna: str = "num_telefone_cliente") -> DataFrame:
    """Mantem apenas telefones no padrao (NN)NNNNN-NNNN; os demais viram null.

    Usamos when/otherwise (equivalente a um CASE WHEN em SQL) em vez de
    filtrar/descartar a linha inteira: um telefone invalido nao deve
    eliminar o cliente do dataset, apenas zerar esse campo especifico.
    """
    return df.withColumn(
        coluna,
        F.when(F.col(coluna).rlike(TELEFONE_REGEX), F.col(coluna)).otherwise(F.lit(None)),
    )


def deduplicar_clientes(df: DataFrame) -> DataFrame:
    """Mantem, por cod_cliente, somente o registro com a maior dt_atualizacao.

    Estrategia: cria uma "janela" (Window) que agrupa as linhas por
    cod_cliente e, dentro de cada grupo, numera as linhas da mais recente
    (row_number=1) para a mais antiga, ordenando por dt_atualizacao
    decrescente. Depois filtramos so a linha numero 1 de cada grupo.
    E equivalente a um ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)
    em SQL, e roda distribuido no cluster (nao precisa trazer tudo para
    o driver).

    Observacao: se dois registros do mesmo cliente tiverem exatamente a
    mesma dt_atualizacao, o desempate entre eles nao e determinado por
    nenhum criterio de negocio (fica a criterio da execucao do Spark).
    Isso esta coberto/documentado no teste
    test_empate_na_data_de_atualizacao_mantem_apenas_um_registro.
    """
    janela = Window.partitionBy("cod_cliente").orderBy(F.col("dt_atualizacao").desc())
    return (
        df.withColumn("_rn", F.row_number().over(janela))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def adicionar_particao_processamento(df: DataFrame, data_processamento=None) -> DataFrame:
    """Adiciona a coluna anomesdia (particao fisica/logica) com a data de processamento.

    Importante: anomesdia representa a data em que o ETL RODOU, e nao a
    dt_atualizacao do registro do cliente. E assim que uma particao de
    processamento batch costuma funcionar: cada execucao do job gera uma
    unica particao nova, preservando o historico de cargas anteriores.

    O parametro data_processamento existe para permitir testes
    deterministicos (passando uma data fixa) em vez de depender da data
    real do sistema (current_date()).
    """
    if data_processamento is None:
        valor_anomesdia = F.date_format(F.current_date(), "yyyyMMdd")
    else:
        valor_anomesdia = F.lit(data_processamento)
    return df.withColumn("anomesdia", valor_anomesdia)
