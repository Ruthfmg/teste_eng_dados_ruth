"""Validacao de qualidade de dados da tabela Silver tb_cliente.

Dimensoes cobertas:
- Completude: colunas obrigatorias nao podem ser nulas.
- Unicidade: cod_cliente deve ser unico (a Silver ja e deduplicada).
- Validade: telefone no padrao esperado (ou nulo), data de nascimento no
  passado, renda nao negativa.
- Consistencia: tp_pessoa restrito ao dominio {PF, PJ}.

Cada regra retorna a quantidade de linhas violadoras. O job encerra com
falha (exit code != 0) se qualquer regra critica for violada, para poder
travar a pipeline (ex.: proxima task de um Step Functions/Airflow).
"""

import argparse
import sys
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TELEFONE_REGEX = r"^\(\d{2}\)\d{5}-\d{4}$"
DOMINIO_TP_PESSOA = {"PF", "PJ"}


@dataclass
class ResultadoRegra:
    """Resultado padronizado de UMA regra de qualidade.

    Ter todas as regras retornando essa mesma estrutura (em vez de cada
    uma imprimir seu proprio texto) e o que permite montar o relatorio
    final e a decisao de falhar o job (falhas_criticas) de forma
    generica, iterando sobre a lista de resultados.
    """

    nome: str
    dimensao: str
    # Regra critica = viola-la trava a pipeline (sys.exit(1)).
    # Regra nao-critica = so aparece no relatorio como alerta (ex.: um
    # telefone mal formatado nao invalida o cadastro do cliente).
    critica: bool
    qtd_violacoes: int
    qtd_total: int

    @property
    def passou(self) -> bool:
        return self.qtd_violacoes == 0

    def __str__(self) -> str:
        status = "OK" if self.passou else "FALHOU"
        pct = (self.qtd_violacoes / self.qtd_total * 100) if self.qtd_total else 0.0
        return (
            f"[{status}] ({self.dimensao}) {self.nome}: "
            f"{self.qtd_violacoes}/{self.qtd_total} violacoes ({pct:.2f}%)"
        )


def checar_completude(df: DataFrame, colunas_obrigatorias) -> list[ResultadoRegra]:
    """Dimensao Completude: colunas-chave nao podem vir nulas.

    Gera uma ResultadoRegra por coluna da lista (uma checagem separada
    para cod_cliente, outra para nm_cliente etc.), para o relatorio
    apontar exatamente qual coluna esta com problema.
    """
    total = df.count()
    resultados = []
    for coluna in colunas_obrigatorias:
        violacoes = df.filter(F.col(coluna).isNull()).count()
        resultados.append(
            ResultadoRegra(
                nome=f"{coluna} nao nulo",
                dimensao="completude",
                critica=True,
                qtd_violacoes=violacoes,
                qtd_total=total,
            )
        )
    return resultados


def checar_unicidade_cod_cliente(df: DataFrame) -> ResultadoRegra:
    """Dimensao Unicidade: nao pode haver dois registros com o mesmo cod_cliente.

    Compara o total de linhas com o total de valores distintos de
    cod_cliente - se forem iguais, nao ha duplicata. Serve tambem como
    uma checagem de regressao: se o dedup do ETL (item 1) quebrar no
    futuro, essa regra falha e acusa o problema aqui na Silver.
    """
    total = df.count()
    distintos = df.select("cod_cliente").distinct().count()
    return ResultadoRegra(
        nome="cod_cliente unico",
        dimensao="unicidade",
        critica=True,
        qtd_violacoes=total - distintos,
        qtd_total=total,
    )


def checar_telefone_valido_ou_nulo(df: DataFrame) -> ResultadoRegra:
    """Dimensao Validade: telefone deve seguir o padrao ou estar nulo.

    O proprio ETL (item 1) ja anula telefones fora do padrao antes de
    gravar a Silver, entao essa regra deveria dar sempre 0 violacoes -
    ela existe para pegar regressao (alguem alterar o ETL e esquecer da
    validacao) e por isso e marcada como NAO critica: mesmo que falhe,
    nao ha registro de telefone "sujo" na tabela, so um alerta a investigar.
    """
    total = df.count()
    violacoes = df.filter(
        F.col("num_telefone_cliente").isNotNull()
        & ~F.col("num_telefone_cliente").rlike(TELEFONE_REGEX)
    ).count()
    return ResultadoRegra(
        nome="num_telefone_cliente no padrao (NN)NNNNN-NNNN ou nulo",
        dimensao="validade",
        critica=False,
        qtd_violacoes=violacoes,
        qtd_total=total,
    )


def checar_data_nascimento_no_passado(df: DataFrame) -> ResultadoRegra:
    """Dimensao Validade: data de nascimento nula ou no futuro e um dado quebrado."""
    total = df.count()
    violacoes = df.filter(
        F.col("dt_nascimento_cliente").isNull()
        | (F.col("dt_nascimento_cliente") > F.current_date())
    ).count()
    return ResultadoRegra(
        nome="dt_nascimento_cliente no passado",
        dimensao="validade",
        critica=True,
        qtd_violacoes=violacoes,
        qtd_total=total,
    )


def checar_renda_nao_negativa(df: DataFrame) -> ResultadoRegra:
    """Dimensao Validade: renda e um valor monetario, nao pode ser negativa ou nula."""
    total = df.count()
    violacoes = df.filter((F.col("vl_renda").isNull()) | (F.col("vl_renda") < 0)).count()
    return ResultadoRegra(
        nome="vl_renda >= 0",
        dimensao="validade",
        critica=True,
        qtd_violacoes=violacoes,
        qtd_total=total,
    )


def checar_dominio_tp_pessoa(df: DataFrame) -> ResultadoRegra:
    """Dimensao Consistencia: tp_pessoa so pode ser um dos valores conhecidos do dominio."""
    total = df.count()
    violacoes = df.filter(~F.col("tp_pessoa").isin(list(DOMINIO_TP_PESSOA))).count()
    return ResultadoRegra(
        nome=f"tp_pessoa em {DOMINIO_TP_PESSOA}",
        dimensao="consistencia",
        critica=True,
        qtd_violacoes=violacoes,
        qtd_total=total,
    )


def executar_validacoes(df: DataFrame) -> list[ResultadoRegra]:
    """Ponto unico que dispara todas as regras de qualidade sobre o DataFrame.

    Mantida separada do main() para poder ser chamada direto nos testes
    (passando um DataFrame pequeno em memoria), sem precisar ler de um
    caminho S3 real.
    """
    resultados = []
    resultados.extend(checar_completude(df, ["cod_cliente", "nm_cliente"]))
    resultados.append(checar_unicidade_cod_cliente(df))
    resultados.append(checar_telefone_valido_ou_nulo(df))
    resultados.append(checar_data_nascimento_no_passado(df))
    resultados.append(checar_renda_nao_negativa(df))
    resultados.append(checar_dominio_tp_pessoa(df))
    return resultados


def main() -> None:
    parser = argparse.ArgumentParser(description="Data Quality da tabela Silver tb_cliente")
    parser.add_argument(
        "--silver-path", default="s3://bucket-silver/tb_cliente", help="Caminho da tabela Silver"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("data_quality_clientes").getOrCreate()

    df = spark.read.parquet(args.silver_path)
    resultados = executar_validacoes(df)

    print("Relatorio de Data Quality - tb_cliente")
    print("=" * 60)
    for resultado in resultados:
        print(resultado)

    # exit code != 0 e o sinal padrao que qualquer orquestrador (Glue
    # Workflow, Step Functions, Airflow) entende como "falhou" - assim a
    # proxima etapa do pipeline nao roda em cima de dado com problema.
    falhas_criticas = [r for r in resultados if r.critica and not r.passou]
    if falhas_criticas:
        print(f"\n{len(falhas_criticas)} regra(s) critica(s) violada(s). Pipeline deve ser travada.")
        sys.exit(1)

    print("\nTodas as regras criticas passaram.")


if __name__ == "__main__":
    main()
