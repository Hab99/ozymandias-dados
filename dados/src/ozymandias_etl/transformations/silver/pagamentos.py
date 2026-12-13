"""silver.pagamentos -- uma linha por cobranca, nao por evento.

POR QUE ESTA TABELA EXISTE
O Financeiro pergunta (README, "Perguntas que a diretoria faz"): quanto entrou de sinal e de
pagamento final no mes, quanto venceu, e quanto tempo o cliente leva para pagar. Nenhuma dessas
respostas esta em `silver.projetos`, que so guarda o estado atual. E em `silver.eventos` cada cobranca
aparece espalhada em 2 ou 3 linhas. Esta tabela junta o ciclo de vida da cobranca numa linha.

COMO O PIVOT FUNCIONA
Sao 2.016 eventos de pagamento para 1.010 cobrancas:
    pagamento_gerado     1.010  -> a linha base; o unico com valor_centavos e vence_em
    pagamento_confirmado    904  -> data de confirmacao
    pagamento_vencido       102  -> data de vencimento sem pagamento
904 + 102 = 1.006, ou seja cada cobranca tem no maximo UM evento terminal, e 4 seguem pendentes.
`pagamento_vencido` nao repete o valor, por isso `pagamento_gerado` e a base do left join e nao o
contrario -- comecar pelo terminal perderia as 4 pendentes e o valor das vencidas.

POR QUE "vencido" NAO REGRIDE O PROJETO
O README: "Pagamento final vencido NAO faz o projeto regredir: gera nova cobranca e notifica". Entao
um mesmo projeto pode ter varias cobrancas do mesmo tipo, e a chave e `gateway_id` (a cobranca), nunca
(id_projeto, tipo_pagamento).

UNICIDADE DE gateway_id
Expectation e regra de linha e nao sabe olhar o conjunto, entao unicidade nao cabe aqui -- ela e
testada em testes/testes_qualidade.py.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.maquina_de_estados import TIPOS_PAGAMENTO, lista_sql

STATUS = ("confirmado", "vencido", "pendente")


@dp.materialized_view(
    name="pagamentos",
    comment="Uma linha por cobranca do gateway: sinal ou final, com geracao, vencimento, confirmacao e status.",
)
@dp.expect_all_or_fail(
    {
        "gateway_id_preenchido": "gateway_id IS NOT NULL",
        "id_projeto_preenchido": "id_projeto IS NOT NULL",
        "valor_positivo": "valor > 0",
        "tipo_pagamento_conhecido": f"tipo_pagamento IN ({lista_sql(TIPOS_PAGAMENTO)})",
        "status_conhecido": f"status IN ({lista_sql(STATUS)})",
        # Uma cobranca nao pode estar confirmada E vencida: sao caminhos terminais exclusivos.
        "nao_confirmado_e_vencido": "NOT (confirmado_em IS NOT NULL AND vencido_em IS NOT NULL)",
        "vencimento_depois_da_geracao": "vence_em IS NULL OR vence_em >= gerado_em",
    }
)
@dp.expect_all(
    {
        # Warn: atraso e informacao de negocio (o cliente demora), nao defeito do dado.
        "confirmado_dentro_do_vencimento": "NOT pago_em_atraso",
    }
)
def pagamentos():
    eventos = spark.read.table("silver.eventos").filter(F.col("entidade") == F.lit("projeto"))

    geradas = eventos.filter(F.col("tipo_evento") == F.lit("pagamento_gerado")).select(
        F.col("gateway_id"),
        F.col("entidade_id").alias("id_projeto"),
        F.col("tipo_pagamento"),
        F.col("valor"),
        F.col("criado_em").alias("gerado_em"),
        F.col("vence_em"),
    )

    # min() defensivo: se um dia chegar o mesmo terminal duas vezes, vale o primeiro e o pivot nao
    # duplica a cobranca.
    confirmadas = (
        eventos.filter(F.col("tipo_evento") == F.lit("pagamento_confirmado"))
        .groupBy("gateway_id")
        .agg(F.min("criado_em").alias("confirmado_em"))
    )
    vencidas = (
        eventos.filter(F.col("tipo_evento") == F.lit("pagamento_vencido"))
        .groupBy("gateway_id")
        .agg(F.min("criado_em").alias("vencido_em"))
    )

    return (
        geradas.join(confirmadas, on="gateway_id", how="left")
        .join(vencidas, on="gateway_id", how="left")
        .withColumn(
            "status",
            F.when(F.col("confirmado_em").isNotNull(), F.lit("confirmado"))
            .when(F.col("vencido_em").isNotNull(), F.lit("vencido"))
            .otherwise(F.lit("pendente")),
        )
        .withColumn("confirmado", F.col("confirmado_em").isNotNull())
        .withColumn("dias_para_pagar", F.datediff(F.col("confirmado_em"), F.col("gerado_em")))
        .withColumn(
            "pago_em_atraso",
            F.coalesce(F.col("confirmado_em") > F.col("vence_em"), F.lit(False)),
        )
        .withColumn("data_geracao", F.to_date(F.col("gerado_em")))
        .withColumn("ano_mes_geracao", F.date_format(F.col("gerado_em"), "yyyy-MM"))
        # O mes que o Financeiro usa para "quanto entrou" e o da confirmacao, nao o da geracao.
        .withColumn("data_confirmacao", F.to_date(F.col("confirmado_em")))
        .withColumn("ano_mes_confirmacao", F.date_format(F.col("confirmado_em"), "yyyy-MM"))
    )
