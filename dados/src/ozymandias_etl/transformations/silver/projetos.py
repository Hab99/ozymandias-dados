"""silver.projetos -- um projeto solicitado por um cliente, no estado em que esta hoje.

POR QUE NAO EXISTE `receita = quantidade x preco_unitario`
Esta tabela era `vendas` nas planilhas de e-commerce. O prompt original pedia receita como produto de
quantidade por preco unitario. Aqui nao ha quantidade: um projeto e uma unidade, e a coluna que era
`quantidade` virou `complexidade` ('baixa'/'media'/'alta'), que nao e numerica. A receita de um
projeto e o proprio `valor_proposta`.

POR QUE valor_proposta PODE SER NULO
Um projeto em `solicitado` ainda nao recebeu proposta -- e exatamente 1 dos 600 esta nesse caso. Nulo
aqui e a ausencia legitima de um fato, nao falha de ingestao. Por isso a expectation e condicional:
nulo so passa se o estado for `solicitado`.

POR QUE motivo_encerramento TEM 467 NULOS E ISSO PASSA
Motivo de encerramento so existe para projeto encerrado, e sao exatamente 133 encerrados
(600 - 467 = 133). A regra nao e "nao pode ser nulo", e "preenchido se e somente se encerrado" -- uma
bi-implicacao. Ela pega os dois erros: encerrado sem motivo e motivo em projeto vivo.

POR QUE data/hora/dia_semana SAIEM DO FUSO DE BRASILIA
A bronze guarda timestamp em UTC. O pipeline fixa spark.sql.session.timeZone em America/Sao_Paulo
(ver o .pipeline.yml) porque sem isso `hour()` responderia em UTC e a regra de negocio "o admin age
em dia util das 9h as 18h" mediria errado por 3 horas.

POR QUE OS MARCADORES DE INTEGRIDADE FICAM SE HOJE MEDEM 100%
`servico_cadastrado`, `cliente_cadastrado` e `projeto_antes_do_cadastro` nao acham nada nos dados de
hoje. Sao rede de protecao: o dia em que o extrator trouxer um projeto de um servico removido do
catalogo, a expectation avisa em vez de o numero mudar em silencio.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.maquina_de_estados import (
    CANAIS_ORIGEM,
    COMPLEXIDADES,
    ESTADOS,
    ESTADOS_TERMINAIS,
    lista_sql,
)

CHAVE = "id_projeto"

# dayofweek() do Spark ja devolve 1=domingo ... 7=sabado, que e a convencao pedida.
DIAS_SEMANA = ("Domingo", "Segunda", "Terça", "Quarta", "Quinta", "Sexta", "Sábado")


@dp.materialized_view(
    name="projetos",
    comment="Um projeto por linha, no estado atual, com valor da proposta em reais e marcacao de integridade.",
)
@dp.expect_all_or_fail(
    {
        "id_projeto_preenchido": "id_projeto IS NOT NULL",
        "data_solicitacao_preenchida": "data_solicitacao IS NOT NULL",
        "id_cliente_preenchido": "id_cliente IS NOT NULL",
        "id_servico_preenchido": "id_servico IS NOT NULL",
        # Estado fora da maquina de estados invalida funil e tempo por fase de uma vez.
        "estado_na_maquina_de_estados": f"estado_atual IN ({lista_sql(ESTADOS)})",
        "canal_origem_conhecido": f"canal_origem IN ({lista_sql(CANAIS_ORIGEM)})",
        "complexidade_conhecida": f"complexidade IN ({lista_sql(COMPLEXIDADES)})",
        "numero_revisoes_nao_negativo": "numero_revisoes >= 0",
        # Proposta zerada ou negativa seria erro de ingestao; ausente so em projeto sem proposta.
        "valor_proposta_positivo_quando_existe": "valor_proposta IS NULL OR valor_proposta > 0",
        "valor_proposta_ausente_so_em_solicitado": "valor_proposta IS NOT NULL OR estado_atual = 'solicitado'",
        "motivo_encerramento_se_e_so_se_encerrado":
            "(motivo_encerramento IS NOT NULL) = (estado_atual = 'encerrado')",
    }
)
@dp.expect_all(
    {
        "servico_cadastrado": "servico_cadastrado",
        "cliente_cadastrado": "cliente_cadastrado",
        "projeto_depois_do_cadastro_do_servico": "NOT projeto_antes_do_cadastro",
    }
)
def projetos():
    bronze = spark.read.table("bronze.projetos")
    servicos = spark.read.table("silver.servicos").select(
        "id_servico",
        F.col("preco_base"),
        F.col("criado_em").alias("_servico_criado_em"),
    )
    clientes = spark.read.table("silver.clientes").select(
        "id_cliente", F.lit(True).alias("_cliente_existe")
    )

    # Reprocessamento pode trazer a mesma linha duas vezes; fica a versao mais recente.
    ultima = Window.partitionBy(CHAVE).orderBy(F.col("updated_at").desc_nulls_last())

    # valor_proposta_centavos chega como double na bronze (efeito do unico nulo na inferencia de
    # schema). Passa por decimal(12,0) antes de virar reais para nao herdar imprecisao de float.
    valor_proposta = (F.col("valor_proposta_centavos").cast("decimal(12,0)") / F.lit(100)).cast("decimal(10,2)")

    dia_semana = F.element_at(F.array(*[F.lit(d) for d in DIAS_SEMANA]), F.dayofweek(F.col("data_solicitacao")))

    deduplicado = (
        bronze.withColumn("_rn", F.row_number().over(ultima))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("id_projeto"),
            F.col("id_cliente"),
            F.col("id_servico"),
            F.trim(F.col("titulo")).alias("titulo"),
            F.col("canal_origem"),
            F.col("complexidade"),
            valor_proposta.alias("valor_proposta"),
            F.col("numero_revisoes"),
            F.col("estado_atual"),
            F.col("motivo_encerramento"),
            F.col("data_solicitacao"),
            F.col("updated_at").alias("atualizado_em"),
        )
        .withColumn("data", F.to_date(F.col("data_solicitacao")))
        .withColumn("ano_mes", F.date_format(F.col("data_solicitacao"), "yyyy-MM"))
        .withColumn("hora", F.hour(F.col("data_solicitacao")))
        .withColumn("dia_semana_num", F.dayofweek(F.col("data_solicitacao")))
        .withColumn("dia_semana", dia_semana)
        .withColumn("projeto_encerrado", F.col("estado_atual") == F.lit("encerrado"))
        .withColumn("projeto_entregue", F.col("estado_atual") == F.lit("entregue"))
        .withColumn("projeto_em_andamento", ~F.col("estado_atual").isin(*ESTADOS_TERMINAIS))
    )

    return (
        deduplicado.join(servicos, on="id_servico", how="left")
        .join(clientes, on="id_cliente", how="left")
        .withColumn("servico_cadastrado", F.col("preco_base").isNotNull())
        .withColumn("cliente_cadastrado", F.coalesce(F.col("_cliente_existe"), F.lit(False)))
        .withColumn(
            "projeto_antes_do_cadastro",
            F.coalesce(F.col("data_solicitacao") < F.col("_servico_criado_em"), F.lit(False)),
        )
        # Quanto a proposta ficou acima ou abaixo do preco de tabela: e o sinal que Pricing usa para
        # cruzar faixa de preco com taxa de recusa.
        .withColumn(
            "razao_preco_base",
            (F.col("valor_proposta") / F.col("preco_base")).cast("decimal(10,4)"),
        )
        .drop("_cliente_existe", "_servico_criado_em", "preco_base")
    )
