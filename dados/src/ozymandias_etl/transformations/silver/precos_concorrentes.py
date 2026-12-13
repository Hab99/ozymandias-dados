"""silver.precos_concorrentes -- a coleta trimestral de preco dos concorrentes.

POR QUE A CHAVE INCLUI data_coleta
O prompt original definia a chave como (id_servico, nome_concorrente). Aqui isso esta errado: sao
660 linhas para apenas 60 combinacoes de servico x concorrente, porque a coleta e TRIMESTRAL -- 11
coletas por combinacao, com reajuste ao longo do tempo (ver README, "Dados sinteticos iniciais").
Deduplicar por (servico, concorrente) colapsaria 660 linhas em 60 e destruiria a serie historica,
que e justamente o que permite responder se estamos ficando caros em relacao ao mercado.

POR QUE preco_suspeito E UMA COLUNA E NAO UM FILTRO
Preco de concorrente abaixo de 60% do nosso preco base quase sempre e escopo diferente disfarcado de
mesmo servico -- tipicamente o freelancer, que nao entrega sustentacao. Sao 8 linhas. Apagar seria
mentir para a analise de Pricing; marcar deixa a diretoria decidir se inclui ou nao.

POR QUE LEFT JOIN COM silver.servicos
Inner join descartaria silenciosamente a coleta de um servico que saiu do catalogo. Nenhuma linha se
perde aqui: servico ausente vira `servico_cadastrado = false` e `preco_suspeito = false` (sem preco
de referencia nao ha como julgar).
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CHAVE = ["id_servico", "nome_concorrente", "data_coleta"]

# Abaixo disso, o preco do concorrente nao e comparavel ao nosso.
PISO_PLAUSIVEL = 0.6


@dp.materialized_view(
    name="precos_concorrentes",
    comment="Serie trimestral de preco dos concorrentes por servico, com marcacao de preco fora do padrao.",
)
@dp.expect_all_or_fail(
    {
        "id_servico_preenchido": "id_servico IS NOT NULL",
        "nome_concorrente_preenchido": "nome_concorrente IS NOT NULL",
        "data_coleta_preenchida": "data_coleta IS NOT NULL",
        "preco_concorrente_positivo": "preco_concorrente > 0",
    }
)
@dp.expect_all(
    {
        # Warn, nao fail: 8 linhas hoje. Se disparar muito, a comparacao de mercado perdeu sentido.
        "preco_plausivel": "preco_plausivel",
        "servico_cadastrado": "servico_cadastrado",
    }
)
def precos_concorrentes():
    bronze = spark.read.table("bronze.precos_concorrentes")
    servicos = spark.read.table("silver.servicos").select("id_servico", "preco_base")

    ultima = Window.partitionBy(*CHAVE).orderBy(F.col("preco_concorrente_centavos").desc_nulls_last())

    preco = (F.col("preco_concorrente_centavos").cast("decimal(12,0)") / F.lit(100)).cast("decimal(10,2)")

    deduplicado = (
        bronze.withColumn("_rn", F.row_number().over(ultima))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("id_servico"),
            F.trim(F.col("nome_concorrente")).alias("nome_concorrente"),
            preco.alias("preco_concorrente"),
            # data_coleta ja chega como timestamp da bronze: o -03:00 do CSV foi honrado na ingestao.
            # Nao ha cast de texto a fazer, ao contrario do que o prompt original supunha.
            F.col("data_coleta"),
        )
        .withColumn("data", F.to_date(F.col("data_coleta")))
        .withColumn("ano", F.year(F.col("data_coleta")))
        .withColumn("trimestre", F.quarter(F.col("data_coleta")))
        .withColumn("ano_trimestre", F.concat_ws("-T", F.year(F.col("data_coleta")), F.quarter(F.col("data_coleta"))))
    )

    return (
        deduplicado.join(servicos, on="id_servico", how="left")
        .withColumn("servico_cadastrado", F.col("preco_base").isNotNull())
        .withColumn(
            "preco_suspeito",
            F.coalesce(F.col("preco_concorrente") < F.lit(PISO_PLAUSIVEL) * F.col("preco_base"), F.lit(False)),
        )
        .withColumn("preco_plausivel", ~F.col("preco_suspeito"))
        .withColumn(
            "razao_nosso_preco",
            (F.col("preco_concorrente") / F.col("preco_base")).cast("decimal(10,4)"),
        )
        .drop("preco_base")
    )
