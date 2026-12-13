"""silver.servicos -- o catalogo de servicos da agencia.

POR QUE ESTE ARQUIVO EXISTE
Esta tabela era `produtos` nas planilhas de e-commerce que originaram os dados sinteticos.
Aqui ela e o catalogo de 20 servicos de RPA e sob demanda. E a tabela de dimensao que da preco de
referencia para `silver.projetos` (a proposta foi acima ou abaixo do preco base?) e para
`silver.precos_concorrentes` (o concorrente esta abaixo de 60% do nosso preco?).

POR QUE MATERIALIZED VIEW COM LEITURA BATCH
A bronze e sobrescrita a cada ingestao. Streaming table assumiria append-only e quebraria.

POR QUE DEDUPLICAR SEM DUPLICATA HOJE
Nao existe duplicata na bronze atual, mas o extrator e incremental por `seq` e reprocessar um
intervalo e uma operacao normal (ver README, "Extracao incremental"). A dedup e o que torna o
reprocessamento seguro, nao uma correcao de sujeira existente.

POR QUE OS CORTES DE faixa_preco SAO 15000 E 8000
O prompt original usava 1000 e 500, que eram precos de produto de e-commerce. Os servicos aqui vao
de R$ 3.800 a R$ 24.000, entao esses cortes jogariam tudo em PREMIUM. 15000/8000 dividem o catalogo
em 6 PREMIUM / 8 MEDIO / 6 BASICO.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CHAVE = "id_servico"


@dp.materialized_view(
    name="servicos",
    comment="Catalogo de servicos de RPA e sob demanda, com preco base em reais e faixa de preco.",
)
@dp.expect_all_or_fail(
    {
        # Sem id nao ha como ligar projeto a servico: o registro e inutil.
        "id_servico_preenchido": "id_servico IS NOT NULL",
        # Servico de graca nao existe no negocio; se aparecer, a ingestao esta errada.
        "preco_base_positivo": "preco_base > 0",
        "horas_estimadas_positiva": "horas_estimadas > 0",
    }
)
def servicos():
    bronze = spark.read.table("bronze.servicos")

    mais_recente = Window.partitionBy(CHAVE).orderBy(F.col("created_at").desc_nulls_last())

    # Centavos -> reais passando por decimal, nunca por float: dinheiro em double arredonda errado.
    preco_base = (F.col("preco_base_centavos").cast("decimal(12,0)") / F.lit(100)).cast("decimal(10,2)")

    return (
        bronze.withColumn("_rn", F.row_number().over(mais_recente))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("id_servico"),
            F.trim(F.col("nome_servico")).alias("nome_servico"),
            F.col("tipo_servico"),
            F.col("categoria"),
            F.col("tecnologia"),
            preco_base.alias("preco_base"),
            F.col("horas_estimadas"),
            F.col("created_at").alias("criado_em"),
        )
        .withColumn(
            "faixa_preco",
            F.when(F.col("preco_base") > 15000, F.lit("PREMIUM"))
            .when(F.col("preco_base") > 8000, F.lit("MEDIO"))
            .otherwise(F.lit("BASICO")),
        )
        .withColumn(
            "valor_hora",
            (F.col("preco_base") / F.col("horas_estimadas")).cast("decimal(10,2)"),
        )
    )
