"""silver.clientes -- os clientes da agencia, sem dado pessoal.

POR QUE O DADO PESSOAL PARA AQUI
O README e explicito: "dado pessoal para na silver. Gold e Genie trabalham com agregados e ids".
Entao:
  - `email` NAO sobe, nem em hash. SHA-256 sem sal nao protege e-mail: o conjunto de enderecos
    plausiveis e pequeno o bastante para ataque de dicionario, entao o hash e pseudonimizacao fraca,
    nao anonimizacao. E nenhuma pergunta da diretoria usa e-mail -- guardar era custo sem uso.
  - `nome` e `telefone` NAO sobem. Nenhuma pergunta da diretoria precisa deles.
  - `firebase_uid` NAO sobe: e credencial de autenticacao, nao atributo de negocio.
  - `email_verificado` FICA: e regra de negocio (so cadastro verificado solicita orcamento), nao
    identificador. Diz se a conta foi validada, nao qual e o endereco.

POR QUE nome_tinha_pronome EXISTE SE O NOME NAO SOBE
11 dos 50 clientes vem com pronome de tratamento no inicio do nome ("Sr.", "Dra."), o que e sujeira
de cadastro que a diretoria deveria ver medida. Marcar o problema num booleano preserva o sinal de
qualidade sem preservar o nome. E a regra geral do projeto -- marcar, nunca descartar -- aplicada de
um jeito que tambem satisfaz a LGPD.

POR QUE A REGIAO VEM DE bronze.estados_ibge E NAO DE UM DICIONARIO AQUI
O prompt original mandava declarar as 27 UFs no proprio arquivo porque nao havia tabela de estados.
Existe: `bronze.estados_ibge`, 27 linhas, 5 regioes, vinda da API do IBGE. Duas copias da mesma
verdade divergem com o tempo; uma fonte so, nao.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CHAVE = "id_cliente"

# Pronomes de tratamento que sujam o inicio do nome no cadastro.
PRONOMES = r"^(Sr|Sra|Srta|Dr|Dra)\.\s*"


@dp.materialized_view(
    name="clientes",
    comment="Clientes da agencia com segmento, municipio do IBGE e regiao. Sem nome, telefone nem e-mail.",
)
@dp.expect_all_or_fail(
    {
        "id_cliente_preenchido": "id_cliente IS NOT NULL",
        # Sem regiao, "receita por regiao" perde linha silenciosamente. UF invalida tem de estourar.
        "regiao_preenchida": "regiao IS NOT NULL",
        "uf_com_duas_letras": "uf RLIKE '^[A-Z]{2}$'",
    }
)
@dp.expect_all(
    {
        # Medido, nao corrigido: queremos ver a taxa de cadastro sujo cair ao longo do tempo.
        "nome_sem_pronome_de_tratamento": "NOT nome_tinha_pronome",
    }
)
def clientes():
    bronze = spark.read.table("bronze.clientes")
    estados = spark.read.table("bronze.estados_ibge")

    mais_recente = Window.partitionBy(CHAVE).orderBy(F.col("created_at").desc_nulls_last())

    deduplicado = (
        bronze.withColumn("_rn", F.row_number().over(mais_recente))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("id_cliente"),
            F.col("email_verificado"),
            F.trim(F.col("empresa")).alias("empresa"),
            F.col("segmento"),
            F.col("municipio_ibge"),
            F.col("municipio"),
            F.upper(F.trim(F.col("uf"))).alias("uf"),
            F.col("nome").rlike(PRONOMES).alias("nome_tinha_pronome"),
            F.col("created_at").alias("criado_em"),
        )
    )

    return deduplicado.join(
        estados.select(
            F.col("sigla").alias("uf"),
            F.col("nome").alias("nome_estado"),
            F.col("regiao_nome").alias("regiao"),
        ),
        on="uf",
        how="left",
    )
