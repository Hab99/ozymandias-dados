"""silver.eventos -- o historico. A tabela mais importante da camada analitica.

POR QUE EVENTOS SAO A FONTE PRINCIPAL
O README e direto: "tempo por fase e funil so saem do historico, nao do estado atual. E o motivo de a
tabela de eventos existir". `silver.projetos` diz onde o projeto esta; so `silver.eventos` diz por
onde ele passou, quando, e por quem.

POR QUE A DEDUPLICACAO E POR id_evento
O extrator e incremental por `seq` e guarda a ultima marca carregada. Reprocessar um intervalo e
operacao normal e traria o mesmo evento outra vez. `id_evento` e o identificador estavel do fato: e
por ele que reprocessar deixa de duplicar. (`seq` tambem e unico hoje, mas e uma marca de extracao,
nao identidade do evento.)

POR QUE payload VIRA VARIANT E NAO UM STRUCT
O payload tem quatro formatos diferentes conforme o evento:
    {de, para}                          transicao simples
    {de, para, valor_centavos, versao}  envio de proposta
    {comentario, de, para}              revisao ou reprovacao de homologacao
    {de, motivo, para}                  encerramento
    {tipo, valor_centavos, gateway_id, vence_em}   pagamento gerado
Um struct com schema fixo forcaria nulo em todo campo ausente e quebraria no dia em que a API
adicionar uma chave. VARIANT guarda o JSON como ele veio e ainda deixa consultar com
`payload_json:campo::tipo`. As colunas extraidas abaixo sao atalho para o que ja se usa hoje; o
payload inteiro continua disponivel.

POR QUE vence_em USA to_timestamp E OS OUTROS NAO
`criado_em` ja e timestamp na bronze (o -03:00 do CSV foi honrado na ingestao). `vence_em` nao: ele
vive DENTRO do JSON, entao chega como texto ISO com offset explicito e precisa de to_timestamp com o
padrao que le o offset -- sem isso o vencimento sairia 3 horas deslocado.

LGPD
O payload nao carrega dado pessoal hoje: segmento, uf, de, para, motivo, valor_centavos, gateway_id.
`comentario` e texto livre do cliente; num sistema real pode vazar nome ou telefone. Fica porque
alimenta a analise de idas e voltas na homologacao -- e e ponto de revisao quando a API entrar no ar.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

from utilities.maquina_de_estados import (
    ATORES,
    ENTIDADES,
    ESTADOS,
    TIPOS_EVENTO,
    TIPOS_PAGAMENTO,
    chaves_de_transicao,
    lista_sql,
)

CHAVE = "id_evento"

# ISO 8601 com offset explicito: 2024-03-26T11:45:37-03:00
FORMATO_ISO = "yyyy-MM-dd'T'HH:mm:ssXXX"

DIAS_SEMANA = ("Domingo", "Segunda", "Terça", "Quarta", "Quinta", "Sexta", "Sábado")


@dp.materialized_view(
    name="eventos",
    comment="Historico de eventos de projeto e cliente. payload em VARIANT, com os campos mais usados extraidos.",
)
@dp.expect_all_or_fail(
    {
        "id_evento_preenchido": "id_evento IS NOT NULL",
        "seq_preenchida": "seq IS NOT NULL",
        "entidade_id_preenchido": "entidade_id IS NOT NULL",
        "criado_em_preenchido": "criado_em IS NOT NULL",
        "entidade_conhecida": f"entidade IN ({lista_sql(ENTIDADES)})",
        "tipo_evento_conhecido": f"tipo_evento IN ({lista_sql(TIPOS_EVENTO)})",
        # Ator errado e recusado pela API mesmo em transicao valida; na silver isso tem de estourar.
        "ator_conhecido": f"ator IN ({lista_sql(ATORES)})",
        # O estado de destino de uma transicao PRECISA existir na maquina de estados.
        "estado_para_na_maquina_de_estados":
            f"tipo_evento <> 'estado_alterado' OR estado_para IN ({lista_sql(ESTADOS)})",
        "tipo_pagamento_conhecido":
            f"tipo_pagamento IS NULL OR tipo_pagamento IN ({lista_sql(TIPOS_PAGAMENTO)})",
        # Cobranca de valor zero ou negativo nao existe no negocio.
        "valor_positivo_quando_existe": "valor IS NULL OR valor > 0",
        "payload_e_json_valido": "payload_json IS NOT NULL",
    }
)
@dp.expect_all(
    {
        # Warn e nao fail: uma transicao fora da especificacao e um bug da API, e queremos VER quanto
        # do historico ficou inconsistente antes de decidir o que fazer -- nao perder o historico.
        "transicao_valida": "transicao_valida",
    }
)
def eventos():
    bronze = spark.read.table("bronze.eventos")

    # Reprocessamento traz o mesmo id_evento de novo; fica uma linha por evento.
    ultima = Window.partitionBy(CHAVE).orderBy(F.col("seq").desc_nulls_last())

    dia_semana = F.element_at(F.array(*[F.lit(d) for d in DIAS_SEMANA]), F.dayofweek(F.col("criado_em")))

    chave_transicao = F.when(
        F.col("tipo_evento") == F.lit("estado_alterado"),
        F.concat(
            F.coalesce(F.col("estado_de"), F.lit("")),
            F.lit(">"),
            F.coalesce(F.col("estado_para"), F.lit("")),
            F.lit("|"),
            F.col("ator"),
        ),
    )

    return (
        bronze.withColumn("_rn", F.row_number().over(ultima))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("id_evento"),
            F.col("seq"),
            F.col("entidade"),
            F.col("entidade_id"),
            F.col("tipo_evento"),
            F.col("versao_schema"),
            F.col("ator"),
            F.col("request_id"),
            F.col("criado_em"),
            F.col("payload"),
        )
        .withColumn("payload_json", F.expr("parse_json(payload)"))
        .drop("payload")
        # Atalhos para o que se consulta todo dia. O payload inteiro continua em payload_json.
        .withColumn("estado_de", F.expr("payload_json:de::string"))
        .withColumn("estado_para", F.expr("payload_json:para::string"))
        .withColumn("motivo", F.expr("payload_json:motivo::string"))
        .withColumn("comentario", F.expr("payload_json:comentario::string"))
        .withColumn("versao_proposta", F.expr("payload_json:versao::int"))
        .withColumn("tipo_pagamento", F.expr("payload_json:tipo::string"))
        .withColumn("gateway_id", F.expr("payload_json:gateway_id::string"))
        .withColumn("segmento", F.expr("payload_json:segmento::string"))
        .withColumn("uf", F.expr("payload_json:uf::string"))
        .withColumn(
            "valor",
            (F.expr("payload_json:valor_centavos::decimal(12,0)") / F.lit(100)).cast("decimal(10,2)"),
        )
        .withColumn(
            "vence_em",
            F.to_timestamp(F.expr("payload_json:vence_em::string"), FORMATO_ISO),
        )
        .withColumn("data", F.to_date(F.col("criado_em")))
        .withColumn("ano_mes", F.date_format(F.col("criado_em"), "yyyy-MM"))
        .withColumn("hora", F.hour(F.col("criado_em")))
        .withColumn("dia_semana_num", F.dayofweek(F.col("criado_em")))
        .withColumn("dia_semana", dia_semana)
        .withColumn("chave_transicao", chave_transicao)
        .withColumn(
            "transicao_valida",
            F.col("chave_transicao").isNull() | F.col("chave_transicao").isin(*chaves_de_transicao()),
        )
    )
