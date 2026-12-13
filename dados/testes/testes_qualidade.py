# Databricks notebook source
# MAGIC %md
# MAGIC # Testes de qualidade da silver
# MAGIC
# MAGIC Roda depois do pipeline, como segunda tarefa do Job "Pipeline Ozymandias".
# MAGIC
# MAGIC **Por que existir se a silver ja tem expectations?** Expectation e regra de LINHA: olha uma
# MAGIC linha de uma tabela e responde sim ou nao. Os testes daqui olham o CONJUNTO -- unicidade de
# MAGIC chave, soma de uma tabela contra soma de outra, o estado atual de um projeto contra o ultimo
# MAGIC evento do seu historico. Nenhuma dessas perguntas cabe numa expectation.
# MAGIC
# MAGIC Cada teste e uma consulta que **conta linhas com problema**. Zero (ou abaixo do limite) passa.
# MAGIC Se algum falhar, o notebook mostra a tabela de resultados e estoura `AssertionError`, o que
# MAGIC reprova a tarefa no Job.

# COMMAND ----------

dbutils.widgets.text("catalogo", "ozymandias_v1", "Catalogo")
catalogo = dbutils.widgets.get("catalogo")

# O mesmo ajuste do pipeline: sem ele, date() e hour() respondem em UTC e qualquer teste que envolva
# dia ou hora mediria 3 horas deslocado.
spark.conf.set("spark.sql.session.timeZone", "America/Sao_Paulo")
spark.sql("USE CATALOG " + catalogo)

print("catalogo........: " + catalogo)
print("fuso da sessao..: " + spark.conf.get("spark.sql.session.timeZone"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Os testes
# MAGIC
# MAGIC `limite` e o maximo de linhas com problema aceito. Quase sempre 0; a excecao e a taxa de projeto
# MAGIC de servico nao cadastrado, que o negocio tolera abaixo de 1%.

# COMMAND ----------

# (nome, descricao, consulta que devolve UMA coluna com a contagem de problemas, limite)
TESTES = [
    (
        "chave_unica_servicos",
        "silver.servicos tem no maximo uma linha por id_servico",
        """
        SELECT count(*) FROM (
          SELECT id_servico FROM silver.servicos GROUP BY id_servico HAVING count(*) > 1
        )
        """,
        0,
    ),
    (
        "chave_unica_clientes",
        "silver.clientes tem no maximo uma linha por id_cliente",
        """
        SELECT count(*) FROM (
          SELECT id_cliente FROM silver.clientes GROUP BY id_cliente HAVING count(*) > 1
        )
        """,
        0,
    ),
    (
        "chave_unica_projetos",
        "silver.projetos tem no maximo uma linha por id_projeto",
        """
        SELECT count(*) FROM (
          SELECT id_projeto FROM silver.projetos GROUP BY id_projeto HAVING count(*) > 1
        )
        """,
        0,
    ),
    (
        "chave_unica_eventos",
        "silver.eventos tem no maximo uma linha por id_evento (reprocessar nao duplica)",
        """
        SELECT count(*) FROM (
          SELECT id_evento FROM silver.eventos GROUP BY id_evento HAVING count(*) > 1
        )
        """,
        0,
    ),
    (
        "chave_unica_pagamentos",
        "silver.pagamentos tem no maximo uma linha por gateway_id",
        """
        SELECT count(*) FROM (
          SELECT gateway_id FROM silver.pagamentos GROUP BY gateway_id HAVING count(*) > 1
        )
        """,
        0,
    ),
    (
        "chave_unica_precos_concorrentes",
        "a chave inclui data_coleta: e serie trimestral, nao um preco por concorrente",
        """
        SELECT count(*) FROM (
          SELECT id_servico, nome_concorrente, data_coleta
          FROM silver.precos_concorrentes
          GROUP BY id_servico, nome_concorrente, data_coleta
          HAVING count(*) > 1
        )
        """,
        0,
    ),
    (
        "pagamento_fecha_por_projeto",
        "em cada projeto entregue, sinal confirmado + final confirmado = valor da proposta",
        # POR PROJETO, e nao por soma global. Comparar sum(final) com sum(proposta)/2 no catalogo
        # inteiro passa mesmo com erro: um projeto cobrado a menos se cancela contra outro cobrado a
        # mais, e o total continua fechando. Este teste conta os projetos que nao fecham, um por um.
        """
        WITH pagos AS (
          SELECT id_projeto,
                 sum(CASE WHEN tipo_pagamento = 'sinal' AND status = 'confirmado'
                          THEN valor ELSE 0 END) AS sinal,
                 sum(CASE WHEN tipo_pagamento = 'final' AND status = 'confirmado'
                          THEN valor ELSE 0 END) AS final
          FROM silver.pagamentos
          GROUP BY id_projeto
        )
        SELECT count(*)
        FROM silver.projetos j
        LEFT JOIN pagos p USING (id_projeto)
        WHERE j.estado_atual = 'entregue'
          AND coalesce(p.sinal, 0) + coalesce(p.final, 0) <> j.valor_proposta
        """,
        0,
    ),
    (
        "projetos_de_servico_nao_cadastrado_abaixo_de_1pct",
        "projeto apontando para servico fora do catalogo fica abaixo de 1% do total",
        """
        SELECT count(*) FROM (
          SELECT sum(CASE WHEN NOT servico_cadastrado THEN 1 ELSE 0 END) / count(*) AS taxa
          FROM silver.projetos
        ) WHERE taxa >= 0.01
        """,
        0,
    ),
    (
        "eventos_de_projeto_existente",
        "todo evento de entidade 'projeto' aponta para um projeto que existe",
        """
        SELECT count(*)
        FROM silver.eventos e
        LEFT JOIN silver.projetos p ON p.id_projeto = e.entidade_id
        WHERE e.entidade = 'projeto' AND p.id_projeto IS NULL
        """,
        0,
    ),
    (
        "motivo_encerramento_se_e_so_se_encerrado",
        "motivo de encerramento existe exatamente nos projetos encerrados",
        """
        SELECT count(*)
        FROM silver.projetos
        WHERE (motivo_encerramento IS NOT NULL) <> (estado_atual = 'encerrado')
        """,
        0,
    ),
    (
        "transicoes_dentro_da_maquina_de_estados",
        "toda transicao do historico (de, para, ator) esta na especificacao do README",
        "SELECT count(*) FROM silver.eventos WHERE NOT transicao_valida",
        0,
    ),
    (
        "estado_atual_bate_com_o_historico",
        "o estado_atual do projeto e o destino do seu ultimo evento de transicao",
        """
        WITH ultimo AS (
          SELECT entidade_id AS id_projeto, estado_para,
                 row_number() OVER (PARTITION BY entidade_id ORDER BY seq DESC) AS rn
          FROM silver.eventos
          WHERE tipo_evento = 'estado_alterado'
        )
        SELECT count(*)
        FROM silver.projetos p
        JOIN ultimo u ON u.id_projeto = p.id_projeto AND u.rn = 1
        WHERE p.estado_atual <> u.estado_para
        """,
        0,
    ),
    (
        "pagamento_confirmado_tem_data",
        "status 'confirmado' implica data de confirmacao, e vice-versa",
        """
        SELECT count(*)
        FROM silver.pagamentos
        WHERE (status = 'confirmado') <> (confirmado_em IS NOT NULL)
        """,
        0,
    ),
    (
        "todo_cliente_tem_regiao",
        "nenhum cliente perde a regiao no join com bronze.estados_ibge",
        "SELECT count(*) FROM silver.clientes WHERE regiao IS NULL",
        0,
    ),
]

# COMMAND ----------

from pyspark.sql import Row

resultados = []
for nome, descricao, consulta, limite in TESTES:
    problemas = spark.sql(consulta).collect()[0][0] or 0
    resultados.append(
        Row(
            teste=nome,
            descricao=descricao,
            problemas=int(problemas),
            limite=limite,
            status="PASSOU" if problemas <= limite else "FALHOU",
        )
    )

display(spark.createDataFrame(resultados))

# COMMAND ----------

falhas = [r for r in resultados if r.status == "FALHOU"]
if falhas:
    detalhe = "\n".join(
        "  - {}: {} problema(s), limite {} | {}".format(r.teste, r.problemas, r.limite, r.descricao)
        for r in falhas
    )
    raise AssertionError(
        "{} de {} testes de qualidade falharam:\n{}".format(len(falhas), len(resultados), detalhe)
    )

print("OK: {} testes de qualidade passaram.".format(len(resultados)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Metricas de referencia
# MAGIC
# MAGIC Nao sao testes: e o retrato da silver para comparar entre execucoes. Se um numero daqui mudar
# MAGIC sem ninguem ter mexido no codigo, foi a bronze que mudou.

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT 'silver.servicos' AS tabela, count(*) AS linhas FROM silver.servicos
        UNION ALL SELECT 'silver.clientes', count(*) FROM silver.clientes
        UNION ALL SELECT 'silver.projetos', count(*) FROM silver.projetos
        UNION ALL SELECT 'silver.precos_concorrentes', count(*) FROM silver.precos_concorrentes
        UNION ALL SELECT 'silver.eventos', count(*) FROM silver.eventos
        UNION ALL SELECT 'silver.pagamentos', count(*) FROM silver.pagamentos
        ORDER BY tabela
        """
    )
)

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT 'clientes com pronome de tratamento no cadastro' AS metrica,
               cast(count_if(nome_tinha_pronome) AS string) AS valor
        FROM silver.clientes
        UNION ALL
        SELECT 'precos de concorrente suspeitos (< 60% do nosso)',
               cast(count_if(preco_suspeito) AS string)
        FROM silver.precos_concorrentes
        UNION ALL
        SELECT 'soma das propostas', format_number(sum(valor_proposta), 2)
        FROM silver.projetos
        UNION ALL
        SELECT 'soma das propostas entregues', format_number(sum(valor_proposta), 2)
        FROM silver.projetos WHERE estado_atual = 'entregue'
        UNION ALL
        SELECT 'sinal confirmado', format_number(sum(valor), 2)
        FROM silver.pagamentos WHERE tipo_pagamento = 'sinal' AND status = 'confirmado'
        UNION ALL
        SELECT 'pagamento final confirmado', format_number(sum(valor), 2)
        FROM silver.pagamentos WHERE tipo_pagamento = 'final' AND status = 'confirmado'
        UNION ALL
        SELECT 'cobrancas pendentes', cast(count_if(status = 'pendente') AS string)
        FROM silver.pagamentos
        UNION ALL
        SELECT 'cobrancas vencidas', cast(count_if(status = 'vencido') AS string)
        FROM silver.pagamentos
        UNION ALL
        SELECT 'dias medios para pagar', cast(round(avg(dias_para_pagar), 1) AS string)
        FROM silver.pagamentos WHERE status = 'confirmado'
        """
    )
)

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT regiao, count(*) AS clientes
        FROM silver.clientes
        GROUP BY regiao
        ORDER BY clientes DESC
        """
    )
)
