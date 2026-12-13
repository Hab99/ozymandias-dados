"""A maquina de estados do Ozymandias, como DADO.

POR QUE ESTE ARQUIVO EXISTE
O README diz, sobre a tabela de transicoes: "A tabela mora no codigo como dado (um dicionario de
transicoes), nao espalhada em ifs" e "cada linha vira um teste". Este modulo e essa tabela. Ele e
importado por `projetos.py` (para validar `estado_atual`) e por `eventos.py` (para validar cada
transicao do historico, inclusive o ator).

Nao e uma transformacao: nao declara nenhuma tabela. Por isso vive em utilities/ e nao em
transformations/ -- o pipeline avalia todo arquivo sob transformations/ procurando dataset, e a
convencao do projeto e um arquivo por tabela ali. utilities/ e o lugar que o template reserva para
modulo importavel, e o root do pipeline esta no sys.path.
"""

# Os 9 estados da jornada de 6 fases.
ESTADOS = (
    "solicitado",
    "proposta_enviada",
    "revisao_solicitada",
    "aguardando_sinal",
    "em_desenvolvimento",
    "em_homologacao",
    "aguardando_pagamento_final",
    "entregue",
    "encerrado",
)

ESTADOS_TERMINAIS = ("entregue", "encerrado")

# (de, para, ator). `de` vazio e a criacao do projeto, que nao tem estado anterior.
# Ator errado e recusado mesmo com a transicao valida -- por isso o ator faz parte da chave.
TRANSICOES = (
    ("", "solicitado", "cliente"),
    ("solicitado", "proposta_enviada", "admin"),
    ("proposta_enviada", "aguardando_sinal", "cliente"),
    ("proposta_enviada", "revisao_solicitada", "cliente"),
    ("proposta_enviada", "encerrado", "cliente"),
    ("revisao_solicitada", "proposta_enviada", "admin"),
    ("aguardando_sinal", "em_desenvolvimento", "gateway"),
    ("aguardando_sinal", "revisao_solicitada", "sistema"),
    ("em_desenvolvimento", "em_homologacao", "admin"),
    ("em_homologacao", "em_desenvolvimento", "cliente"),
    ("em_homologacao", "aguardando_pagamento_final", "cliente"),
    ("aguardando_pagamento_final", "entregue", "gateway"),
    # "qualquer nao terminal -> encerrado, admin (com motivo)"
    *(
        (estado, "encerrado", "admin")
        for estado in ESTADOS
        if estado not in ESTADOS_TERMINAIS
    ),
)


def chaves_de_transicao():
    """As transicoes como lista de strings, para comparar dentro do Spark com um `isin`.

    Concatenar e mais simples e mais rapido que um join com uma tabela de 20 linhas ou uma cadeia de
    ORs, e mantem a especificacao legivel acima.
    """
    return sorted({f"{de}>{para}|{ator}" for de, para, ator in TRANSICOES})


# Valores de dominio que a bronze precisa respeitar.
CANAIS_ORIGEM = ("indicacao", "linkedin", "site", "evento")
COMPLEXIDADES = ("baixa", "media", "alta")
ATORES = ("cliente", "admin", "gateway", "sistema")
ENTIDADES = ("projeto", "cliente")
TIPOS_EVENTO = (
    "cliente_cadastrado",
    "estado_alterado",
    "pagamento_gerado",
    "pagamento_confirmado",
    "pagamento_vencido",
)
TIPOS_PAGAMENTO = ("sinal", "final")


def lista_sql(valores):
    """('a', 'b') -> "'a', 'b'" -- para montar um IN (...) dentro de uma expectation."""
    return ", ".join(f"'{v}'" for v in valores)
