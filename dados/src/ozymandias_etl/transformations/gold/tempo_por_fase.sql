-- gold.tempo_por_fase -- uma linha por PASSAGEM de um projeto por um estado. Base de Operacoes.
--
-- POR QUE POR PASSAGEM E NAO POR PROJETO
-- Um projeto reprovado na homologacao volta para em_desenvolvimento e passa por ele duas vezes. Somar
-- as duas num numero so esconderia o retrabalho; tirar a media por projeto misturaria projetos com uma
-- e com tres voltas. Cada passagem e uma linha, numerada por numero_passagem.
--
-- COMO A SAIDA E MEDIDA
-- O projeto sai de um estado quando entra no proximo: saiu_em e o criado_em do evento seguinte do
-- mesmo projeto (lead ordenado por criado_em e seq, que desempata eventos no mesmo instante).
--
-- POR QUE NADA DE current_date()
-- Os dados sao uma simulacao que para em 23/09/2026. "Hoje" e a data de referencia =
-- max(criado_em) de silver.eventos; com current_date() os dias de um projeto aberto cresceriam a cada
-- execucao sem nenhum fato novo. Quem ainda esta no estado (em_aberto) conta ate essa data.
--
-- POR QUE entregue E encerrado NAO ENTRAM
-- Sao terminais: o relogio nao corre neles, e "dias em entregue" cresceria para sempre. Sem eles, as
-- passagens em aberto sao exatamente os 32 projetos em andamento.
--
-- MEDIA POR ESTADO
-- Para "dias medios por estado", use as passagens encerradas (em_aberto = false): a passagem aberta
-- ainda nao terminou e puxaria a media para baixo ou para cima conforme a data de referencia.

CREATE MATERIALIZED VIEW gold.tempo_por_fase (
  id_projeto STRING COMMENT 'Projeto que passou pelo estado.',
  estado STRING COMMENT 'Estado da maquina de estados em que o projeto ficou.',
  ordem_estado INT COMMENT 'Ordem do estado na jornada (1 = solicitado ... 7 = aguardando_pagamento_final), para ordenar graficos.',
  fase INT COMMENT 'Fase da jornada que o cliente ve, de 1 a 6 (tabela "As 6 fases" do README).',
  nome_fase STRING COMMENT 'Nome da fase: Solicitação, Proposta, Sinal de 50%, Desenvolvimento, Homologação, Entrega final.',
  numero_passagem INT COMMENT 'Qual passagem do projeto por este estado: 1 = primeira vez, 2 = voltou uma vez, e assim por diante.',
  entrou_em TIMESTAMP COMMENT 'Instante em que o projeto entrou no estado (UTC).',
  saiu_em TIMESTAMP COMMENT 'Instante em que o projeto saiu do estado (UTC). Nulo se ainda esta nele.',
  data_entrada DATE COMMENT 'Data de entrada no estado, horario de Brasilia.',
  dias_no_estado DECIMAL(10,2) COMMENT 'Dias corridos fracionarios no estado. Se ainda esta nele, conta ate a data de referencia. Para media por estado, filtre em_aberto = false.',
  em_aberto BOOLEAN COMMENT 'Verdadeiro se o projeto ainda esta neste estado na data de referencia.',
  data_referencia TIMESTAMP COMMENT 'Ultimo evento registrado (max criado_em de silver.eventos). E o "hoje" dos dados.',
  id_servico STRING COMMENT 'Servico do projeto.',
  nome_servico STRING COMMENT 'Nome do servico do projeto.',
  tipo_servico_nome STRING COMMENT 'Tipo do servico para exibicao: RPA ou Sob demanda.',
  categoria STRING COMMENT 'Categoria do servico.',
  complexidade STRING COMMENT 'Complexidade do projeto: baixa, media, alta.',
  empresa STRING COMMENT 'Empresa cliente (B2B; nao e dado pessoal).'
)
COMMENT 'Uma linha por passagem de um projeto por um estado nao terminal, com entrada, saida e dias no estado. Base do dashboard de Operacoes.'
AS
WITH referencia AS (
  SELECT max(criado_em) AS data_referencia FROM silver.eventos
),
transicoes AS (
  SELECT
    entidade_id AS id_projeto,
    estado_para AS estado,
    criado_em AS entrou_em,
    lead(criado_em) OVER (PARTITION BY entidade_id ORDER BY criado_em, seq) AS saiu_em
  FROM silver.eventos
  WHERE entidade = 'projeto' AND tipo_evento = 'estado_alterado'
)
SELECT
  t.id_projeto,
  t.estado,
  CAST(CASE t.estado
    WHEN 'solicitado' THEN 1
    WHEN 'proposta_enviada' THEN 2
    WHEN 'revisao_solicitada' THEN 3
    WHEN 'aguardando_sinal' THEN 4
    WHEN 'em_desenvolvimento' THEN 5
    WHEN 'em_homologacao' THEN 6
    WHEN 'aguardando_pagamento_final' THEN 7
  END AS INT) AS ordem_estado,
  CAST(CASE t.estado
    WHEN 'solicitado' THEN 1
    WHEN 'proposta_enviada' THEN 2
    WHEN 'revisao_solicitada' THEN 2
    WHEN 'aguardando_sinal' THEN 3
    WHEN 'em_desenvolvimento' THEN 4
    WHEN 'em_homologacao' THEN 5
    WHEN 'aguardando_pagamento_final' THEN 6
  END AS INT) AS fase,
  CASE t.estado
    WHEN 'solicitado' THEN 'Solicitação'
    WHEN 'proposta_enviada' THEN 'Proposta'
    WHEN 'revisao_solicitada' THEN 'Proposta'
    WHEN 'aguardando_sinal' THEN 'Sinal de 50%'
    WHEN 'em_desenvolvimento' THEN 'Desenvolvimento'
    WHEN 'em_homologacao' THEN 'Homologação'
    WHEN 'aguardando_pagamento_final' THEN 'Entrega final'
  END AS nome_fase,
  CAST(row_number() OVER (PARTITION BY t.id_projeto, t.estado ORDER BY t.entrou_em) AS INT) AS numero_passagem,
  t.entrou_em,
  t.saiu_em,
  to_date(t.entrou_em) AS data_entrada,
  CAST((unix_timestamp(coalesce(t.saiu_em, r.data_referencia)) - unix_timestamp(t.entrou_em)) / 86400 AS DECIMAL(10,2)) AS dias_no_estado,
  t.saiu_em IS NULL AS em_aberto,
  r.data_referencia,
  p.id_servico,
  s.nome_servico,
  CASE s.tipo_servico WHEN 'rpa' THEN 'RPA' WHEN 'sob_demanda' THEN 'Sob demanda' END AS tipo_servico_nome,
  s.categoria,
  p.complexidade,
  c.empresa
FROM transicoes t
CROSS JOIN referencia r
LEFT JOIN silver.projetos p ON p.id_projeto = t.id_projeto
LEFT JOIN silver.servicos s ON s.id_servico = p.id_servico
LEFT JOIN silver.clientes c ON c.id_cliente = p.id_cliente
WHERE t.estado NOT IN ('entregue', 'encerrado')
