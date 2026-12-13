-- gold.projetos_detalhados -- um projeto por linha, com o funil contado pelo HISTORICO.
--
-- POR QUE O FUNIL VEM DE silver.eventos E NAO DE estado_atual
-- estado_atual so diz onde o projeto parou. Um projeto entregue passou pela proposta, pelo sinal e
-- pela homologacao, mas estado_atual = 'entregue' nao conta nada disso. Um projeto "chegou" a um estado
-- se existe evento estado_alterado com estado_para = esse estado, em qualquer momento.
--
-- POR QUE TRES COLUNAS DE VALOR
-- valor proposto, valor fechado e valor recebido sao perguntas diferentes e somam numeros diferentes.
-- Cada um tem coluna propria para nenhum grafico chamar um pelo nome do outro:
--   valor_proposto  valor_proposta de quem recebeu proposta
--   valor_fechado   valor_proposta de quem pagou o sinal (chegou a em_desenvolvimento)
--   valor recebido  caixa; mora em gold.pagamentos_detalhados, no mes da confirmacao
--
-- POR QUE recusado EXCLUI QUEM PAGOU O SINAL
-- Recusa e o cliente dizer nao a proposta. 16 projetos foram encerrados pelo admin DEPOIS do
-- desenvolvimento: sao cancelamento de projeto em andamento, nao recusa de preco. Contar esses 16
-- inflaria a taxa de recusa em cerca de 2,7 pontos em todas as faixas de preco.
--
-- POR QUE AS COLUNAS DE EXIBICAO (canal, tipo_servico_nome) SAEM PRONTAS
-- O dashboard mostra "Indicação" e "Sob demanda"; a silver guarda 'indicacao' e 'sob_demanda'. Traduzir
-- aqui uma vez evita quatro dashboards com quatro CASE diferentes.
--
-- FUSO
-- data_solicitacao, ano_mes e dia_semana vem prontos da silver, calculados no fuso de Brasilia. O
-- warehouse dos dashboards roda em UTC: por isso nenhum dashboard deriva data de timestamp.

CREATE MATERIALIZED VIEW gold.projetos_detalhados (
  id_projeto STRING COMMENT 'Identificador do projeto. Uma linha por projeto.',
  titulo STRING COMMENT 'Titulo do projeto informado pelo cliente.',
  canal_origem STRING COMMENT 'Canal de aquisicao, codigo: indicacao, linkedin, site, evento.',
  canal STRING COMMENT 'Canal de aquisicao para exibicao: Indicação, LinkedIn, Site, Evento.',
  complexidade STRING COMMENT 'Complexidade do projeto: baixa, media, alta. Proposta de complexidade alta costuma sair acima do preco base.',
  id_servico STRING COMMENT 'Identificador do servico do catalogo.',
  nome_servico STRING COMMENT 'Nome do servico do catalogo.',
  tipo_servico STRING COMMENT 'Tipo de servico, codigo: rpa ou sob_demanda.',
  tipo_servico_nome STRING COMMENT 'Tipo de servico para exibicao: RPA ou Sob demanda.',
  categoria STRING COMMENT 'Categoria do servico (ex.: RPA web, Integração, IA).',
  id_cliente STRING COMMENT 'Identificador do cliente. Sem dado pessoal.',
  empresa STRING COMMENT 'Nome da empresa cliente (negocio B2B; nao e dado pessoal).',
  segmento STRING COMMENT 'Segmento de mercado da empresa cliente.',
  uf STRING COMMENT 'Sigla da UF do cliente.',
  regiao STRING COMMENT 'Regiao do Brasil do cliente, pela API do IBGE.',
  valor_proposta DECIMAL(10,2) COMMENT 'Valor da proposta mais recente, em reais. Nulo se o projeto nao recebeu proposta.',
  valor_proposto DECIMAL(10,2) COMMENT 'Valor proposto, em reais: valor_proposta de quem recebeu proposta. Somar para "valor proposto".',
  valor_fechado DECIMAL(10,2) COMMENT 'Valor fechado (vendido), em reais: valor_proposta de quem pagou o sinal. Nulo se nao fechou. Somar para "valor fechado"; ticket medio = soma de valor_fechado / numero de projetos fechados.',
  razao_preco_base DECIMAL(10,4) COMMENT 'valor_proposta / preco_base do servico. 1,10 = proposta 10% acima da tabela. Mistura preco e complexidade.',
  faixa_razao_preco STRING COMMENT 'Faixa de razao_preco_base: < 0,95; 0,95–1,05; 1,05–1,20; > 1,20. Nulo sem proposta.',
  ordem_faixa_razao_preco INT COMMENT 'Ordem de exibicao da faixa_razao_preco (1 a 4).',
  numero_revisoes BIGINT COMMENT 'Quantas revisoes de proposta o projeto teve.',
  estado_atual STRING COMMENT 'Estado em que o projeto esta hoje. NAO usar para funil: use os marcadores do historico.',
  motivo_encerramento STRING COMMENT 'Motivo do encerramento (preco, prazo, escopo...). Preenchido so para projetos encerrados.',
  em_andamento BOOLEAN COMMENT 'Verdadeiro se o projeto ainda nao esta em estado terminal (entregue ou encerrado).',
  data_solicitacao DATE COMMENT 'Data da solicitacao, horario de Brasilia.',
  ano_mes STRING COMMENT 'Ano e mes da solicitacao (yyyy-MM), horario de Brasilia.',
  dia_semana STRING COMMENT 'Dia da semana da solicitacao, em portugues, horario de Brasilia.',
  dia_semana_num INT COMMENT 'Dia da semana da solicitacao: 1 = domingo ... 7 = sabado.',
  recebeu_proposta BOOLEAN COMMENT 'Funil pelo historico: o projeto chegou a proposta_enviada em algum momento.',
  aprovou_proposta BOOLEAN COMMENT 'Funil pelo historico: o cliente aprovou uma proposta (chegou a aguardando_sinal).',
  fechado BOOLEAN COMMENT 'Funil pelo historico: pagou o sinal de 50% (chegou a em_desenvolvimento). E o que conta como venda.',
  chegou_homologacao BOOLEAN COMMENT 'Funil pelo historico: chegou a em_homologacao.',
  entregue BOOLEAN COMMENT 'Funil pelo historico: chegou a entregue.',
  encerrado BOOLEAN COMMENT 'Funil pelo historico: foi encerrado (por recusa do cliente ou pelo admin).',
  recusado BOOLEAN COMMENT 'Recebeu proposta, foi encerrado e NAO pagou o sinal. Taxa de recusa = contagem de recusado / contagem de recebeu_proposta. Nao inclui os encerrados depois do desenvolvimento.',
  reprovacoes_homologacao INT COMMENT 'Quantas vezes o projeto voltou de em_homologacao para em_desenvolvimento (reprovacao do cliente).',
  data_entrega DATE COMMENT 'Data da entrega, horario de Brasilia. Nulo se nao foi entregue.',
  lead_time_dias DECIMAL(10,2) COMMENT 'Dias corridos (fracionarios) da solicitacao ate a entrega. Nulo se nao foi entregue.'
)
COMMENT 'Um projeto por linha com servico, cliente, valores e funil contado pelo historico de eventos. Base dos dashboards Comercial e Pricing.'
AS
WITH transicoes AS (
  SELECT entidade_id AS id_projeto, estado_de, estado_para, criado_em
  FROM silver.eventos
  WHERE entidade = 'projeto' AND tipo_evento = 'estado_alterado'
),
marcadores AS (
  SELECT
    id_projeto,
    max(estado_para = 'proposta_enviada') AS recebeu_proposta,
    max(estado_para = 'aguardando_sinal') AS aprovou_proposta,
    max(estado_para = 'em_desenvolvimento') AS fechado,
    max(estado_para = 'em_homologacao') AS chegou_homologacao,
    max(estado_para = 'entregue') AS entregue,
    max(estado_para = 'encerrado') AS encerrado,
    count_if(estado_de = 'em_homologacao' AND estado_para = 'em_desenvolvimento') AS reprovacoes_homologacao,
    min(CASE WHEN estado_para = 'entregue' THEN criado_em END) AS entregue_em
  FROM transicoes
  GROUP BY id_projeto
)
SELECT
  p.id_projeto,
  p.titulo,
  p.canal_origem,
  CASE p.canal_origem
    WHEN 'indicacao' THEN 'Indicação'
    WHEN 'linkedin' THEN 'LinkedIn'
    WHEN 'site' THEN 'Site'
    WHEN 'evento' THEN 'Evento'
  END AS canal,
  p.complexidade,
  p.id_servico,
  s.nome_servico,
  s.tipo_servico,
  CASE s.tipo_servico WHEN 'rpa' THEN 'RPA' WHEN 'sob_demanda' THEN 'Sob demanda' END AS tipo_servico_nome,
  s.categoria,
  p.id_cliente,
  c.empresa,
  c.segmento,
  c.uf,
  c.regiao,
  p.valor_proposta,
  CASE WHEN coalesce(m.recebeu_proposta, false) THEN p.valor_proposta END AS valor_proposto,
  CASE WHEN coalesce(m.fechado, false) THEN p.valor_proposta END AS valor_fechado,
  p.razao_preco_base,
  CASE
    WHEN p.razao_preco_base IS NULL THEN NULL
    WHEN p.razao_preco_base < 0.95 THEN '< 0,95'
    WHEN p.razao_preco_base <= 1.05 THEN '0,95–1,05'
    WHEN p.razao_preco_base <= 1.20 THEN '1,05–1,20'
    ELSE '> 1,20'
  END AS faixa_razao_preco,
  CAST(CASE
    WHEN p.razao_preco_base IS NULL THEN NULL
    WHEN p.razao_preco_base < 0.95 THEN 1
    WHEN p.razao_preco_base <= 1.05 THEN 2
    WHEN p.razao_preco_base <= 1.20 THEN 3
    ELSE 4
  END AS INT) AS ordem_faixa_razao_preco,
  p.numero_revisoes,
  p.estado_atual,
  p.motivo_encerramento,
  p.projeto_em_andamento AS em_andamento,
  p.data AS data_solicitacao,
  p.ano_mes,
  p.dia_semana,
  CAST(p.dia_semana_num AS INT) AS dia_semana_num,
  coalesce(m.recebeu_proposta, false) AS recebeu_proposta,
  coalesce(m.aprovou_proposta, false) AS aprovou_proposta,
  coalesce(m.fechado, false) AS fechado,
  coalesce(m.chegou_homologacao, false) AS chegou_homologacao,
  coalesce(m.entregue, false) AS entregue,
  coalesce(m.encerrado, false) AS encerrado,
  coalesce(m.recebeu_proposta AND m.encerrado AND NOT m.fechado, false) AS recusado,
  CAST(coalesce(m.reprovacoes_homologacao, 0) AS INT) AS reprovacoes_homologacao,
  to_date(m.entregue_em) AS data_entrega,
  CAST((unix_timestamp(m.entregue_em) - unix_timestamp(p.data_solicitacao)) / 86400 AS DECIMAL(10,2)) AS lead_time_dias
FROM silver.projetos p
LEFT JOIN marcadores m ON m.id_projeto = p.id_projeto
LEFT JOIN silver.servicos s ON s.id_servico = p.id_servico
LEFT JOIN silver.clientes c ON c.id_cliente = p.id_cliente
