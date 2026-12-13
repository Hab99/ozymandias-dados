-- gold.pagamentos_detalhados -- uma linha por cobranca do gateway, pronta para o Financeiro.
--
-- POR QUE "RECEBIDO" E NO MES DA CONFIRMACAO
-- Caixa entra quando o gateway confirma, nao quando a cobranca e gerada. Uma cobranca gerada em marco e
-- paga em abril e receita de abril. Por isso valor_recebido so existe para status confirmado e o mes a
-- usar e ano_mes_confirmacao.
--
-- POR QUE dias_para_pagar E RECALCULADO AQUI
-- silver.pagamentos traz dias_para_pagar como datediff: diferenca de DATAS, inteira. Uma cobranca
-- gerada as 23h e paga as 8h do dia seguinte conta 1 dia. Aqui e a diferenca de instantes em dias
-- fracionarios (segundos / 86.400): a media sai 3,34 e nao 3,38.
--
-- POR QUE AS VENCIDAS NAO SOMEM QUANDO HA NOVA COBRANCA
-- Pagamento final vencido nao faz o projeto regredir: gera nova cobranca (README). 55 das 102 vencidas
-- tem uma cobranca do mesmo tipo confirmada depois. Cada cobranca continua sendo uma linha, porque o
-- vencimento aconteceu e e o que o Financeiro mede.

CREATE MATERIALIZED VIEW gold.pagamentos_detalhados (
  gateway_id STRING COMMENT 'Identificador da cobranca no gateway. Uma linha por cobranca.',
  id_projeto STRING COMMENT 'Projeto cobrado. Um projeto pode ter varias cobrancas do mesmo tipo (vencida e depois reemitida).',
  tipo_pagamento STRING COMMENT 'Tipo da cobranca, codigo: sinal ou final.',
  tipo_pagamento_nome STRING COMMENT 'Tipo da cobranca para exibicao: Sinal ou Pagamento final. Cada um vale 50% da proposta.',
  status STRING COMMENT 'Situacao da cobranca: confirmado, vencido ou pendente.',
  valor DECIMAL(10,2) COMMENT 'Valor cobrado, em reais.',
  valor_recebido DECIMAL(10,2) COMMENT 'Valor recebido (caixa), em reais: valor se confirmado, senao nulo. Somar por ano_mes_confirmacao.',
  valor_vencido DECIMAL(10,2) COMMENT 'Valor em cobranca vencida sem pagamento, em reais: valor se vencido, senao nulo.',
  gerado_em TIMESTAMP COMMENT 'Instante de geracao da cobranca (UTC). Para data e mes use data_geracao e ano_mes_geracao.',
  vence_em TIMESTAMP COMMENT 'Instante de vencimento da cobranca (UTC). Para a data use data_vencimento.',
  confirmado_em TIMESTAMP COMMENT 'Instante da confirmacao do pagamento (UTC). Nulo se nao pago.',
  vencido_em TIMESTAMP COMMENT 'Instante em que a cobranca venceu sem pagamento (UTC). Nulo se paga ou pendente.',
  pago_em_atraso BOOLEAN COMMENT 'Confirmado depois do vencimento.',
  dias_para_pagar DECIMAL(10,2) COMMENT 'Dias corridos fracionarios entre a geracao e a confirmacao. Nulo se nao pago. Media = dias medios para pagar.',
  data_geracao DATE COMMENT 'Data da geracao, horario de Brasilia.',
  ano_mes_geracao STRING COMMENT 'Mes da geracao (yyyy-MM), horario de Brasilia.',
  data_confirmacao DATE COMMENT 'Data da confirmacao, horario de Brasilia. E a data do caixa.',
  ano_mes_confirmacao STRING COMMENT 'Mes da confirmacao (yyyy-MM), horario de Brasilia. Mes a usar para valor recebido.',
  data_vencimento DATE COMMENT 'Data de vencimento, horario de Brasilia.',
  canal_origem STRING COMMENT 'Canal de aquisicao do projeto, codigo.',
  canal STRING COMMENT 'Canal de aquisicao do projeto para exibicao: Indicação, LinkedIn, Site, Evento.',
  tipo_servico STRING COMMENT 'Tipo do servico do projeto, codigo: rpa ou sob_demanda.',
  tipo_servico_nome STRING COMMENT 'Tipo do servico do projeto para exibicao: RPA ou Sob demanda.',
  regiao STRING COMMENT 'Regiao do cliente do projeto.',
  empresa STRING COMMENT 'Empresa cliente do projeto (B2B; nao e dado pessoal).'
)
COMMENT 'Uma linha por cobranca (sinal ou final) com status, valores recebido e vencido e datas prontas no horario de Brasilia. Base do dashboard Financeiro.'
AS
SELECT
  pg.gateway_id,
  pg.id_projeto,
  pg.tipo_pagamento,
  CASE pg.tipo_pagamento WHEN 'sinal' THEN 'Sinal' WHEN 'final' THEN 'Pagamento final' END AS tipo_pagamento_nome,
  pg.status,
  pg.valor,
  CASE WHEN pg.status = 'confirmado' THEN pg.valor END AS valor_recebido,
  CASE WHEN pg.status = 'vencido' THEN pg.valor END AS valor_vencido,
  pg.gerado_em,
  pg.vence_em,
  pg.confirmado_em,
  pg.vencido_em,
  pg.pago_em_atraso,
  CAST((unix_timestamp(pg.confirmado_em) - unix_timestamp(pg.gerado_em)) / 86400 AS DECIMAL(10,2)) AS dias_para_pagar,
  pg.data_geracao,
  pg.ano_mes_geracao,
  pg.data_confirmacao,
  pg.ano_mes_confirmacao,
  to_date(pg.vence_em) AS data_vencimento,
  p.canal_origem,
  CASE p.canal_origem
    WHEN 'indicacao' THEN 'Indicação'
    WHEN 'linkedin' THEN 'LinkedIn'
    WHEN 'site' THEN 'Site'
    WHEN 'evento' THEN 'Evento'
  END AS canal,
  s.tipo_servico,
  CASE s.tipo_servico WHEN 'rpa' THEN 'RPA' WHEN 'sob_demanda' THEN 'Sob demanda' END AS tipo_servico_nome,
  c.regiao,
  c.empresa
FROM silver.pagamentos pg
LEFT JOIN silver.projetos p ON p.id_projeto = pg.id_projeto
LEFT JOIN silver.servicos s ON s.id_servico = p.id_servico
LEFT JOIN silver.clientes c ON c.id_cliente = p.id_cliente
