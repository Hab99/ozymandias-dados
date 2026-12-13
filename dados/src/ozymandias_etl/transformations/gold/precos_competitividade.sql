-- gold.precos_competitividade -- uma linha por servico e coleta trimestral. Base de Pricing.
--
-- POR QUE A COLETA E A DATA E NAO O TIMESTAMP
-- Numa mesma coleta cada concorrente e registrado numa hora diferente do mesmo dia (13h02, 13h22,
-- 14h00). Agrupar pelo timestamp daria tres "coletas" por trimestre com um preco cada. A data une os
-- tres precos da mesma rodada.
--
-- POR QUE PRECO SUSPEITO FICA FORA DAS MEDIAS, MAS NAO SOME
-- Concorrente abaixo de 60% do nosso preco base e erro de coleta ou promocao (silver.precos_concorrentes
-- marca preco_suspeito). Entrar na media faria parecer que estamos caros. Ele fica fora de media, minimo
-- e maximo, mas preco_freelancer mostra o valor coletado e precos_suspeitos conta quantos houve: a
-- diretoria ve o problema em vez de ele desaparecer.
--
-- POR QUE "AGENCIAS" E TUDO QUE NAO E FREELANCER
-- Sao 3 concorrentes: duas agencias (Quantum Automação, Órbita Digital) e "Freelancer (média de
-- mercado)". Comparar com agencias e comparar com quem entrega o mesmo escopo (com sustentacao); o
-- mercado inclui o freelancer.
--
-- DIFERENCAS EM PONTOS PERCENTUAIS
-- diferenca_pct_* = (preco_base / referencia - 1) x 100. -15,7 significa 15,7% abaixo. Esta em pp, nao
-- em fracao: divida por 100 antes de aplicar formato de percentual.
--
-- POR QUE AS METRICAS DE PROPOSTA SE REPETEM EM CADA LINHA
-- Para cruzar "estamos caros?" com "o preco explica as recusas?" na mesma tabela. Sao do servico
-- inteiro, em todo o periodo: NAO some essas colunas entre coletas (use ultima_coleta = true ou max()).
-- A recusa usa a mesma regra de gold.projetos_detalhados: recebeu proposta, foi encerrado e nao pagou o
-- sinal.

CREATE MATERIALIZED VIEW gold.precos_competitividade (
  id_servico STRING COMMENT 'Servico do catalogo.',
  nome_servico STRING COMMENT 'Nome do servico.',
  tipo_servico STRING COMMENT 'Tipo de servico, codigo: rpa ou sob_demanda.',
  tipo_servico_nome STRING COMMENT 'Tipo de servico para exibicao: RPA ou Sob demanda.',
  categoria STRING COMMENT 'Categoria do servico.',
  data_coleta DATE COMMENT 'Data da coleta trimestral de precos, horario de Brasilia. Uma linha por servico e data.',
  ano_trimestre STRING COMMENT 'Trimestre da coleta (ex.: 2026-T3).',
  ultima_coleta BOOLEAN COMMENT 'Verdadeiro na coleta mais recente. Use para KPIs e tabela "hoje"; o historico serve para evolucao.',
  preco_base DECIMAL(10,2) COMMENT 'Nosso preco de tabela para o servico, em reais.',
  preco_medio_agencias DECIMAL(10,2) COMMENT 'Media do preco das duas agencias concorrentes na coleta, em reais, sem precos suspeitos.',
  preco_freelancer DECIMAL(10,2) COMMENT 'Preco coletado do Freelancer (media de mercado), em reais. Pode ser suspeito: ver freelancer_suspeito.',
  freelancer_suspeito BOOLEAN COMMENT 'O preco do freelancer nesta coleta esta abaixo de 60% do nosso preco base (erro de coleta ou promocao).',
  preco_medio_mercado DECIMAL(10,2) COMMENT 'Media de todos os concorrentes na coleta, em reais, sem precos suspeitos.',
  preco_minimo_mercado DECIMAL(10,2) COMMENT 'Menor preco entre os concorrentes na coleta, em reais, sem precos suspeitos.',
  preco_maximo_mercado DECIMAL(10,2) COMMENT 'Maior preco entre os concorrentes na coleta, em reais, sem precos suspeitos.',
  diferenca_pct_agencias DECIMAL(10,2) COMMENT 'Quanto nosso preco base fica acima (+) ou abaixo (-) da media das agencias, em pontos percentuais (10 = 10%).',
  diferenca_pct_mercado DECIMAL(10,2) COMMENT 'Quanto nosso preco base fica acima (+) ou abaixo (-) da media do mercado, em pontos percentuais (10 = 10%).',
  classificacao_preco STRING COMMENT 'MAIS_CARO_QUE_TODOS (acima do maximo do mercado), MAIS_BARATO_QUE_TODOS (abaixo do minimo) ou NA_FAIXA.',
  possui_preco_suspeito BOOLEAN COMMENT 'Algum preco desta coleta para o servico e suspeito (abaixo de 60% do preco base).',
  precos_coletados INT COMMENT 'Quantos precos de concorrentes foram coletados para o servico nesta data.',
  precos_suspeitos INT COMMENT 'Quantos precos desta coleta sao suspeitos. Somar no historico para "precos suspeitos".',
  propostas_enviadas BIGINT COMMENT 'Servico inteiro, todo o periodo: projetos que receberam proposta. Repetido em cada coleta; nao somar entre coletas.',
  recusas BIGINT COMMENT 'Servico inteiro, todo o periodo: projetos que receberam proposta, foram encerrados e nao pagaram o sinal. Repetido em cada coleta.',
  taxa_recusa_pct DECIMAL(10,2) COMMENT 'Servico inteiro: recusas / propostas_enviadas x 100, em pontos percentuais. Repetido em cada coleta.',
  encerramentos_por_preco BIGINT COMMENT 'Servico inteiro, todo o periodo: projetos encerrados com motivo preco. Repetido em cada coleta.',
  valor_fechado DECIMAL(12,2) COMMENT 'Servico inteiro, todo o periodo: soma do valor_proposta de quem pagou o sinal, em reais. Repetido em cada coleta.'
)
COMMENT 'Uma linha por servico e coleta trimestral: nosso preco contra agencias, freelancer e mercado, com recusa do servico. Base do dashboard de Pricing.'
AS
WITH coletas AS (
  SELECT
    id_servico,
    data AS data_coleta,
    ano_trimestre,
    nome_concorrente LIKE 'Freelancer%' AS e_freelancer,
    preco_concorrente,
    preco_suspeito
  FROM silver.precos_concorrentes
),
por_coleta AS (
  SELECT
    id_servico,
    data_coleta,
    first(ano_trimestre) AS ano_trimestre,
    avg(CASE WHEN NOT e_freelancer AND NOT preco_suspeito THEN preco_concorrente END) AS preco_medio_agencias,
    max(CASE WHEN e_freelancer THEN preco_concorrente END) AS preco_freelancer,
    coalesce(max(e_freelancer AND preco_suspeito), false) AS freelancer_suspeito,
    avg(CASE WHEN NOT preco_suspeito THEN preco_concorrente END) AS preco_medio_mercado,
    min(CASE WHEN NOT preco_suspeito THEN preco_concorrente END) AS preco_minimo_mercado,
    max(CASE WHEN NOT preco_suspeito THEN preco_concorrente END) AS preco_maximo_mercado,
    count(*) AS precos_coletados,
    count_if(preco_suspeito) AS precos_suspeitos
  FROM coletas
  GROUP BY id_servico, data_coleta
),
marcadores AS (
  SELECT
    entidade_id AS id_projeto,
    max(estado_para = 'proposta_enviada') AS recebeu_proposta,
    max(estado_para = 'em_desenvolvimento') AS fechado,
    max(estado_para = 'encerrado') AS encerrado
  FROM silver.eventos
  WHERE entidade = 'projeto' AND tipo_evento = 'estado_alterado'
  GROUP BY entidade_id
),
por_servico AS (
  SELECT
    p.id_servico,
    count_if(m.recebeu_proposta) AS propostas_enviadas,
    count_if(m.recebeu_proposta AND m.encerrado AND NOT m.fechado) AS recusas,
    count_if(p.motivo_encerramento = 'preco') AS encerramentos_por_preco,
    sum(CASE WHEN m.fechado THEN p.valor_proposta END) AS valor_fechado
  FROM silver.projetos p
  LEFT JOIN marcadores m ON m.id_projeto = p.id_projeto
  GROUP BY p.id_servico
)
SELECT
  c.id_servico,
  s.nome_servico,
  s.tipo_servico,
  CASE s.tipo_servico WHEN 'rpa' THEN 'RPA' WHEN 'sob_demanda' THEN 'Sob demanda' END AS tipo_servico_nome,
  s.categoria,
  c.data_coleta,
  c.ano_trimestre,
  c.data_coleta = max(c.data_coleta) OVER () AS ultima_coleta,
  s.preco_base,
  CAST(c.preco_medio_agencias AS DECIMAL(10,2)) AS preco_medio_agencias,
  c.preco_freelancer,
  c.freelancer_suspeito,
  CAST(c.preco_medio_mercado AS DECIMAL(10,2)) AS preco_medio_mercado,
  c.preco_minimo_mercado,
  c.preco_maximo_mercado,
  CAST((s.preco_base / c.preco_medio_agencias - 1) * 100 AS DECIMAL(10,2)) AS diferenca_pct_agencias,
  CAST((s.preco_base / c.preco_medio_mercado - 1) * 100 AS DECIMAL(10,2)) AS diferenca_pct_mercado,
  CASE
    WHEN s.preco_base > c.preco_maximo_mercado THEN 'MAIS_CARO_QUE_TODOS'
    WHEN s.preco_base < c.preco_minimo_mercado THEN 'MAIS_BARATO_QUE_TODOS'
    ELSE 'NA_FAIXA'
  END AS classificacao_preco,
  c.precos_suspeitos > 0 AS possui_preco_suspeito,
  CAST(c.precos_coletados AS INT) AS precos_coletados,
  CAST(c.precos_suspeitos AS INT) AS precos_suspeitos,
  coalesce(ps.propostas_enviadas, 0) AS propostas_enviadas,
  coalesce(ps.recusas, 0) AS recusas,
  CAST(try_divide(ps.recusas, ps.propostas_enviadas) * 100 AS DECIMAL(10,2)) AS taxa_recusa_pct,
  coalesce(ps.encerramentos_por_preco, 0) AS encerramentos_por_preco,
  CAST(coalesce(ps.valor_fechado, 0) AS DECIMAL(12,2)) AS valor_fechado
FROM por_coleta c
LEFT JOIN silver.servicos s ON s.id_servico = c.id_servico
LEFT JOIN por_servico ps ON ps.id_servico = c.id_servico
