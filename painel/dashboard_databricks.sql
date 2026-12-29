-- Dashboard "Favorita · vendas e qualidade" no Databricks (AI/BI Dashboard)
-- Cada bloco abaixo é um dataset: na aba Data do dashboard, clique em "Create from SQL",
-- cole um bloco e renomeie o dataset com o nome indicado no comentário.
-- Tabelas usadas: workspace.favorita_silver.* e workspace.favorita_controle.data_quality.
-- "vendas" é quantidade (unidades ou kg), não dinheiro.


-- ds_resumo · contadores do topo
SELECT
  SUM(vendas)                                              AS unidades_vendidas,
  COUNT(DISTINCT id_loja)                                  AS lojas,
  COUNT(DISTINCT familia)                                  AS familias,
  MIN(data)                                                AS inicio,
  MAX(data)                                                AS fim,
  ROUND(100 * AVG(CASE WHEN vendas = 0 THEN 1 ELSE 0 END), 1) AS pct_venda_zero
FROM workspace.favorita_silver.vendas;


-- ds_vendas_mes · venda mensal da rede com transações e petróleo (meses completos)
WITH v AS (
  SELECT date_trunc('MONTH', data) AS mes, SUM(vendas) AS vendas, SUM(itens_em_promocao) AS itens_em_promocao
  FROM workspace.favorita_silver.vendas GROUP BY 1
), t AS (
  SELECT date_trunc('MONTH', data) AS mes, SUM(transacoes) AS transacoes
  FROM workspace.favorita_silver.transacoes GROUP BY 1
), p AS (
  SELECT date_trunc('MONTH', data) AS mes, AVG(preco_petroleo) AS preco_petroleo
  FROM workspace.favorita_silver.petroleo GROUP BY 1
), base AS (
  SELECT v.mes, v.vendas, v.itens_em_promocao, t.transacoes, ROUND(p.preco_petroleo, 2) AS preco_petroleo
  FROM v LEFT JOIN t USING (mes) LEFT JOIN p USING (mes)
  WHERE v.mes <= DATE'2017-07-01'                    -- ago/2017 só tem 15 dias
), ref AS (
  SELECT AVG(vendas) AS v13, AVG(preco_petroleo) AS p13 FROM base WHERE year(mes) = 2013
)
SELECT base.*,
       ROUND(100 * vendas / ref.v13, 1)          AS vendas_indice,     -- média de 2013 = 100
       ROUND(100 * preco_petroleo / ref.p13, 1)  AS petroleo_indice    -- média de 2013 = 100
FROM base CROSS JOIN ref
ORDER BY mes;


-- ds_vendas_tipo · venda mensal por tipo de loja
SELECT date_trunc('MONTH', v.data) AS mes, l.tipo_loja, SUM(v.vendas) AS vendas
FROM workspace.favorita_silver.vendas v
JOIN workspace.favorita_silver.lojas l USING (id_loja)
WHERE v.data < DATE'2017-08-01'
GROUP BY 1, 2
ORDER BY 1, 2;


-- ds_lojas · ranking de lojas
WITH tot AS (
  SELECT id_loja,
         SUM(vendas)                                       AS vendas_total,
         MIN(CASE WHEN vendas > 0 THEN data END)           AS primeira_venda,
         COUNT(DISTINCT CASE WHEN vendas > 0 THEN data END) AS dias_com_venda
  FROM workspace.favorita_silver.vendas GROUP BY id_loja
)
SELECT l.id_loja, l.cidade, l.estado, l.tipo_loja, l.cluster, t.primeira_venda,
       ROUND(t.vendas_total / t.dias_com_venda, 0)                AS venda_media_dia,
       ROUND(t.vendas_total, 0)                                   AS vendas_total,
       ROUND(100 * t.vendas_total / SUM(t.vendas_total) OVER (), 2) AS participacao_pct
FROM workspace.favorita_silver.lojas l JOIN tot t USING (id_loja)
ORDER BY vendas_total DESC;


-- ds_familias · participação das famílias
SELECT familia,
       ROUND(SUM(vendas), 0)                                        AS vendas,
       ROUND(100 * SUM(vendas) / SUM(SUM(vendas)) OVER (), 2)       AS participacao_pct,
       ROUND(100 * AVG(CASE WHEN itens_em_promocao > 0 THEN 1 ELSE 0 END), 1) AS pct_linhas_promo
FROM workspace.favorita_silver.vendas
GROUP BY familia
ORDER BY vendas DESC;


-- ds_dia_semana · índice por dia da semana (2014 em diante)
WITH d AS (
  SELECT data, SUM(vendas) AS vendas FROM workspace.favorita_silver.vendas
  WHERE data >= DATE'2014-01-01' GROUP BY data
)
SELECT dayofweek(data) AS ordem,                                  -- 1 = domingo
       element_at(array('dom','seg','ter','qua','qui','sex','sáb'), dayofweek(data)) AS dia,
       ROUND(AVG(vendas) / (SELECT AVG(vendas) FROM d), 3) AS indice
FROM d GROUP BY 1, 2 ORDER BY 1;


-- ds_dia_mes · índice por dia do mês (2014 em diante)
WITH d AS (
  SELECT data, SUM(vendas) AS vendas FROM workspace.favorita_silver.vendas
  WHERE data >= DATE'2014-01-01' GROUP BY data
)
SELECT day(data) AS dia_mes, ROUND(AVG(vendas) / (SELECT AVG(vendas) FROM d), 3) AS indice
FROM d GROUP BY 1 ORDER BY 1;


-- ds_mes_ano · índice sazonal por mês do ano (2013 a 2016)
WITH m AS (
  SELECT date_trunc('MONTH', data) AS mes, SUM(vendas) AS vendas
  FROM workspace.favorita_silver.vendas
  WHERE year(data) BETWEEN 2013 AND 2016 GROUP BY 1
), r AS (
  SELECT mes, vendas / AVG(vendas) OVER (PARTITION BY year(mes)) AS razao FROM m
)
SELECT month(mes) AS mes_num,
       element_at(array('jan','fev','mar','abr','mai','jun','jul','ago','set','out','nov','dez'), month(mes)) AS mes, ROUND(AVG(razao), 3) AS indice
FROM r GROUP BY 1, 2 ORDER BY 1;


-- ds_feriados · efeito dos feriados nacionais efetivos
WITH d AS (
  SELECT data, SUM(vendas) AS vendas FROM workspace.favorita_silver.vendas GROUP BY data
), f AS (
  SELECT DISTINCT data,
         trim(regexp_replace(regexp_replace(descricao, '^(Traslado|Puente)\\s+', ''), '[-+][0-9]+$', '')) AS feriado
  FROM workspace.favorita_silver.feriados
  WHERE abrangencia = 'National' AND feriado_efetivo
), efeito AS (
  SELECT f.feriado, f.data,
         100 * (MAX(d0.vendas) / AVG(r.vendas) - 1) AS efeito_pct
  FROM f
  JOIN d d0 ON d0.data = f.data
  JOIN d r  ON r.data IN (date_add(f.data, -14), date_add(f.data, -7), date_add(f.data, 7), date_add(f.data, 14))
  GROUP BY f.feriado, f.data
)
SELECT feriado, ROUND(AVG(efeito_pct), 1) AS efeito_pct, COUNT(*) AS dias
FROM efeito GROUP BY feriado ORDER BY efeito_pct;


-- ds_data_quality · placar da última execução do notebook 03_data_quality
SELECT tabela, dimensao, coluna, regra, linhas_avaliadas, linhas_com_problema, pct_ok, status, exemplo, avaliado_em
FROM workspace.favorita_controle.data_quality
WHERE id_carga = (SELECT max_by(id_carga, avaliado_em) FROM workspace.favorita_controle.data_quality)
ORDER BY CASE status WHEN 'FALHA' THEN 0 WHEN 'ATENÇÃO' THEN 1 WHEN 'OK' THEN 2 ELSE 3 END, pct_ok;


-- ds_zeros · por que há tanta venda zero
WITH ini_loja AS (
  SELECT id_loja, MIN(data) AS ini FROM workspace.favorita_silver.vendas WHERE vendas > 0 GROUP BY id_loja
), ini_fam AS (
  SELECT id_loja, familia, MIN(data) AS ini FROM workspace.favorita_silver.vendas WHERE vendas > 0 GROUP BY id_loja, familia
), dia AS (
  SELECT data, id_loja, SUM(vendas) AS total_dia FROM workspace.favorita_silver.vendas GROUP BY data, id_loja
), z AS (
  SELECT CASE
           WHEN v.data < il.ini                     THEN 'loja ainda não inaugurada'
           WHEN f.ini IS NULL OR v.data < f.ini     THEN 'família ainda sem registro na loja'
           WHEN d.total_dia = 0                     THEN 'loja fechada no dia'
           ELSE 'venda zero de fato' END AS motivo
  FROM workspace.favorita_silver.vendas v
  JOIN ini_loja il USING (id_loja)
  LEFT JOIN ini_fam f USING (id_loja, familia)
  JOIN dia d USING (data, id_loja)
  WHERE v.vendas = 0
)
SELECT motivo, COUNT(*) AS linhas,
       ROUND(100 * COUNT(*) / (SELECT COUNT(*) FROM workspace.favorita_silver.vendas), 1) AS pct_da_base
FROM z GROUP BY motivo ORDER BY linhas DESC;
