-- =============================================================================
-- ONDA 3 DE VIGIAS (13/12/2026), ARQUIVO ÚNICO: leitura do robô para os 4 vigias
-- novos, todos em MODO SOMBRA:
--   A. sala Mercado: concorrente baixou o preço (concorrente_preco) e posição
--      perdida na busca (posicao_perdida). Frente [BASE ONDA3-A].
--   B. sala Portfólio: novo sem venda (novo_sem_venda); sala Escala: venda
--      concentrada (venda_concentrada). Frente [BASE ONDA3-B].
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala-onda3\sql\onda3_vigias.sql (ramo feat/onda3-sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez. É UMA transação só:
--             qualquer desvio => ERRO => nada fica gravado. No fim: "ok = 11 de 11".
-- QUANDO: fora das 04:00 a 06:45, das 08:00 às 08:20 e das 10:00 às 10:20 (Brasília).
--         ANTES do merge do código (nala-analises, feat/onda3-junta).
-- PRÉ-REQUISITO: onda1_vigias.sql e onda2_vigias.sql (estão).
-- DESFAZER: onda3_vigias_DESFAZER.sql (mesma pasta).
--
-- O QUE FAZ: só GRANT SELECT por COLUNA para agentes_vigia. Nada é criado nem apagado.
--   A. fact_mercado_busca e fact_mercado_vigia (o que a extensão Nala Mercado captura).
--   B. dim_tags_anuncio.tag_status (etiqueta: Novo, Escalando, Descontinuado...;
--      tag_curva e codigo_anuncio o robô já lê) e plano_escala (loja, anuncio,
--      situacao, data_inicio, encerrado_em: só se há plano aberto).
-- O QUE NÃO FAZ: não dá leitura de fact_mercado_avaliacao (texto de comprador), das
--   colunas dados/link da extensão (JSON cru e link de clique), de
--   dim_tags_anuncio.observacoes, nem das colunas de pessoa, parâmetros e preço do
--   concorrente do plano_escala; não liga vigia nenhum.
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 1. Pré-condições: o robô, a sombra e as colunas existem
DO $$
DECLARE
    r RECORD;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia') THEN
        RAISE EXCEPTION 'falta o usuário agentes_vigia. Nada foi aplicado.';
    END IF;
    IF to_regclass('agentes.vigia_sombra') IS NULL THEN
        RAISE EXCEPTION 'falta a tabela da sombra (sql/onda1_vigias.sql). Nada foi aplicado.';
    END IF;
    FOR r IN SELECT * FROM (VALUES
        -- parte A
        ('fact_mercado_busca', 'marketplace'), ('fact_mercado_busca', 'capturado_em'), ('fact_mercado_busca', 'busca'),
        ('fact_mercado_busca', 'posicao'), ('fact_mercado_busca', 'item_id'), ('fact_mercado_busca', 'variacao'),
        ('fact_mercado_busca', 'titulo'), ('fact_mercado_busca', 'patrocinado'), ('fact_mercado_busca', 'preco'),
        ('fact_mercado_busca', 'preco_card'), ('fact_mercado_busca', 'vendidos_mes'),
        ('fact_mercado_vigia', 'marketplace'), ('fact_mercado_vigia', 'capturado_em'), ('fact_mercado_vigia', 'tipo'),
        ('fact_mercado_vigia', 'item_id'), ('fact_mercado_vigia', 'variacao'), ('fact_mercado_vigia', 'nosso_sku'),
        ('fact_mercado_vigia', 'titulo'), ('fact_mercado_vigia', 'loja_nome'), ('fact_mercado_vigia', 'preco'),
        ('fact_mercado_vigia', 'vendidos_mes'),
        -- parte B
        ('dim_tags_anuncio', 'tag_status'),
        ('plano_escala', 'loja'), ('plano_escala', 'anuncio'), ('plano_escala', 'situacao'),
        ('plano_escala', 'data_inicio'), ('plano_escala', 'encerrado_em')) v(t, c)
    LOOP
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'public' AND table_name = r.t AND column_name = r.c) THEN
            RAISE EXCEPTION 'coluna public.%.% não existe. Nada foi aplicado.', r.t, r.c;
        END IF;
    END LOOP;
END
$$;

-- 2. Leitura nova
-- ======================= PARTE A: concorrente e posição (sala Mercado) =======================
GRANT SELECT (marketplace, capturado_em, busca, posicao, item_id, variacao, titulo, patrocinado, preco,
              preco_card, vendidos_mes)
    ON public.fact_mercado_busca TO agentes_vigia;
GRANT SELECT (marketplace, capturado_em, tipo, item_id, variacao, nosso_sku, titulo, loja_nome, preco, vendidos_mes)
    ON public.fact_mercado_vigia TO agentes_vigia;

-- ======================= PARTE B: novo sem venda e venda concentrada =======================
GRANT SELECT (tag_status) ON public.dim_tags_anuncio TO agentes_vigia;
GRANT SELECT (loja, anuncio, situacao, data_inicio, encerrado_em) ON public.plano_escala TO agentes_vigia;

-- 3. Conferência: o robô lê TUDO o que os 4 vigias leem (inclusive o que as ondas 1 e
--    2 já deram), não lê o que não devia e não escreve. Qualquer desvio aborta tudo.
DO $$
DECLARE
    r RECORD;
    falta TEXT := '';
    t TEXT;
BEGIN
    FOR r IN
        SELECT v.tab, trim(c.col) AS col FROM (VALUES
            -- novas (onda 3)
            ('public.fact_mercado_busca', 'marketplace,capturado_em,busca,posicao,item_id,variacao,titulo,patrocinado,preco,preco_card,vendidos_mes'),
            ('public.fact_mercado_vigia', 'marketplace,capturado_em,tipo,item_id,variacao,nosso_sku,titulo,loja_nome,preco,vendidos_mes'),
            ('public.dim_tags_anuncio', 'codigo_anuncio,tag_curva,tag_status'),
            ('public.plano_escala', 'loja,anuncio,situacao,data_inicio,encerrado_em'),
            -- já liberadas (ondas 1 e 2), lidas pelos 4 vigias
            ('public.dim_estoque_anuncio', 'marketplace,loja,anuncio_id,estoque_id,sku,titulo,ativo,em_full,ids_plataforma'),
            ('public.fact_vendas_snapshot', 'marketplace_origem,loja_origem,numero_pedido,codigo_anuncio,sku,data_venda,quantidade,valor_venda_efetivo,margem_total'),
            ('public.fact_pedidos_itens_marketplace', 'marketplace,loja,numero_pedido,sku,data_venda,id_anuncio_plataforma'),
            ('public.fact_estoque_diario', 'marketplace,loja,estoque_id,data,full_disponivel,galpao_disponivel'),
            ('public.fact_preco_anuncio', 'loja,anuncio_id,data,preco_final,capturado_em'),
            ('public.fact_saude_anuncio', 'loja,codigo_anuncio,data'),
            ('public.fact_visitas_anuncio', 'loja,codigo_anuncio,data,metrica,valor'),
            ('public.fact_ads_performance', 'loja,codigo_anuncio,data,gasto_ads'),
            ('public.fact_reputacao_loja', 'loja,data,nivel,medalha'),
            ('public.dim_produtos', 'sku,nome,categoria'),
            ('agentes.vigia_sombra', 'vigia,regra,loja,anuncio,dia,tipo'),
            ('agentes.vw_alarme_aberto', 'vigia,regra,loja,anuncio,criado_em'),
            ('agentes.vw_classe_atual', 'loja,anuncio,sku,classe,sem_classe,desde'),
            ('agentes.vw_teste_ativo', 'loja,anuncio,sku,nome'),
            ('agentes.vw_limite_atual', 'loja,regra,valor'),
            ('agentes.vw_loja_dono', 'loja,dono'),
            ('agentes.vw_config_atual', 'chave,valor')) v(tab, cols)
        CROSS JOIN LATERAL unnest(string_to_array(v.cols, ',')) AS c(col)
    LOOP
        IF NOT has_column_privilege('agentes_vigia', r.tab, r.col, 'SELECT') THEN
            falta := falta || ' ' || r.tab || '.' || r.col;
        END IF;
    END LOOP;
    IF falta <> '' THEN
        RAISE EXCEPTION 'o robô (agentes_vigia) ainda não lê:%. Nada foi gravado.', falta;
    END IF;

    -- o que não devia ler
    IF has_any_column_privilege('agentes_vigia', 'public.fact_mercado_avaliacao', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia lê fact_mercado_avaliacao (texto de comprador; não devia). Nada foi gravado.';
    END IF;
    IF has_column_privilege('agentes_vigia', 'public.fact_mercado_busca', 'dados', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.fact_mercado_vigia', 'dados', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia lê o JSON cru da extensão (coluna dados; não devia). Nada foi gravado.';
    END IF;
    IF has_column_privilege('agentes_vigia', 'public.dim_tags_anuncio', 'observacoes', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.plano_escala', 'criado_por', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.plano_escala', 'encerrado_por', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia lê observação da etiqueta ou pessoa do plano (não devia). Nada foi gravado.';
    END IF;

    -- não escreve nas 4 tabelas
    FOREACH t IN ARRAY ARRAY['public.fact_mercado_busca', 'public.fact_mercado_vigia',
                             'public.dim_tags_anuncio', 'public.plano_escala'] LOOP
        IF has_table_privilege('agentes_vigia', t, 'INSERT, UPDATE, DELETE, TRUNCATE')
           OR has_any_column_privilege('agentes_vigia', t, 'INSERT, UPDATE') THEN
            RAISE EXCEPTION 'agentes_vigia pode escrever em % (não devia). Nada foi gravado.', t;
        END IF;
    END LOOP;
    RAISE NOTICE 'OK onda 3: o robô lê a busca, os concorrentes, a etiqueta de status e o plano de escala aberto.';
END
$$;

COMMIT;

-- Prova (só leitura): "11 de 11"
SELECT count(*) FILTER (WHERE ok) || ' de ' || count(*) AS ok
  FROM (VALUES
    (has_column_privilege('agentes_vigia', 'public.fact_mercado_busca', 'posicao', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_mercado_vigia', 'preco', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.dim_tags_anuncio', 'tag_status', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.plano_escala', 'encerrado_em', 'SELECT')),
    (NOT has_column_privilege('agentes_vigia', 'public.fact_mercado_busca', 'dados', 'SELECT')),
    (NOT has_column_privilege('agentes_vigia', 'public.fact_mercado_vigia', 'dados', 'SELECT')),
    (NOT has_any_column_privilege('agentes_vigia', 'public.fact_mercado_avaliacao', 'SELECT')),
    (NOT has_column_privilege('agentes_vigia', 'public.dim_tags_anuncio', 'observacoes', 'SELECT')),
    (NOT has_column_privilege('agentes_vigia', 'public.plano_escala', 'criado_por', 'SELECT')),
    (NOT has_table_privilege('agentes_vigia', 'public.fact_mercado_busca', 'INSERT, UPDATE, DELETE')),
    (NOT has_table_privilege('agentes_vigia', 'public.plano_escala', 'INSERT, UPDATE, DELETE'))
  ) v(ok);
