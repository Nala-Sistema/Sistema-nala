-- =============================================================================
-- ONDA 2 DE VIGIAS (13/12/2026), ARQUIVO ÚNICO: leitura do robô para os 6 vigias
-- novos, todos em MODO SOMBRA (venda caiu, TACOS da loja, Full encalhado, anúncio
-- parado, sem atacado, qualidade do anúncio). Mural #346, cronograma C17 a C22.
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala-onda2\sql\onda2_vigias.sql (ramo feat/onda2-sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez. É UMA transação só:
--             qualquer desvio => ERRO => nada fica gravado. No fim: "ok = 9 de 9".
-- QUANDO: fora das 04:00 a 06:45, das 08:00 às 08:20 e das 10:00 às 10:20 (Brasília).
--         ANTES do merge do código (nala-analises, feat/onda2).
-- PRÉ-REQUISITO: onda1_vigias.sql (está).
-- DESFAZER: onda2_vigias_DESFAZER.sql (mesma pasta).
--
-- O QUE FAZ: só GRANT SELECT por COLUNA para agentes_vigia. Nada é criado nem apagado.
--   A. sinal_ciente (sem a nota da gestora nem quem marcou) e sinal_historico.
--   B. dim_classe_full e fact_custos_extras (só o que o Full cobrou).
--   C. fact_saude_anuncio (nota do ML) e fact_visitas_anuncio (visitas por anúncio).
-- O QUE NÃO FAZ: não liga vigia nenhum; nenhum dado de comprador.
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- ======================= PARTE A: venda caiu e TACOS =======================
SET LOCAL lock_timeout = '5s';

-- 1. Pré-condições: o robô e as colunas existem
DO $$
DECLARE
    r RECORD;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia') THEN
        RAISE EXCEPTION 'falta o usuário agentes_vigia. Nada foi aplicado.';
    END IF;
    FOR r IN SELECT * FROM (VALUES
        ('sinal_ciente', 'marketplace'), ('sinal_ciente', 'loja'), ('sinal_ciente', 'regra'),
        ('sinal_ciente', 'objeto'), ('sinal_ciente', 'motivo'), ('sinal_ciente', 'silenciar_ate'),
        ('sinal_ciente', 'medida_no_ciente'), ('sinal_ciente', 'criado_em'), ('sinal_ciente', 'encerrado_em'),
        ('sinal_historico', 'data'), ('sinal_historico', 'marketplace'), ('sinal_historico', 'loja'),
        ('sinal_historico', 'regra'), ('sinal_historico', 'objeto'), ('sinal_historico', 'medida'),
        ('fact_visitas_anuncio', 'codigo_anuncio'), ('fact_visitas_anuncio', 'metrica'),
        ('fact_visitas_anuncio', 'janela_dias'), ('fact_visitas_anuncio', 'valor')) AS x(t, c)
    LOOP
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'public' AND table_name = r.t AND column_name = r.c) THEN
            RAISE EXCEPTION 'falta a coluna public.%.%. Nada foi aplicado.', r.t, r.c;
        END IF;
    END LOOP;
END $$;

-- 2. Leitura nova
GRANT SELECT (marketplace, loja, regra, objeto, motivo, silenciar_ate, medida_no_ciente, criado_em, encerrado_em)
    ON public.sinal_ciente TO agentes_vigia;
GRANT SELECT (data, marketplace, loja, regra, objeto, medida)
    ON public.sinal_historico TO agentes_vigia;
GRANT SELECT (codigo_anuncio, metrica, janela_dias, valor)
    ON public.fact_visitas_anuncio TO agentes_vigia;

-- 3. Conferência: lê o que precisa, não lê a nota da gestora nem quem marcou, não escreve
DO $$
DECLARE
    c text;
BEGIN
    FOREACH c IN ARRAY ARRAY['loja','regra','objeto','motivo','silenciar_ate','medida_no_ciente','criado_em','encerrado_em'] LOOP
        IF NOT has_column_privilege('agentes_vigia', 'public.sinal_ciente', c, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia não lê sinal_ciente.%. Nada foi gravado.', c;
        END IF;
    END LOOP;
    FOREACH c IN ARRAY ARRAY['nota','texto_no_ciente','criado_por','encerrado_por'] LOOP
        IF has_column_privilege('agentes_vigia', 'public.sinal_ciente', c, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia lê sinal_ciente.% (não devia). Nada foi gravado.', c;
        END IF;
    END LOOP;
    IF NOT has_column_privilege('agentes_vigia', 'public.sinal_historico', 'objeto', 'SELECT')
       OR NOT has_column_privilege('agentes_vigia', 'public.fact_visitas_anuncio', 'valor', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia não lê o histórico da tela ou as visitas. Nada foi gravado.';
    END IF;
    IF has_table_privilege('agentes_vigia', 'public.sinal_ciente', 'INSERT, UPDATE, DELETE, TRUNCATE')
       OR has_any_column_privilege('agentes_vigia', 'public.sinal_ciente', 'INSERT, UPDATE')
       OR has_table_privilege('agentes_vigia', 'public.sinal_historico', 'INSERT, UPDATE, DELETE, TRUNCATE')
       OR has_any_column_privilege('agentes_vigia', 'public.sinal_historico', 'INSERT, UPDATE') THEN
        RAISE EXCEPTION 'agentes_vigia pode escrever na tela. Nada foi gravado.';
    END IF;
    RAISE NOTICE 'OK onda 2 parte A: leitura do ciente, do histórico da tela e das visitas.';
END $$;

-- ======================= PARTE B: Full encalhado e anúncio parado =======================
SET LOCAL lock_timeout = '5s';

-- 1. Pré-condições: o robô e as colunas existem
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
        ('dim_classe_full', 'loja'), ('dim_classe_full', 'estoque_id'), ('dim_classe_full', 'classe'),
        ('fact_custos_extras', 'tipo'), ('fact_custos_extras', 'loja'), ('fact_custos_extras', 'codigo_anuncio'),
        ('fact_custos_extras', 'sku'), ('fact_custos_extras', 'valor'), ('fact_custos_extras', 'periodo_inicio'),
        ('fact_custos_extras', 'periodo_fim'),
        ('fact_visitas_anuncio', 'codigo_anuncio'), ('fact_visitas_anuncio', 'metrica'),
        ('fact_visitas_anuncio', 'janela_dias'), ('fact_visitas_anuncio', 'valor')) v(t, c)
    LOOP
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'public' AND table_name = r.t AND column_name = r.c) THEN
            RAISE EXCEPTION 'coluna public.%.% não existe. Nada foi aplicado.', r.t, r.c;
        END IF;
    END LOOP;
END
$$;

-- 2. Full encalhado
GRANT SELECT (marketplace, loja, estoque_id, classe) ON public.dim_classe_full TO agentes_vigia;
GRANT SELECT (tipo, marketplace, loja, codigo_anuncio, sku, valor, periodo_inicio, periodo_fim)
    ON public.fact_custos_extras TO agentes_vigia;

-- 3. Anúncio parado (o mesmo das partes A e C)
GRANT SELECT (codigo_anuncio, metrica, janela_dias, valor) ON public.fact_visitas_anuncio TO agentes_vigia;

-- 4. Conferência: tudo o que os dois vigias leem é legível pelo robô; nada de escrita
DO $$
DECLARE
    r RECORD;
    t TEXT;
    p TEXT;
BEGIN
    FOR r IN
        SELECT v.tab, trim(c.col) AS col FROM (VALUES
            ('public.dim_classe_full', 'loja,estoque_id,classe'),
            ('public.fact_custos_extras', 'tipo,loja,codigo_anuncio,sku,valor,periodo_inicio,periodo_fim'),
            ('public.fact_visitas_anuncio', 'loja,codigo_anuncio,data,metrica,valor'),
            ('public.fact_estoque_diario', 'marketplace,loja,estoque_id,data,full_disponivel,full_em_transferencia,galpao_disponivel'),
            ('public.dim_estoque_anuncio', 'marketplace,loja,anuncio_id,estoque_id,sku,titulo,ativo,status,em_full'),
            ('public.fact_vendas_snapshot', 'marketplace_origem,loja_origem,numero_pedido,codigo_anuncio,sku,data_venda,quantidade,logistica,valor_venda_efetivo,margem_total'),
            ('public.fact_pedidos_itens_marketplace', 'marketplace,loja,numero_pedido,sku,data_venda,id_anuncio_plataforma'),
            ('public.fact_preco_anuncio', 'loja,anuncio_id,data,capturado_em,preco_final'),
            ('public.fact_ads_performance', 'loja,codigo_anuncio,data,gasto_ads'),
            ('public.dim_produtos', 'sku,nome,preco_a_ser_considerado,categoria'),
            ('public.dim_produtos_custos', 'sku,preco_compra,embalagem,mdo,custo_ads'),
            ('agentes.vw_classe_atual', 'loja,anuncio,sku,classe'),
            ('agentes.vw_teste_ativo', 'loja,anuncio,sku,nome'),
            ('agentes.vw_limite_atual', 'loja,regra,valor'),
            ('agentes.vw_loja_dono', 'loja,dono'),
            ('agentes.vw_config_atual', 'chave,valor')) v(tab, cols)
        CROSS JOIN LATERAL unnest(string_to_array(v.cols, ',')) AS c(col)
    LOOP
        IF NOT has_column_privilege('agentes_vigia', r.tab, r.col, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia não lê %.%. Nada foi gravado.', r.tab, r.col;
        END IF;
    END LOOP;
    FOREACH t IN ARRAY ARRAY['public.dim_classe_full', 'public.fact_custos_extras', 'public.fact_visitas_anuncio'] LOOP
        FOREACH p IN ARRAY ARRAY['INSERT', 'UPDATE'] LOOP
            IF has_any_column_privilege('agentes_vigia', t, p) THEN
                RAISE EXCEPTION 'agentes_vigia tem % em %. Nada foi gravado.', p, t;
            END IF;
        END LOOP;
        FOREACH p IN ARRAY ARRAY['DELETE', 'TRUNCATE'] LOOP
            IF has_table_privilege('agentes_vigia', t, p) THEN
                RAISE EXCEPTION 'agentes_vigia tem % em %. Nada foi gravado.', p, t;
            END IF;
        END LOOP;
    END LOOP;
    FOREACH p IN ARRAY ARRAY['observacoes', 'referencia', 'arquivo_origem'] LOOP
        IF has_column_privilege('agentes_vigia', 'public.fact_custos_extras', p, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia lê fact_custos_extras.%. Nada foi gravado.', p;
        END IF;
    END LOOP;
    RAISE NOTICE 'OK onda 2 parte B: Full encalhado e anúncio parado com leitura.';
END
$$;

-- ======================= PARTE C: sem atacado e qualidade =======================
-- 1. Pré-condições: as colunas existem e o robô existe
DO $$
DECLARE
    r RECORD;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia') THEN
        RAISE EXCEPTION 'falta o usuário agentes_vigia';
    END IF;
    FOR r IN SELECT * FROM (VALUES
        ('fact_saude_anuncio', 'marketplace'), ('fact_saude_anuncio', 'codigo_anuncio'),
        ('fact_saude_anuncio', 'tipo_sinal'), ('fact_saude_anuncio', 'valor'),
        ('fact_saude_anuncio', 'valor_estimado'), ('fact_saude_anuncio', 'texto'),
        ('fact_saude_anuncio', 'detalhe'),
        ('fact_visitas_anuncio', 'marketplace'), ('fact_visitas_anuncio', 'codigo_anuncio'),
        ('fact_visitas_anuncio', 'metrica'), ('fact_visitas_anuncio', 'janela_dias'),
        ('fact_visitas_anuncio', 'valor')) AS x(t, c)
    LOOP
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'public' AND table_name = r.t AND column_name = r.c) THEN
            RAISE EXCEPTION 'falta a coluna public.%.%', r.t, r.c;
        END IF;
    END LOOP;
END $$;

-- 2. Leitura nova (loja e data já foram liberadas em onda1_vigias.sql)
GRANT SELECT (marketplace, codigo_anuncio, tipo_sinal, valor, valor_estimado, texto, detalhe)
    ON public.fact_saude_anuncio TO agentes_vigia;
GRANT SELECT (marketplace, codigo_anuncio, metrica, janela_dias, valor)
    ON public.fact_visitas_anuncio TO agentes_vigia;

-- 3. Conferência: tudo o que os dois vigias leem é legível pelo robô
DO $$
DECLARE
    r RECORD;
    falta TEXT := '';
BEGIN
    FOR r IN SELECT * FROM (VALUES
        -- qualidade do anúncio
        ('public.fact_saude_anuncio', 'loja,data,marketplace,codigo_anuncio,tipo_sinal,valor,valor_estimado,texto,detalhe'),
        ('public.fact_visitas_anuncio', 'loja,data,marketplace,codigo_anuncio,metrica,janela_dias,valor'),
        ('public.fact_vendas_snapshot', 'marketplace_origem,loja_origem,codigo_anuncio,sku,data_venda,numero_pedido,quantidade,valor_venda_efetivo,margem_total'),
        ('public.dim_estoque_anuncio', 'marketplace,loja,anuncio_id,titulo,ativo,sku'),
        ('public.dim_kit_composicao', 'kit_sku,peca_sku'),
        ('public.dim_produtos', 'sku,nome'),
        ('public.fact_reclamacoes', 'marketplace,loja,id_caso,tipo,status,motivo_codigo,motivo_nome,numero_pedido,codigo_anuncio,sku,valor,item_exato,data_abertura,data_importacao'),
        ('public.fact_reputacao_loja', 'marketplace,loja,data,nivel,medalha,periodo_dias,vendas_periodo,taxa_reclamacao,taxa_atraso,taxa_cancelamento'),
        ('public.fact_pedidos_itens_marketplace', 'marketplace,loja,numero_pedido,sku,id_anuncio_plataforma,data_venda'),
        -- sem atacado
        ('public.fact_preco_anuncio', 'marketplace,loja,anuncio_id,data,sku,todas_promocoes'),
        ('public.fact_ads_performance', 'marketplace,loja,codigo_anuncio,data,gasto_ads')) AS x(t, cols)
    LOOP
        SELECT falta || coalesce(' ' || string_agg(r.t || '.' || c, ', '), '') INTO falta
          FROM unnest(string_to_array(r.cols, ',')) AS c
         WHERE NOT has_column_privilege('agentes_vigia', r.t, c, 'SELECT');
    END LOOP;
    IF NOT has_table_privilege('agentes_vigia', 'agentes.vw_teste_ativo', 'SELECT') THEN
        falta := falta || ' agentes.vw_teste_ativo';
    END IF;
    IF falta <> '' THEN
        RAISE EXCEPTION 'o robô ainda não lê: %', falta;
    END IF;
    RAISE NOTICE 'onda2 parte C: ok, o robô lê tudo o que os vigias sem atacado e qualidade do anúncio usam';
END $$;

COMMIT;

-- Prova (só leitura): "9 de 9"
SELECT count(*) FILTER (WHERE ok) || ' de ' || count(*) AS ok
  FROM (VALUES
    (has_column_privilege('agentes_vigia', 'public.sinal_ciente', 'silenciar_ate', 'SELECT')),
    (NOT has_column_privilege('agentes_vigia', 'public.sinal_ciente', 'nota', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.sinal_historico', 'medida', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.dim_classe_full', 'classe', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_custos_extras', 'valor', 'SELECT')),
    (NOT has_column_privilege('agentes_vigia', 'public.fact_custos_extras', 'observacoes', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_saude_anuncio', 'tipo_sinal', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_visitas_anuncio', 'codigo_anuncio', 'SELECT')),
    (NOT has_table_privilege('agentes_vigia', 'public.sinal_ciente', 'INSERT, UPDATE, DELETE'))
  ) v(ok);
