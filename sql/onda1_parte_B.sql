-- =============================================================================
-- ONDA 1, PARTE B (12/12/2026) — LEITURA DOS VIGIAS DE PÓS-VENDA E DE GALPÃO
-- (frente [BASE ONDA1-B]; cronograma C14 e C15; Thiago autorizou construir em
--  12/12/2026)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\onda1_parte_B.sql
--          (vem na branch feat/onda1-sql; na worktree:
--           C:\Users\thiag\Sistema-nala-onda1\sql\onda1_parte_B.sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (o bloco DO $$
--             tem ';' dentro). A última linha mostra "ok = 4 de 4".
-- ORDEM: DEPOIS do onda1_parte_A.sql (cria a tabela do modo sombra, sem a qual
--        estes vigias não têm onde gravar) e ANTES do merge do Nala-Analises.
--        Sem este SQL os dois vigias falham no robô; o resto da rodada segue.
-- QUANDO: fora da janela dos coletores (04:00 a 07:00, Brasília).
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\onda1_parte_B_DESFAZER.sql
--
-- O QUE FAZ
--   Só GRANT SELECT por COLUNA para o robô dos vigias (agentes_vigia):
--     1. vigia_pos_venda.py: fact_reclamacoes (motivo, anúncio, datas) e
--        fact_reputacao_loja (cor, medalha e taxas da loja no ML).
--        Sem a coluna detalhe nem pack_id, pedido_id, resultado ou dinheiro. A tabela não
--        tem dado de comprador. numero_pedido entra porque a venda devolvida sai
--        das vendas: sem ele a taxa do anúncio sairia inflada. O vigia não
--        escreve o número do pedido em lugar nenhum.
--     2. vigia_galpao.py: dim_kit_composicao (abrir o kit nas peças) e a
--        categoria em dim_produtos (não mandar comprar Natal em dezembro).
--   O resto que eles leem o robô já lia (a conferência do fim confere tudo).
--   Nenhuma tabela, dado ou escrita nova.
--   Conferência no fim: desvio => ERRO => nada fica gravado.
--
-- TAMANHO: só permissões. Instantâneo.
-- É SEGURO RODAR DE NOVO (GRANT repetido não muda nada).
-- =============================================================================

BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições
DO $$
DECLARE
    t TEXT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia') THEN
        RAISE EXCEPTION 'papel agentes_vigia não existe. Nada foi aplicado.';
    END IF;
    IF to_regclass('agentes.vigia_sombra') IS NULL THEN
        RAISE EXCEPTION 'rode antes o onda1_parte_A.sql (falta agentes.vigia_sombra). Nada foi aplicado.';
    END IF;
    FOREACH t IN ARRAY ARRAY['public.fact_reclamacoes', 'public.fact_reputacao_loja',
                             'public.dim_kit_composicao', 'public.dim_produtos'] LOOP
        IF to_regclass(t) IS NULL THEN
            RAISE EXCEPTION 'tabela % não existe. Nada foi aplicado.', t;
        END IF;
    END LOOP;
END
$$;

-- 1. Pós-venda
GRANT SELECT (marketplace, loja, id_caso, tipo, status, motivo_codigo, motivo_nome, numero_pedido,
              codigo_anuncio, sku, valor, item_exato, data_abertura, data_importacao)
    ON public.fact_reclamacoes TO agentes_vigia;
GRANT SELECT (marketplace, loja, data, nivel, medalha, periodo_dias, vendas_periodo,
              taxa_reclamacao, taxa_atraso, taxa_cancelamento)
    ON public.fact_reputacao_loja TO agentes_vigia;

-- 2. Galpão
GRANT SELECT (kit_sku, peca_sku, quantidade) ON public.dim_kit_composicao TO agentes_vigia;
GRANT SELECT (categoria) ON public.dim_produtos TO agentes_vigia;

-- 3. Conferência
DO $$
DECLARE
    r RECORD;
    t TEXT;
    p TEXT;
BEGIN
    -- 3a. tudo o que os dois vigias leem é legível pelo robô (o novo e o que ele já lia)
    FOR r IN
        SELECT v.tab, trim(c.col) AS col FROM (VALUES
            ('public.fact_reclamacoes', 'marketplace,loja,id_caso,tipo,status,motivo_codigo,motivo_nome,numero_pedido,codigo_anuncio,sku,valor,item_exato,data_abertura,data_importacao'),
            ('public.fact_reputacao_loja', 'marketplace,loja,data,nivel,medalha,periodo_dias,vendas_periodo,taxa_reclamacao,taxa_atraso,taxa_cancelamento'),
            ('public.dim_kit_composicao', 'kit_sku,peca_sku,quantidade'),
            ('public.dim_produtos', 'sku,nome,categoria'),
            ('public.dim_sku_mapeamento', 'sku_errado,sku_correto'),
            ('public.dim_estoque_anuncio', 'marketplace,loja,anuncio_id,estoque_id,sku,titulo,ativo'),
            ('public.fact_estoque_diario', 'marketplace,loja,estoque_id,data,full_disponivel,full_em_transferencia,galpao_disponivel'),
            ('public.fact_vendas_snapshot', 'marketplace_origem,loja_origem,numero_pedido,data_venda,sku,codigo_anuncio,logistica,quantidade,margem_total'),
            ('public.fact_pedidos_itens_marketplace', 'marketplace,loja,numero_pedido,sku,id_anuncio_plataforma,data_venda'),
            ('agentes.vw_classe_atual', 'loja,anuncio,sku,classe'),
            ('agentes.vw_limite_atual', 'loja,regra,valor'),
            ('agentes.vw_loja_dono', 'loja,dono'),
            ('agentes.vw_config_atual', 'chave,valor')) v(tab, cols)
        CROSS JOIN LATERAL unnest(string_to_array(v.cols, ',')) AS c(col)
    LOOP
        IF NOT has_column_privilege('agentes_vigia', r.tab, r.col, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia não lê %.%. Nada foi gravado.', r.tab, r.col;
        END IF;
    END LOOP;

    -- 3b. o robô continua SEM escrita nessas tabelas
    FOREACH t IN ARRAY ARRAY['public.fact_reclamacoes', 'public.fact_reputacao_loja',
                             'public.dim_kit_composicao', 'public.dim_produtos'] LOOP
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

    -- 3c. nada a mais: detalhe (JSON da API) e os dados de dinheiro do caso ficam fechados
    FOREACH p IN ARRAY ARRAY['detalhe', 'pedido_id', 'pack_id', 'resultado', 'beneficiado', 'status_dinheiro'] LOOP
        IF has_column_privilege('agentes_vigia', 'public.fact_reclamacoes', p, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia lê a coluna % de fact_reclamacoes. Nada foi gravado.', p;
        END IF;
    END LOOP;
    IF has_column_privilege('agentes_vigia', 'public.fact_reputacao_loja', 'detalhe', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia lê detalhe de fact_reputacao_loja. Nada foi gravado.';
    END IF;
END
$$;

COMMIT;

-- 4. Prova (só leitura): 4 de 4 tabelas com a leitura nova
SELECT count(*) FILTER (WHERE ok) || ' de ' || count(*) AS ok
  FROM (VALUES
    (has_column_privilege('agentes_vigia', 'public.fact_reclamacoes', 'motivo_nome', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.fact_reputacao_loja', 'medalha', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.dim_kit_composicao', 'peca_sku', 'SELECT')),
    (has_column_privilege('agentes_vigia', 'public.dim_produtos', 'categoria', 'SELECT'))
  ) v(ok);
