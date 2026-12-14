-- =============================================================================
-- DESFAZ a ONDA 3 DE VIGIAS (onda3_vigias.sql): tira a leitura de agentes_vigia em
-- fact_mercado_busca, fact_mercado_vigia, dim_tags_anuncio.tag_status e plano_escala.
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala-onda3\sql\onda3_vigias_DESFAZER.sql (ramo feat/onda3-sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (uma transação). No fim: "ok = 4 de 4".
-- EFEITO: os vigias concorrente_preco, posicao_perdida e novo_sem_venda passam a parar
--   com "falta leitura para o robô" (o venda_concentrada não usa nenhuma das colunas).
--   Não toca no que as ondas 1 e 2 liberaram (tag_curva e codigo_anuncio ficam).
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- parte A
REVOKE SELECT (marketplace, capturado_em, busca, posicao, item_id, variacao, titulo, patrocinado, preco,
               preco_card, vendidos_mes)
    ON public.fact_mercado_busca FROM agentes_vigia;
REVOKE SELECT (marketplace, capturado_em, tipo, item_id, variacao, nosso_sku, titulo, loja_nome, preco, vendidos_mes)
    ON public.fact_mercado_vigia FROM agentes_vigia;

-- parte B
REVOKE SELECT (tag_status) ON public.dim_tags_anuncio FROM agentes_vigia;
REVOKE SELECT (loja, anuncio, situacao, data_inicio, encerrado_em) ON public.plano_escala FROM agentes_vigia;

DO $$
BEGIN
    IF has_any_column_privilege('agentes_vigia', 'public.fact_mercado_busca', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.fact_mercado_vigia', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia ainda lê o mercado (grant de tabela inteira?). Nada foi desfeito.';
    END IF;
    IF has_column_privilege('agentes_vigia', 'public.dim_tags_anuncio', 'tag_status', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.plano_escala', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia ainda lê a etiqueta de status ou o plano (grant de tabela inteira?). Nada foi desfeito.';
    END IF;
    IF NOT has_column_privilege('agentes_vigia', 'public.dim_tags_anuncio', 'tag_curva', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia perdeu dim_tags_anuncio.tag_curva (é das ondas anteriores). Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'OK: onda 3 desfeita.';
END
$$;

COMMIT;

-- Prova (só leitura): "4 de 4"
SELECT count(*) FILTER (WHERE ok) || ' de ' || count(*) AS ok
  FROM (VALUES
    (NOT has_any_column_privilege('agentes_vigia', 'public.fact_mercado_busca', 'SELECT')),
    (NOT has_any_column_privilege('agentes_vigia', 'public.fact_mercado_vigia', 'SELECT')),
    (NOT has_column_privilege('agentes_vigia', 'public.dim_tags_anuncio', 'tag_status', 'SELECT')),
    (NOT has_any_column_privilege('agentes_vigia', 'public.plano_escala', 'SELECT'))
  ) v(ok);
