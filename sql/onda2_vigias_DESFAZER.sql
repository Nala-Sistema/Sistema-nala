-- =============================================================================
-- DESFAZ onda2_vigias.sql (13/12/2026): tira do robô (agentes_vigia) a leitura dada
-- pela onda 2. Não mexe na leitura da onda 1 (loja e data de saúde e visitas ficam).
-- ONDE RODAR: Neon "Gestão Marketplaces" (still-shape-14526725), branch "production",
--             banco "neondb", credencial neondb_owner (SQL Editor), arquivo INTEIRO.
-- ANTES: voltar o código do nala-analises para antes do merge de feat/onda2 (senão os
--        6 vigias da onda 2 falham por falta de leitura; a rodada do dia segue).
-- =============================================================================
BEGIN;
SET LOCAL lock_timeout = '5s';

-- ---- desfaz a parte C
REVOKE SELECT (marketplace, codigo_anuncio, tipo_sinal, valor, valor_estimado, texto, detalhe)
    ON public.fact_saude_anuncio FROM agentes_vigia;
REVOKE SELECT (marketplace, codigo_anuncio, metrica, janela_dias, valor)
    ON public.fact_visitas_anuncio FROM agentes_vigia;

DO $$
BEGIN
    IF has_column_privilege('agentes_vigia', 'public.fact_saude_anuncio', 'valor', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.fact_visitas_anuncio', 'valor', 'SELECT') THEN
        RAISE EXCEPTION 'o robô ainda lê a nota ou as visitas (grant por tabela inteira?)';
    END IF;
    IF NOT has_column_privilege('agentes_vigia', 'public.fact_saude_anuncio', 'data', 'SELECT') THEN
        RAISE EXCEPTION 'tirou demais: a leitura da onda 1 (loja, data) sumiu';
    END IF;
    RAISE NOTICE 'onda2 parte C desfeita';
END $$;

-- ---- desfaz a parte B

REVOKE SELECT (marketplace, loja, estoque_id, classe) ON public.dim_classe_full FROM agentes_vigia;
REVOKE SELECT (tipo, marketplace, loja, codigo_anuncio, sku, valor, periodo_inicio, periodo_fim)
    ON public.fact_custos_extras FROM agentes_vigia;

DO $$
BEGIN
    IF has_any_column_privilege('agentes_vigia', 'public.dim_classe_full', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.fact_custos_extras', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia ainda lê dim_classe_full ou fact_custos_extras (grant de tabela inteira?). Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'OK: parte B da onda 2 desfeita.';
END
$$;

-- ---- desfaz a parte A

REVOKE SELECT (marketplace, loja, regra, objeto, motivo, silenciar_ate, medida_no_ciente, criado_em, encerrado_em)
    ON public.sinal_ciente FROM agentes_vigia;
REVOKE SELECT (data, marketplace, loja, regra, objeto, medida)
    ON public.sinal_historico FROM agentes_vigia;

DO $$
BEGIN
    IF has_any_column_privilege('agentes_vigia', 'public.sinal_ciente', 'SELECT')
       OR has_any_column_privilege('agentes_vigia', 'public.sinal_historico', 'SELECT') THEN
        RAISE EXCEPTION 'o robô ainda lê a tela (grant por tabela inteira?). Nada foi desfeito.';
    END IF;
    RAISE NOTICE 'onda2 parte A desfeita (visitas continuam, são da parte C)';
END $$;

COMMIT;

SELECT 'desfeito' AS ok;
