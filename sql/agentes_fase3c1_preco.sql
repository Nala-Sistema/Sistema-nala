-- =============================================================================
-- BASE DOS AGENTES — FASE 3c-1: foto diária de PREÇO por anúncio (ML e Shopee)
-- (aprovado pelo Thiago via [MESTRE] em 03/12/2026)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase3c1_preco.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (os blocos DO $$
--             têm ';' dentro).
-- QUANDO: fora da janela dos coletores (04:00 a 06:30, Brasília).
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_fase3c1_preco_DESFAZER.sql
-- DEPOIS: merge do ramo feat/preco-anuncio do nala-coletor-ml (é ele que grava).
--         ORDEM: este SQL PRIMEIRO. Ao contrário, o coletor só avisa "preço não
--         gravado" e o estoque segue normal (o preço vai em SAVEPOINT).
--
-- POR QUÊ
--   O vigia dos testes (3c-3) precisa ver, sem perguntar à gestora, se o preço
--   que o teste pede foi aplicado e QUANDO a promoção que vale acaba (o preço
--   sobe sozinho quando um DEAL termina: caso do Torx de R$ 31,99). Preço é
--   sempre "cheio alto + promoção". O estoque do ML só tinha o preço cheio.
--
-- O QUE FAZ
--   1. public.fact_preco_anuncio: 1 linha por anúncio (ML) ou variação
--      (Shopee) por DIA DA FOTO (Brasília). APPEND: a 1ª foto do dia fica; não
--      há UPDATE nem DELETE para os coletores.
--        preco_cheio / preco_final (o que o cliente paga, sem cupom e sem atacado)
--        promo_tipo / promo_id / promo_inicio / promo_fim  da promoção que VALE
--        todas_promocoes (jsonb): ML = cada promoção com fim + atacado (preço
--          por quantidade); Shopee = cada promoção do item/variação com fim.
--        promo_fim NULO com promo_id preenchido = "a fonte não deu o fim"
--          (nunca "sem fim").
--      Quem grava:
--        coletor_ads_ml       (coletor de estoque do ML, ~04:00) só MERCADO LIVRE
--        coletor_foto_shopee  (foto da Shopee, ~05:05)           só SHOPEE
--      Os dois só com INSERT (nas colunas), sem SELECT: o coletor usa
--      ON CONFLICT DO NOTHING sem alvo, que não precisa ler a tabela.
--   2. Gatilho: cada coletor só grava o seu marketplace (protege mesmo com a
--      credencial vazada). Para os outros usuários não faz nada.
--   3. public.vw_preco_atual (security_invoker): a ÚLTIMA foto de cada anúncio/
--      variação, com a data dela ("última conhecida") e dias para o fim da
--      promoção.
--   4. Leitura: agentes_leitura, patricia_leitura, larissa_leitura.
--      (agentes_vigia entra na 3c-3, quando o vigia dos testes passar a ler.)
--   5. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- TAMANHO: ~2.400 linhas/dia (~570 ML + ~1.850 Shopee) ≈ 1 MB/dia (o JSON é
-- enxuto; o bruto completo fica no banco do coletor, ml_bruto).
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Guarda: os papéis existem e não têm poder a mais -------------------------------
DO $$
DECLARE r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['coletor_ads_ml','coletor_foto_shopee','agentes_leitura',
                             'patricia_leitura','larissa_leitura'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
            RAISE EXCEPTION 'papel % não existe. Nada foi aplicado.', r;
        END IF;
    END LOOP;
END
$$;

-- 1. Tabela --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.fact_preco_anuncio (
    marketplace      text          NOT NULL CHECK (marketplace IN ('MERCADO LIVRE','SHOPEE')),
    loja             text          NOT NULL CHECK (length(btrim(loja)) BETWEEN 1 AND 60),
    anuncio_id       text          NOT NULL CHECK (length(btrim(anuncio_id)) BETWEEN 1 AND 40),
    variacao_id      text          NOT NULL DEFAULT '' CHECK (length(variacao_id) <= 40),
    data             date          NOT NULL,
    capturado_em     timestamptz   NOT NULL,
    sku              text          CHECK (length(sku) <= 200),
    preco_cheio      numeric(12,2) CHECK (preco_cheio > 0),
    preco_final      numeric(12,2) NOT NULL CHECK (preco_final > 0),
    promo_tipo       text          CHECK (length(promo_tipo) <= 60),
    promo_id         text          CHECK (length(promo_id) <= 80),
    promo_inicio     timestamptz,
    promo_fim        timestamptz,
    todas_promocoes  jsonb         CHECK (pg_column_size(todas_promocoes) <= 20000),
    gravado_em       timestamptz   NOT NULL DEFAULT now(),
    CONSTRAINT pk_preco_anuncio PRIMARY KEY (marketplace, loja, anuncio_id, variacao_id, data),
    -- data = dia da foto em Brasília (UTC-3 fixo: o Brasil não tem horário de verão desde 2019)
    CONSTRAINT ck_preco_data CHECK (data = (capturado_em AT TIME ZONE 'UTC' - interval '3 hours')::date),
    CONSTRAINT ck_preco_promo CHECK (promo_fim IS NULL OR promo_id IS NOT NULL)
);

COMMENT ON TABLE public.fact_preco_anuncio IS
    'Foto diária de preço por anúncio (ML: variacao_id = '''') ou variação (Shopee), '
    'Fase 3c-1 da Base dos Agentes (03/12/2026). APPEND: 1ª foto do dia fica. '
    'preco_final = o que o cliente paga sem cupom/atacado; promo_* = a promoção que VALE '
    'na foto; promo_fim NULO com promo_id = a fonte não deu o fim. data = dia da foto '
    '(Brasília), NÃO D-1. Shopee: anuncio_id = item_id (casa com dim_estoque_anuncio, NÃO '
    'com fact_vendas_snapshot.codigo_anuncio, que é o SKU-pai). Gravam: coletor_ads_ml (ML) '
    'e coletor_foto_shopee (Shopee), nala-coletor-ml, coletor/preco.py.';
COMMENT ON COLUMN public.fact_preco_anuncio.todas_promocoes IS
    'ML: {precos:[{id,tipo,valor,inicio,fim}], atacado:[{a_partir_de,percentual,so_empresa}]}; '
    'Shopee: {promocoes:[{tipo,id,preco,inicio,fim}]}. NULO = a resposta das promoções não veio.';

CREATE INDEX IF NOT EXISTS ix_preco_anuncio_dia ON public.fact_preco_anuncio (data);

-- 2. Gatilho: cada coletor só grava o seu marketplace ---------------------------------
CREATE OR REPLACE FUNCTION public.fn_preco_anuncio_guarda()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF current_user = 'coletor_ads_ml' AND NEW.marketplace IS DISTINCT FROM 'MERCADO LIVRE' THEN
        RAISE EXCEPTION 'coletor_ads_ml só grava preço do MERCADO LIVRE (veio %)', NEW.marketplace
            USING ERRCODE = 'check_violation';
    END IF;
    IF current_user = 'coletor_foto_shopee' AND NEW.marketplace IS DISTINCT FROM 'SHOPEE' THEN
        RAISE EXCEPTION 'coletor_foto_shopee só grava preço da SHOPEE (veio %)', NEW.marketplace
            USING ERRCODE = 'check_violation';
    END IF;
    IF current_user IN ('coletor_ads_ml','coletor_foto_shopee') THEN
        NEW.gravado_em := now();                       -- o coletor não escolhe a hora
        IF NEW.capturado_em > now() + interval '10 minutes' THEN
            RAISE EXCEPTION 'foto de preço no futuro (%)', NEW.capturado_em
                USING ERRCODE = 'check_violation';
        END IF;
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION public.fn_preco_anuncio_guarda() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_preco_anuncio_guarda ON public.fact_preco_anuncio;
CREATE TRIGGER tg_preco_anuncio_guarda
    BEFORE INSERT ON public.fact_preco_anuncio
    FOR EACH ROW EXECUTE FUNCTION public.fn_preco_anuncio_guarda();

-- 3. View: última foto conhecida ---------------------------------------------------------
CREATE OR REPLACE VIEW public.vw_preco_atual WITH (security_invoker = true) AS
SELECT DISTINCT ON (p.marketplace, p.loja, p.anuncio_id, p.variacao_id)
       p.marketplace, p.loja, p.anuncio_id, p.variacao_id, p.sku,
       p.data            AS data_foto,
       (now() AT TIME ZONE 'UTC' - interval '3 hours')::date - p.data AS dias_desde_foto,
       p.preco_cheio, p.preco_final,
       round(100 * (1 - p.preco_final / NULLIF(p.preco_cheio, 0)), 1) AS desconto_pct,
       p.promo_tipo, p.promo_id, p.promo_inicio, p.promo_fim,
       CASE WHEN p.promo_fim IS NOT NULL
            THEN (p.promo_fim AT TIME ZONE 'UTC' - interval '3 hours')::date
                 - (now() AT TIME ZONE 'UTC' - interval '3 hours')::date END AS dias_para_fim,
       p.todas_promocoes, p.capturado_em
  FROM public.fact_preco_anuncio p
 ORDER BY p.marketplace, p.loja, p.anuncio_id, p.variacao_id, p.data DESC;

COMMENT ON VIEW public.vw_preco_atual IS
    'Última foto de preço de cada anúncio/variação (data_foto = "última conhecida"; '
    'dias_desde_foto > 1 = anúncio saiu da foto ou coletor falhou). dias_para_fim < 0 = '
    'a promoção da última foto já acabou. Fase 3c-1, 03/12/2026.';

-- 4. Permissões --------------------------------------------------------------------------
REVOKE ALL ON public.fact_preco_anuncio FROM PUBLIC, coletor_ads_ml, coletor_foto_shopee,
    agentes_leitura, patricia_leitura, larissa_leitura;
REVOKE ALL ON public.vw_preco_atual FROM PUBLIC, coletor_ads_ml, coletor_foto_shopee,
    agentes_leitura, patricia_leitura, larissa_leitura;

GRANT INSERT (marketplace, loja, anuncio_id, variacao_id, data, capturado_em, sku,
              preco_cheio, preco_final, promo_tipo, promo_id, promo_inicio, promo_fim,
              todas_promocoes)
    ON public.fact_preco_anuncio TO coletor_ads_ml, coletor_foto_shopee;

GRANT SELECT ON public.fact_preco_anuncio, public.vw_preco_atual
    TO agentes_leitura, patricia_leitura, larissa_leitura;

-- 5. Conferência -------------------------------------------------------------------------
DO $$
DECLARE r text; t text;
BEGIN
    -- 5a. coletores: só INSERT, nas colunas do desenho, nada de ler/alterar/apagar
    FOREACH r IN ARRAY ARRAY['coletor_ads_ml','coletor_foto_shopee'] LOOP
        IF NOT has_table_privilege(r, 'public.fact_preco_anuncio', 'INSERT') AND
           NOT has_any_column_privilege(r, 'public.fact_preco_anuncio', 'INSERT') THEN
            RAISE EXCEPTION '% ficou sem INSERT em fact_preco_anuncio. Nada foi gravado.', r;
        END IF;
        IF has_any_column_privilege(r, 'public.fact_preco_anuncio', 'SELECT')
           OR has_any_column_privilege(r, 'public.fact_preco_anuncio', 'UPDATE')
           OR has_table_privilege(r, 'public.fact_preco_anuncio', 'DELETE')
           OR has_table_privilege(r, 'public.fact_preco_anuncio', 'TRUNCATE')
           OR has_table_privilege(r, 'public.fact_preco_anuncio', 'TRIGGER')
           OR has_table_privilege(r, 'public.fact_preco_anuncio', 'REFERENCES')
           OR has_table_privilege(r, 'public.vw_preco_atual', 'SELECT') THEN
            RAISE EXCEPTION '% tem acesso a mais no preço. Nada foi gravado.', r;
        END IF;
        IF has_column_privilege(r, 'public.fact_preco_anuncio', 'gravado_em', 'INSERT') THEN
            RAISE EXCEPTION '% pode escolher gravado_em. Nada foi gravado.', r;
        END IF;
    END LOOP;
    -- 5b. leitores: só SELECT
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        FOREACH t IN ARRAY ARRAY['public.fact_preco_anuncio','public.vw_preco_atual'] LOOP
            IF NOT has_table_privilege(r, t, 'SELECT') THEN
                RAISE EXCEPTION '% ficou sem SELECT em %. Nada foi gravado.', r, t;
            END IF;
            IF has_any_column_privilege(r, t, 'INSERT') OR has_any_column_privilege(r, t, 'UPDATE')
               OR has_table_privilege(r, t, 'DELETE') THEN
                RAISE EXCEPTION '% pode gravar em %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
    END LOOP;
    -- 5c. ninguém de fora (o robô entra na 3c-3)
    IF has_table_privilege('agentes_vigia', 'public.fact_preco_anuncio', 'SELECT')
       OR has_table_privilege('public', 'public.fact_preco_anuncio', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia/PUBLIC lê o preço antes da 3c-3. Nada foi gravado.';
    END IF;
    -- 5d. gatilho e view no lugar
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'tg_preco_anuncio_guarda'
                    AND tgrelid = 'public.fact_preco_anuncio'::regclass AND NOT tgisinternal) THEN
        RAISE EXCEPTION 'gatilho tg_preco_anuncio_guarda ausente. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE oid = 'public.vw_preco_atual'::regclass
                    AND 'security_invoker=true' = ANY (reloptions)) THEN
        RAISE EXCEPTION 'vw_preco_atual sem security_invoker. Nada foi gravado.';
    END IF;
    RAISE NOTICE 'Fase 3c-1 conferida: fact_preco_anuncio + gatilho + vw_preco_atual.';
END
$$;

COMMIT;

-- =============================================================================
-- CONFERÊNCIA DEPOIS DA 1ª RODADA DOS COLETORES (dia seguinte, depois das 06:30):
--   SELECT marketplace, loja, data, count(*) linhas, count(promo_id) com_promo,
--          count(promo_fim) com_fim, min(promo_fim)::date primeiro_fim
--     FROM public.fact_preco_anuncio GROUP BY 1,2,3 ORDER BY 3 DESC, 1, 2;
-- Esperado: ML-LPT/ML-Nala/ML-YanniRJ/ML-YanniSP ≈ anúncios ativos de cada uma;
-- Shopee (nome do sistema: "Shopee Lithouse(Nala)", "Shopee-LPT",
-- "Shopee Litstore(Yanni)") ≈ variações ativas.
-- =============================================================================
