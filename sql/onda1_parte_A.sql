-- =============================================================================
-- ONDA 1, PARTE A (12/12/2026) — MODO SOMBRA DOS VIGIAS, LEITURA DO VIGIA DE
-- DADO ATRASADO E AVISO "ONTEM NÃO TEVE RODADA"
-- (frente [BASE ONDA1-A], mural #342; construção autorizada pelo Thiago em 12/12)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\onda1_parte_A.sql
--          (vem na branch feat/onda1-sql; na worktree:
--           C:\Users\thiag\Sistema-nala-onda1\sql\onda1_parte_A.sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor (já abre como ele).
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez (os blocos DO $$ têm
--             ';' dentro). A última linha mostra "ok = 5 de 5".
-- QUANDO: fora da janela dos coletores (04:00 a 06:45, Brasília) e fora das 08:00
--         (o robô). ANTES do merge do nala-analises (feat/onda1-dado-atrasado) e
--         ANTES dos outros arquivos da Onda 1 que gravem em agentes.vigia_sombra.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- PRÉ-REQUISITO: Fases 3a e 3b e vigias_dez_leitura.sql já rodados (estão).
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\onda1_parte_A_DESFAZER.sql
--
-- O QUE FAZ
--   1. agentes.vigia_sombra (só INSERT e SELECT): o que cada vigia em teste TERIA
--      alarmado. Uma linha por alarme por dia + 1 linha 'rodada' por dia em que o
--      vigia rodou (medida = quantos alarmes achou). Autor, hora, dia e marketplace
--      são do banco. O mesmo vigia + regra + loja + anúncio não repete no dia.
--   2. Permissões dessa tabela: o robô (agentes_vigia) e o Mestre (agentes_leitura)
--      leem e inserem; Patricia e Larissa só leem; ninguém altera nem apaga.
--   3. GRANT SELECT por COLUNA para o robô: só datas de coleta e loja das tabelas que
--      o vigia de dado atrasado confere. Nenhum valor, pedido ou dado de comprador.
--   4. agentes.envio aceita o motivo 'sem_rodada' (aviso de que ontem o robô não
--      rodou). O gatilho que já existe garante 1 por dia.
--   5. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- O QUE NÃO FAZ: não liga vigia nenhum (sem a chave vigia_<nome>_modo, é sombra);
-- não mexe em agentes.alarme nem no mural.
-- TAMANHO: tabela vazia. ~1 KB por alarme por dia. Instantâneo.
-- ATENÇÃO: rodar DE NOVO a 3b (agentes_fase3b_avisos.sql) acusa "objeto inesperado";
--   se um dia precisar, rodar este arquivo outra vez depois.
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 0. Pré-condições ------------------------------------------------------------------
DO $$
DECLARE
    x text;
BEGIN
    FOREACH x IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = x) THEN
            RAISE EXCEPTION 'papel % não existe. Nada foi aplicado.', x;
        END IF;
    END LOOP;
    FOREACH x IN ARRAY ARRAY['agentes.alarme','agentes.envio','agentes.vw_config_atual','public.dim_lojas',
                             'public.fact_vendas_snapshot','public.fact_pedidos_itens_marketplace',
                             'public.fact_pedidos_itens_amazon','public.fact_estoque_diario',
                             'public.fact_preco_anuncio','public.fact_visitas_anuncio',
                             'public.fact_saude_anuncio','public.fact_reclamacoes',
                             'public.fact_reputacao_loja','public.fact_ads_campanha_config',
                             'public.fact_ads_performance','public.fact_ads_diario_loja',
                             'public.dim_fonte_dados'] LOOP
        IF to_regclass(x) IS NULL THEN
            RAISE EXCEPTION '% não existe. Nada foi aplicado.', x;
        END IF;
    END LOOP;
END
$$;

-- 1. Tabela da sombra ---------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.vigia_sombra (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    dia          date        NOT NULL,                              -- São Paulo (o gatilho preenche)
    tipo         text        NOT NULL DEFAULT 'alarme' CHECK (tipo IN ('alarme','rodada')),
    vigia        text        NOT NULL CHECK (vigia ~ '^[a-z][a-z0-9_]{2,40}$'),
    regra        text        NOT NULL CHECK (regra ~ '^[a-z][a-z0-9_]{2,40}$'),
    marketplace  text        CHECK (length(marketplace) <= 40),     -- o gatilho preenche pela loja
    loja         text        CHECK (length(loja) <= 60),
    anuncio      text        CHECK (length(btrim(anuncio)) BETWEEN 1 AND 60),
    sku          text        CHECK (length(sku) <= 200),
    titulo       text        CHECK (length(titulo) <= 300),
    medida       numeric,
    limite       numeric,
    cor          text        CHECK (cor IN ('vermelho','amarelo')),
    em_jogo_rs   numeric     CHECK (em_jogo_rs BETWEEN -100000000 AND 100000000),
    causa        text        CHECK (length(causa) <= 2000),
    resumo       text        CHECK (length(resumo) <= 2000),
    dono         text        CHECK (dono IN ('thiago','patricia','larissa','andre','mestre','escala')),
    janela       text        CHECK (length(janela) <= 60),
    detalhe      jsonb       CHECK (pg_column_size(detalhe) <= 20000),
    CONSTRAINT vigia_sombra_coerente CHECK (
        CASE WHEN tipo = 'alarme' THEN loja IS NOT NULL AND anuncio IS NOT NULL AND cor IS NOT NULL
             ELSE regra = 'rodada' AND loja IS NULL AND anuncio IS NULL AND cor IS NULL END)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_vigia_sombra_dia
    ON agentes.vigia_sombra (vigia, dia, tipo, regra, loja, anuncio) NULLS NOT DISTINCT;

COMMENT ON TABLE agentes.vigia_sombra IS
    'Modo sombra dos vigias (Onda 1, 12/12/2026): o que o vigia em teste TERIA alarmado. '
    'tipo alarme = 1 por vigia+regra+loja+anúncio por dia; tipo rodada = o vigia rodou nesse dia '
    '(medida = quantos alarmes). Ninguém é avisado. APPEND-ONLY. Resumo: sombra.py resumo. '
    'Para ligar: agentes.config, chave vigia_<nome>_modo = ligado.';

-- mesmas travas do agentes.alarme: assim a sombra já acusa o que o alarme recusaria
CREATE OR REPLACE FUNCTION agentes.vigia_sombra_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    mkt text;
BEGIN
    NEW.autor       := session_user;
    NEW.criado_em   := now();
    NEW.dia         := (now() AT TIME ZONE 'America/Sao_Paulo')::date;
    NEW.marketplace := NULL;
    IF NEW.tipo = 'alarme' THEN
        SELECT l.marketplace INTO mkt FROM public.dim_lojas l WHERE l.loja = NEW.loja;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja USING ERRCODE = 'check_violation';
        END IF;
        NEW.marketplace := mkt;
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.vigia_sombra_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_vigia_sombra_carimbar ON agentes.vigia_sombra;
CREATE TRIGGER tg_vigia_sombra_carimbar
    BEFORE INSERT ON agentes.vigia_sombra
    FOR EACH ROW EXECUTE FUNCTION agentes.vigia_sombra_carimbar();

-- 2. Permissões da tabela nova ------------------------------------------------------
REVOKE ALL ON agentes.vigia_sombra
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
REVOKE ALL ON SEQUENCE agentes.vigia_sombra_id_seq
    FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
GRANT SELECT ON agentes.vigia_sombra
    TO agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
GRANT INSERT (criado_em, autor, dia, tipo, vigia, regra, marketplace, loja, anuncio, sku, titulo,
              medida, limite, cor, em_jogo_rs, causa, resumo, dono, janela, detalhe)
    ON agentes.vigia_sombra TO agentes_leitura, agentes_vigia;
GRANT USAGE ON SEQUENCE agentes.vigia_sombra_id_seq TO agentes_leitura, agentes_vigia;

-- 3. O que o vigia de dado atrasado lê (o robô já lê fact_ads_performance e dim_lojas
--    inteiras; o resto é só loja + datas) -------------------------------------------
GRANT SELECT (loja, data, data_captura)               ON public.fact_estoque_diario            TO agentes_vigia;
GRANT SELECT (loja, data, capturado_em)               ON public.fact_preco_anuncio             TO agentes_vigia;
GRANT SELECT (loja, data, data_importacao)            ON public.fact_visitas_anuncio           TO agentes_vigia;
GRANT SELECT (loja, data, data_importacao)            ON public.fact_saude_anuncio             TO agentes_vigia;
GRANT SELECT (loja, data_captura, status_campanha)    ON public.fact_ads_campanha_config       TO agentes_vigia;
GRANT SELECT (loja, data, marketplace, data_importacao) ON public.fact_ads_diario_loja         TO agentes_vigia;
GRANT SELECT (loja_origem, data_venda, data_processamento) ON public.fact_vendas_snapshot      TO agentes_vigia;
GRANT SELECT (loja, data_venda, atualizado_coleta_em) ON public.fact_pedidos_itens_marketplace TO agentes_vigia;
GRANT SELECT (loja, data_venda, coletado_em)          ON public.fact_pedidos_itens_amazon      TO agentes_vigia;
GRANT SELECT (loja, data, data_importacao)            ON public.fact_reputacao_loja            TO agentes_vigia;
GRANT SELECT (loja, data_importacao)                  ON public.fact_reclamacoes               TO agentes_vigia;
GRANT SELECT (loja, assunto, fonte)                   ON public.dim_fonte_dados                TO agentes_vigia;

-- 4. Motivo novo de aviso: 'sem_rodada' (ontem o robô não rodou) --------------------
ALTER TABLE agentes.envio DROP CONSTRAINT IF EXISTS envio_motivo_check;
ALTER TABLE agentes.envio ADD CONSTRAINT envio_motivo_check
    CHECK (motivo IN ('diario','falha','atraso','teste','sem_rodada'));

-- 5. Conferência --------------------------------------------------------------------
DO $$
DECLARE
    r RECORD;
    x text;
BEGIN
    -- 5a. a tabela da sombra: ninguém altera, apaga nem escolhe o id
    FOREACH x IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        IF NOT has_table_privilege(x, 'agentes.vigia_sombra', 'SELECT') THEN
            RAISE EXCEPTION '% não lê a sombra. Nada foi gravado.', x;
        END IF;
        IF has_table_privilege(x, 'agentes.vigia_sombra', 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
           OR has_any_column_privilege(x, 'agentes.vigia_sombra', 'UPDATE, REFERENCES')
           OR has_column_privilege(x, 'agentes.vigia_sombra', 'id', 'INSERT')
           OR has_sequence_privilege(x, 'agentes.vigia_sombra_id_seq', 'UPDATE') THEN
            RAISE EXCEPTION '% pode alterar/apagar a sombra ou escolher o id. Nada foi gravado.', x;
        END IF;
        IF has_any_column_privilege(x, 'agentes.vigia_sombra', 'INSERT') <> (x IN ('agentes_leitura','agentes_vigia')) THEN
            RAISE EXCEPTION '% com INSERT errado na sombra. Nada foi gravado.', x;
        END IF;
    END LOOP;
    IF has_table_privilege('public', 'agentes.vigia_sombra', 'SELECT') THEN
        RAISE EXCEPTION 'PUBLIC lê a sombra. Nada foi gravado.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = 'agentes.vigia_sombra'::regclass
                      AND tgname = 'tg_vigia_sombra_carimbar' AND tgenabled = 'O') THEN
        RAISE EXCEPTION 'gatilho da sombra não está ativo. Nada foi gravado.';
    END IF;

    -- 5b. o robô lê cada coluna que o vigia usa
    FOR r IN SELECT * FROM (VALUES
        ('fact_estoque_diario','loja'), ('fact_estoque_diario','data'), ('fact_estoque_diario','data_captura'),
        ('fact_preco_anuncio','loja'), ('fact_preco_anuncio','data'), ('fact_preco_anuncio','capturado_em'),
        ('fact_visitas_anuncio','loja'), ('fact_visitas_anuncio','data'), ('fact_visitas_anuncio','data_importacao'),
        ('fact_saude_anuncio','loja'), ('fact_saude_anuncio','data'), ('fact_saude_anuncio','data_importacao'),
        ('fact_ads_campanha_config','loja'), ('fact_ads_campanha_config','data_captura'),
        ('fact_ads_campanha_config','status_campanha'), ('fact_ads_performance','loja'),
        ('fact_ads_performance','data'), ('fact_ads_diario_loja','loja'), ('fact_ads_diario_loja','data'),
        ('fact_ads_diario_loja','marketplace'), ('fact_ads_diario_loja','data_importacao'),
        ('fact_vendas_snapshot','loja_origem'), ('fact_vendas_snapshot','data_venda'),
        ('fact_vendas_snapshot','data_processamento'), ('fact_pedidos_itens_marketplace','loja'),
        ('fact_pedidos_itens_marketplace','data_venda'), ('fact_pedidos_itens_marketplace','atualizado_coleta_em'),
        ('fact_pedidos_itens_amazon','loja'), ('fact_pedidos_itens_amazon','data_venda'),
        ('fact_pedidos_itens_amazon','coletado_em'), ('fact_reputacao_loja','loja'), ('fact_reputacao_loja','data'),
        ('fact_reputacao_loja','data_importacao'), ('fact_reclamacoes','loja'), ('fact_reclamacoes','data_importacao'),
        ('dim_fonte_dados','loja'), ('dim_fonte_dados','assunto'), ('dim_fonte_dados','fonte'),
        ('dim_lojas','loja'), ('dim_lojas','marketplace'), ('dim_lojas','visivel_no_painel')) v(tab, col)
    LOOP
        IF NOT has_column_privilege('agentes_vigia', 'public.' || r.tab, r.col, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia não lê %.%. Nada foi gravado.', r.tab, r.col;
        END IF;
    END LOOP;

    -- 5c. e continua sem escrever em nenhuma tabela do sistema
    FOR r IN SELECT c.oid, c.relname FROM pg_class c
              WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r','p','v','m','f')
    LOOP
        IF has_table_privilege('agentes_vigia', r.oid, 'INSERT, UPDATE, DELETE, TRUNCATE')
           OR has_any_column_privilege('agentes_vigia', r.oid, 'INSERT, UPDATE') THEN
            RAISE EXCEPTION 'agentes_vigia pode escrever em public.%. Nada foi gravado.', r.relname;
        END IF;
    END LOOP;

    -- 5d. o aviso novo é aceito, e a regra velha do envio continua
    IF (SELECT pg_get_constraintdef(oid) FROM pg_constraint
         WHERE conrelid = 'agentes.envio'::regclass AND conname = 'envio_motivo_check') NOT LIKE '%sem_rodada%' THEN
        RAISE EXCEPTION 'agentes.envio não aceita o motivo sem_rodada. Nada foi gravado.';
    END IF;

    RAISE NOTICE 'OK Onda 1 parte A: vigia_sombra, leitura do vigia de dado atrasado e motivo sem_rodada.';
END
$$;

COMMIT;

-- 6. Prova (só leitura) -------------------------------------------------------------
SELECT count(*) FILTER (WHERE ok) || ' de ' || count(*) AS ok
  FROM (VALUES
    (to_regclass('agentes.vigia_sombra') IS NOT NULL),
    (has_column_privilege('agentes_vigia', 'agentes.vigia_sombra', 'regra', 'INSERT')),
    (NOT has_table_privilege('agentes_vigia', 'agentes.vigia_sombra', 'UPDATE, DELETE')),
    (has_column_privilege('agentes_vigia', 'public.fact_visitas_anuncio', 'data_importacao', 'SELECT')),
    ((SELECT pg_get_constraintdef(oid) LIKE '%sem_rodada%' FROM pg_constraint
       WHERE conrelid = 'agentes.envio'::regclass AND conname = 'envio_motivo_check'))
  ) v(ok);
