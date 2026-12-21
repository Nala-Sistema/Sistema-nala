-- C58 — RESTRIÇÕES por item (não vai ao Full, sem FBA, sem ads, não baixar preço,
-- não disputar Buy Box, priorizar uma loja).  Frente [BASE C58], aprovado Thiago/Mestre 21/12/2026.
-- Projeto Neon: "Gestão Marketplaces" (still-shape-14526725) · branch: production · db: neondb
-- Credencial: neondb_owner, no SQL Editor do Neon (console.neon.tech)
-- Caminho: C:\Users\thiag\Sistema-nala\sql\restricao_c58.sql
-- Uma transação; pode rodar de novo (IF NOT EXISTS / OR REPLACE; permissões só dos objetos novos).
--
-- POR QUE: a classificação guarda UMA classe por anúncio (vw_classe_atual). "Não vai ao Full" não é uma
-- fase: um item pode ser QUEIMANDO e não ir ao Full, e as decisões da Larissa (#461/#462) valem para
-- itens que nem estão em queima. Então a restrição é uma tabela à parte, no mesmo desenho do schema
-- agentes: SÓ ACRÉSCIMO (nada de UPDATE/DELETE), autor e hora carimbados pelo banco.
--
-- O QUE FAZ
--   1. agentes.restricao — uma linha por restrição. Vale para um ANÚNCIO (loja + anúncio) OU para um SKU
--      (em uma loja ou em todas: loja NULL). Motivo e validade ("ate") OBRIGATÓRIOS.
--      Tipos: nao_vai_full | sem_fba | sem_ads | nao_baixar_preco | nao_disputar_buybox | priorizar_loja
--      (priorizar_loja exige "preferida" = a loja que deve vender).
--      "detalhe" (jsonb, opcional) fica livre para um piso de preço ou prazo por item no futuro, sem
--      precisar de coluna nova.
--   2. Encerrar antes do prazo = linha nova com encerra_id (o gatilho copia tipo, loja, anúncio, SKU e
--      datas da restrição encerrada). Nada se edita.
--   3. Gatilho: carimba autor e hora; confere loja e "preferida" em dim_lojas; o marketplace vem de lá;
--      SKU em maiúsculas.
--   4. agentes.vw_restricao_atual — as restrições NÃO encerradas, com vigente (desde <= hoje <= ate),
--      futura e vencida (ate < hoje). Quem lê deve usar vigente (função comum: restricoes.py).
--   5. Permissões: SELECT para agentes_leitura, patricia_leitura, larissa_leitura e agentes_vigia (o robô);
--      INSERT por coluna (sem id) só para os três primeiros. O robô NÃO grava restrição.
--
-- O QUE NÃO FAZ: não mexe em classificacao, nem em nenhuma tabela ou view existente; não revoga nada
-- de ninguém (só os objetos novos). "ate" continua opcional na classificacao (as 34 QUEIMANDO antigas
-- seguem valendo até a dona dar a data); a obrigatoriedade nas marcações novas é do mural.py.
--
-- Desfazer: restricao_c58_DESFAZER.sql (mesma pasta). O código funciona antes e depois deste SQL:
-- sem a tabela, o restricoes.py avisa e segue só com a classificação.

BEGIN;

SET LOCAL lock_timeout = '5s';

-- 1. Tabela -------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.restricao (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    tipo         text        NOT NULL
                 CHECK (tipo IN ('nao_vai_full','sem_fba','sem_ads','nao_baixar_preco',
                                 'nao_disputar_buybox','priorizar_loja')),
    marketplace  text        CHECK (length(marketplace) <= 40),     -- o gatilho preenche pela loja
    loja         text        CHECK (length(loja) <= 60),            -- NULL = todas as lojas (só com SKU)
    anuncio      text        CHECK (anuncio ~ '^[A-Za-z0-9][A-Za-z0-9_.-]{2,59}$'),
    sku          text        CHECK (sku ~ '^[A-Za-z0-9][A-Za-z0-9_./ -]{0,58}[A-Za-z0-9_.-]$'),  -- barra e espaço só no meio; vírgula nunca
    preferida    text        CHECK (length(preferida) <= 60),       -- só priorizar_loja: a loja que vende
    motivo       text        NOT NULL CHECK (length(btrim(motivo)) BETWEEN 1 AND 2000),
    desde        date        NOT NULL DEFAULT (now() AT TIME ZONE 'America/Sao_Paulo')::date,
    ate          date        NOT NULL,                              -- validade obrigatória
    detalhe      jsonb,                                             -- livre (ex.: piso de preço futuro)
    encerra_id   bigint      REFERENCES agentes.restricao(id),      -- linha que encerra outra
    responde_a   bigint      REFERENCES agentes.mural(id),
    CONSTRAINT restricao_alvo CHECK (anuncio IS NOT NULL OR sku IS NOT NULL),
    CONSTRAINT restricao_anuncio_com_loja CHECK (anuncio IS NULL OR loja IS NOT NULL),
    CONSTRAINT restricao_preferida CHECK ((tipo = 'priorizar_loja') = (preferida IS NOT NULL)),
    CONSTRAINT restricao_ate_depois CHECK (ate >= desde),
    CONSTRAINT restricao_datas_razoaveis CHECK (
        desde BETWEEN DATE '2024-01-01' AND DATE '2030-12-31' AND ate <= DATE '2030-12-31'),
    CONSTRAINT restricao_detalhe_objeto CHECK (detalhe IS NULL OR jsonb_typeof(detalhe) = 'object')
);
CREATE INDEX IF NOT EXISTS ix_restricao_sku    ON agentes.restricao (sku, loja);
CREATE INDEX IF NOT EXISTS ix_restricao_anuncio ON agentes.restricao (loja, anuncio);
CREATE INDEX IF NOT EXISTS ix_restricao_encerra ON agentes.restricao (encerra_id);

-- 2. Gatilho -------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agentes.restricao_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    alvo agentes.restricao%ROWTYPE;
    mkt  text;
BEGIN
    IF NEW.encerra_id IS NOT NULL THEN
        SELECT * INTO alvo FROM agentes.restricao WHERE id = NEW.encerra_id;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'restrição % não existe', NEW.encerra_id USING ERRCODE = 'check_violation';
        END IF;
        IF alvo.encerra_id IS NOT NULL THEN
            RAISE EXCEPTION 'a restrição % já é um encerramento', NEW.encerra_id
                USING ERRCODE = 'check_violation';
        END IF;
        -- o encerramento herda tudo da restrição encerrada (só de, motivo e responde_a vêm do cliente)
        NEW.tipo := alvo.tipo;           NEW.marketplace := alvo.marketplace;
        NEW.loja := alvo.loja;           NEW.anuncio := alvo.anuncio;
        NEW.sku := alvo.sku;             NEW.preferida := alvo.preferida;
        NEW.desde := alvo.desde;         NEW.ate := alvo.ate;
        NEW.detalhe := alvo.detalhe;
    END IF;
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF NEW.sku IS NOT NULL THEN
        NEW.sku := upper(btrim(NEW.sku));
    END IF;
    IF NEW.loja IS NOT NULL THEN
        SELECT l.marketplace INTO mkt FROM public.dim_lojas l WHERE l.loja = NEW.loja;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja USING ERRCODE = 'check_violation';
        END IF;
        NEW.marketplace := mkt;          -- vem do cadastro, não do cliente
    ELSE
        NEW.marketplace := NULL;
    END IF;
    IF NEW.preferida IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM public.dim_lojas l WHERE l.loja = NEW.preferida) THEN
        RAISE EXCEPTION 'loja preferida "%" não existe em dim_lojas', NEW.preferida
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.restricao_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_restricao_carimbar ON agentes.restricao;
CREATE TRIGGER tg_restricao_carimbar
    BEFORE INSERT ON agentes.restricao
    FOR EACH ROW EXECUTE FUNCTION agentes.restricao_carimbar();

-- 3. View: o que está em pé (não encerrado) --------------------------------------------
CREATE OR REPLACE VIEW agentes.vw_restricao_atual
WITH (security_invoker = true) AS
SELECT r.id, r.criado_em, r.autor, r.de, r.tipo, r.marketplace, r.loja, r.anuncio, r.sku, r.preferida,
       r.motivo, r.desde, r.ate, r.detalhe, r.responde_a,
       (r.desde <= (now() AT TIME ZONE 'America/Sao_Paulo')::date
        AND r.ate >= (now() AT TIME ZONE 'America/Sao_Paulo')::date)   AS vigente,
       (r.desde >  (now() AT TIME ZONE 'America/Sao_Paulo')::date)     AS futura,
       (r.ate   <  (now() AT TIME ZONE 'America/Sao_Paulo')::date)     AS vencida
  FROM agentes.restricao r
 WHERE r.encerra_id IS NULL
   AND NOT EXISTS (SELECT 1 FROM agentes.restricao e WHERE e.encerra_id = r.id);

-- 4. Permissões (só os objetos novos; nada de REVOKE no resto do schema) -----------------
REVOKE ALL ON agentes.restricao, agentes.vw_restricao_atual FROM PUBLIC;
REVOKE ALL ON SEQUENCE agentes.restricao_id_seq FROM PUBLIC;
GRANT SELECT ON agentes.restricao, agentes.vw_restricao_atual
      TO agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
GRANT INSERT (criado_em, autor, de, tipo, marketplace, loja, anuncio, sku, preferida, motivo,
              desde, ate, detalhe, encerra_id, responde_a)
      ON agentes.restricao TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT USAGE ON SEQUENCE agentes.restricao_id_seq TO agentes_leitura, patricia_leitura, larissa_leitura;

-- 5. Conferência -----------------------------------------------------------------------
DO $$
DECLARE
    r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        IF has_table_privilege(r, 'agentes.restricao', 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
           OR has_any_column_privilege(r, 'agentes.restricao', 'UPDATE, REFERENCES') THEN
            RAISE EXCEPTION '% pode alterar/apagar agentes.restricao. Nada foi gravado.', r;
        END IF;
        IF NOT has_table_privilege(r, 'agentes.restricao', 'SELECT')
           OR NOT has_column_privilege(r, 'agentes.restricao', 'de', 'INSERT') THEN
            RAISE EXCEPTION '% ficou sem SELECT/INSERT em agentes.restricao. Nada foi gravado.', r;
        END IF;
        IF has_column_privilege(r, 'agentes.restricao', 'id', 'INSERT') THEN
            RAISE EXCEPTION '% pode escolher o id em agentes.restricao. Nada foi gravado.', r;
        END IF;
        IF NOT has_sequence_privilege(r, 'agentes.restricao_id_seq', 'USAGE') THEN
            RAISE EXCEPTION '% sem USAGE na sequência', r;
        END IF;
        IF has_sequence_privilege(r, 'agentes.restricao_id_seq', 'UPDATE') THEN
            RAISE EXCEPTION '% pode mexer na sequência de agentes.restricao. Nada foi gravado.', r;
        END IF;
    END LOOP;
    -- o robô só lê
    IF has_table_privilege('agentes_vigia', 'agentes.restricao', 'INSERT, UPDATE, DELETE, TRUNCATE, MAINTAIN')
       OR has_any_column_privilege('agentes_vigia', 'agentes.restricao', 'INSERT, UPDATE')
       OR NOT has_table_privilege('agentes_vigia', 'agentes.vw_restricao_atual', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia com permissão errada em restricao. Nada foi gravado.';
    END IF;
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        IF NOT has_table_privilege(r, 'agentes.vw_restricao_atual', 'SELECT')
           OR has_table_privilege(r, 'agentes.vw_restricao_atual', 'INSERT, UPDATE, DELETE, TRUNCATE, MAINTAIN') THEN
            RAISE EXCEPTION '% com permissão errada em vw_restricao_atual. Nada foi gravado.', r;
        END IF;
    END LOOP;
    IF has_table_privilege('public', 'agentes.restricao', 'SELECT') THEN
        RAISE EXCEPTION 'PUBLIC lê agentes.restricao. Nada foi gravado.';
    END IF;
    RAISE NOTICE 'OK C58: agentes.restricao + vw_restricao_atual. Linhas: %.',
        (SELECT count(*) FROM agentes.restricao);
END
$$;

COMMIT;
-- =============================================================================
-- PASSO SEGUINTE, no PC do Thiago, chave agentes_leitura:
--     python C:\Users\thiag\Nala-Analises\mural.py provar
-- (depois que o código da frente C58 entrar na main, o "provar" também confere a restrição.)
-- =============================================================================
