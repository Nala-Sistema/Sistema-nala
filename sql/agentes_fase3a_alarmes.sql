-- =============================================================================
-- BASE DOS AGENTES — FASE 3a: alarmes (tabela + eventos) para os vigias
-- (aprovado pelo Thiago em 02/12/2026 via [MESTRE]; 1º vigia = margem e preço)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase3a_alarmes.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- PRÉ-REQUISITO: Fases 1, 1b e 2 já rodadas.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_fase3a_alarmes_DESFAZER.sql
-- DEPOIS: python C:\Users\thiag\Nala-Analises\mural.py provar
--
-- O QUE FAZ (mesmas regras: cada pessoa só lê e acrescenta; autor/hora pelo banco)
--   1. agentes.alarme: um alarme = uma regra de um vigia disparada para um
--      anúncio numa loja (medida, limite, cor, R$ em jogo, causa, dono, janela).
--      O gatilho NÃO deixa abrir outro alarme da mesma (regra, loja, anúncio)
--      enquanto o anterior não estiver fechado.
--   2. agentes.alarme_evento: tudo que acontece com o alarme vira linha nova:
--        aberto    (o vigia abriu)
--        resposta  (a gestora: vou_fazer [com prazo] | e_decisao | nao_procede)
--        checagem  (o vigia rodou de novo e o problema continua)
--        fechado   (o vigia rodou e o número voltou)
--      Fechado = tem evento "fechado" OU resposta e_decisao/nao_procede.
--   3. Views (security_invoker):
--        vw_alarme_status  cada alarme com status (aberto | respondido | fechado),
--                          última resposta, prazo e prazo_vencido
--        vw_alarme_aberto  só os não fechados, vermelho > amarelo > R$ em jogo
--        vw_alarme_resumo  contagem e R$ por dono × loja × cor (abertos)
--   4. Permissões: as mesmas de tudo no schema (SELECT + INSERT por coluna,
--      sem id), agora incluindo as tabelas/views novas.
--   5. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- O QUE NÃO FAZ: não automatiza nada (o vigia roda pelo Mestre na 1ª semana);
-- não manda e-mail/Telegram; o supervisor (prazo vencido -> gerente) é a Fase 3b.
--
-- É SEGURO RODAR DE NOVO.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 1. Alarme ------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.alarme (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    vigia        text        NOT NULL CHECK (vigia ~ '^[a-z][a-z0-9_]{2,40}$'),
    regra        text        NOT NULL CHECK (regra ~ '^[a-z][a-z0-9_]{2,40}$'),
    marketplace  text        CHECK (length(marketplace) <= 40),     -- o gatilho preenche pela loja
    loja         text        NOT NULL CHECK (length(loja) <= 60),
    anuncio      text        NOT NULL CHECK (length(btrim(anuncio)) BETWEEN 1 AND 60),
    sku          text        CHECK (length(sku) <= 200),
    titulo       text        CHECK (length(titulo) <= 300),
    medida       numeric,
    limite       numeric,
    cor          text        NOT NULL CHECK (cor IN ('vermelho','amarelo')),
    em_jogo_rs   numeric     CHECK (em_jogo_rs BETWEEN -100000000 AND 100000000),
    causa        text        CHECK (length(causa) <= 2000),
    dono         text        CHECK (dono IN ('thiago','patricia','larissa','andre','mestre','escala')),
    janela       text        CHECK (length(janela) <= 60),
    detalhe      jsonb       CHECK (pg_column_size(detalhe) <= 20000)
);
CREATE INDEX IF NOT EXISTS ix_alarme_chave ON agentes.alarme (regra, loja, anuncio, id DESC);
CREATE INDEX IF NOT EXISTS ix_alarme_criado ON agentes.alarme (criado_em DESC);

-- 2. Eventos -----------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.alarme_evento (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    alarme_id    bigint      NOT NULL REFERENCES agentes.alarme(id),
    tipo         text        NOT NULL CHECK (tipo IN ('aberto','resposta','checagem','fechado')),
    resposta     text        CHECK (resposta IN ('vou_fazer','e_decisao','nao_procede')),
    texto        text        CHECK (length(texto) <= 4000),
    prazo        date        CHECK (prazo IS NULL OR prazo BETWEEN DATE '2026-01-01' AND DATE '2030-12-31'),
    medida       numeric,
    responde_a   bigint      REFERENCES agentes.mural(id),
    CONSTRAINT alarme_ev_resposta_coerente CHECK ((tipo = 'resposta') = (resposta IS NOT NULL)),
    CONSTRAINT alarme_ev_vou_fazer_prazo   CHECK (resposta IS DISTINCT FROM 'vou_fazer' OR prazo IS NOT NULL),
    CONSTRAINT alarme_ev_resposta_texto    CHECK (tipo <> 'resposta' OR length(btrim(texto)) >= 3)
);
CREATE INDEX IF NOT EXISTS ix_alarme_evento ON agentes.alarme_evento (alarme_id, id DESC);

-- 3. Gatilhos ----------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agentes.alarme_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    mkt text;
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    SELECT l.marketplace INTO mkt FROM public.dim_lojas l WHERE l.loja = NEW.loja;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja USING ERRCODE = 'check_violation';
    END IF;
    NEW.marketplace := mkt;
    -- mesma (regra, loja, anúncio) não reabre enquanto houver um não fechado.
    -- A trava (até o fim da transação) impede dois vigias simultâneos de abrir o mesmo.
    PERFORM pg_advisory_xact_lock(hashtextextended(NEW.regra || '|' || NEW.loja || '|' || NEW.anuncio, 0));
    IF EXISTS (
        SELECT 1 FROM agentes.alarme a
         WHERE a.regra = NEW.regra AND a.loja = NEW.loja AND a.anuncio = NEW.anuncio
           AND NOT EXISTS (SELECT 1 FROM agentes.alarme_evento e
                            WHERE e.alarme_id = a.id
                              AND (e.tipo = 'fechado' OR e.resposta IN ('e_decisao','nao_procede')))) THEN
        RAISE EXCEPTION 'já há alarme aberto para % / % / %', NEW.regra, NEW.loja, NEW.anuncio
            USING ERRCODE = 'unique_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.alarme_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_alarme_carimbar ON agentes.alarme;
CREATE TRIGGER tg_alarme_carimbar
    BEFORE INSERT ON agentes.alarme
    FOR EACH ROW EXECUTE FUNCTION agentes.alarme_carimbar();

CREATE OR REPLACE FUNCTION agentes.alarme_evento_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.alarme_evento_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_alarme_evento_carimbar ON agentes.alarme_evento;
CREATE TRIGGER tg_alarme_evento_carimbar
    BEFORE INSERT ON agentes.alarme_evento
    FOR EACH ROW EXECUTE FUNCTION agentes.alarme_evento_carimbar();

-- 4. Views -------------------------------------------------------------------------
CREATE OR REPLACE VIEW agentes.vw_alarme_status
WITH (security_invoker = true) AS
SELECT a.*,
       CASE WHEN f.fechado_em IS NOT NULL THEN 'fechado'
            WHEN r.resposta IS NOT NULL   THEN 'respondido'
            ELSE 'aberto' END                                         AS status,
       r.resposta                                                     AS ultima_resposta,
       r.texto                                                        AS texto_resposta,
       r.criado_em                                                    AS respondido_em,
       r.de                                                           AS respondido_por,
       r.prazo,
       coalesce(f.fechado_em IS NULL AND r.prazo < (now() AT TIME ZONE 'America/Sao_Paulo')::date,
                false)                                                AS prazo_vencido,
       f.fechado_em,
       f.motivo_fechamento,
       c.ultima_checagem,
       c.n_checagens
  FROM agentes.alarme a
  LEFT JOIN LATERAL (
       SELECT e.resposta, e.texto, e.criado_em, e.de, e.prazo
         FROM agentes.alarme_evento e
        WHERE e.alarme_id = a.id AND e.tipo = 'resposta'
        ORDER BY e.id DESC LIMIT 1) r ON true
  LEFT JOIN LATERAL (
       SELECT e.criado_em AS fechado_em,
              CASE WHEN e.tipo = 'fechado' THEN coalesce(e.texto, 'fechado pelo vigia')
                   ELSE e.resposta || coalesce(': ' || e.texto, '') END AS motivo_fechamento
         FROM agentes.alarme_evento e
        WHERE e.alarme_id = a.id
          AND (e.tipo = 'fechado' OR e.resposta IN ('e_decisao','nao_procede'))
        ORDER BY e.id LIMIT 1) f ON true
  LEFT JOIN LATERAL (
       SELECT max(e.criado_em) AS ultima_checagem, count(*) AS n_checagens
         FROM agentes.alarme_evento e
        WHERE e.alarme_id = a.id AND e.tipo = 'checagem') c ON true;

CREATE OR REPLACE VIEW agentes.vw_alarme_aberto
WITH (security_invoker = true) AS
SELECT s.*
  FROM agentes.vw_alarme_status s
 WHERE s.status <> 'fechado';

-- R$ em jogo: o mesmo anúncio pode ter várias regras abertas; conta o MAIOR
-- valor por anúncio, não a soma (senão o mesmo dinheiro aparece 2 ou 3 vezes).
CREATE OR REPLACE VIEW agentes.vw_alarme_resumo
WITH (security_invoker = true) AS
SELECT coalesce(dono, 'sem dono') AS dono, loja, cor,
       sum(n)                                     AS alarmes,
       sum(n_sem_resposta)                        AS sem_resposta,
       sum(n_prazo_vencido)                       AS prazo_vencido,
       round(sum(maior_em_jogo), 2)               AS em_jogo_rs
  FROM (SELECT dono, loja, cor, anuncio,
               count(*)                                  AS n,
               count(*) FILTER (WHERE status = 'aberto') AS n_sem_resposta,
               count(*) FILTER (WHERE prazo_vencido)     AS n_prazo_vencido,
               max(coalesce(em_jogo_rs, 0))              AS maior_em_jogo
          FROM agentes.vw_alarme_aberto
         GROUP BY dono, loja, cor, anuncio) x
 GROUP BY 1, 2, 3;

-- 5. Permissões: zera e concede de novo (o schema inteiro) -------------------------
REVOKE ALL ON ALL TABLES    IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura;

GRANT USAGE ON SCHEMA agentes TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT SELECT ON agentes.mural, agentes.vw_mural_aberto, agentes.vw_mural_conversa, agentes.vw_pendencias,
                agentes.classificacao, agentes.limite, agentes.loja_dono,
                agentes.vw_classe_atual, agentes.vw_classe_promover, agentes.vw_limite_atual,
                agentes.vw_loja_dono,
                agentes.alarme, agentes.alarme_evento,
                agentes.vw_alarme_status, agentes.vw_alarme_aberto, agentes.vw_alarme_resumo
      TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, para, tipo, assunto, marketplace, loja, sku,
              anuncio, texto, responde_a, dono, prazo, status)
      ON agentes.mural TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, marketplace, loja, anuncio, sku, classe, motivo,
              desde, ate, origem, responde_a)
      ON agentes.classificacao TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, loja, regra, valor, desde, motivo, responde_a)
      ON agentes.limite TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, loja, dono, motivo)
      ON agentes.loja_dono TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, vigia, regra, marketplace, loja, anuncio, sku, titulo,
              medida, limite, cor, em_jogo_rs, causa, dono, janela, detalhe)
      ON agentes.alarme TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, alarme_id, tipo, resposta, texto, prazo, medida, responde_a)
      ON agentes.alarme_evento TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT USAGE ON SEQUENCE agentes.mural_id_seq, agentes.classificacao_id_seq,
                        agentes.limite_id_seq, agentes.loja_dono_id_seq,
                        agentes.alarme_id_seq, agentes.alarme_evento_id_seq
      TO agentes_leitura, patricia_leitura, larissa_leitura;

-- 6. Conferência -------------------------------------------------------------------
DO $$
DECLARE
    r        text;
    t        text;
    problema text;
BEGIN
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        FOREACH t IN ARRAY ARRAY['agentes.mural','agentes.classificacao','agentes.limite','agentes.loja_dono',
                                 'agentes.alarme','agentes.alarme_evento'] LOOP
            IF has_table_privilege(r, t, 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
               OR has_any_column_privilege(r, t, 'UPDATE, REFERENCES') THEN
                RAISE EXCEPTION '% pode alterar/apagar %. Nada foi gravado.', r, t;
            END IF;
            IF NOT has_table_privilege(r, t, 'SELECT')
               OR NOT has_column_privilege(r, t, 'de', 'INSERT') THEN
                RAISE EXCEPTION '% ficou sem SELECT/INSERT em %. Nada foi gravado.', r, t;
            END IF;
            IF has_column_privilege(r, t, 'id', 'INSERT') THEN
                RAISE EXCEPTION '% pode escolher o id em %. Nada foi gravado.', r, t;
            END IF;
            IF has_sequence_privilege(r, t || '_id_seq', 'UPDATE') THEN
                RAISE EXCEPTION '% pode mexer na sequência de %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
        FOREACH t IN ARRAY ARRAY['agentes.vw_mural_aberto','agentes.vw_mural_conversa','agentes.vw_pendencias',
                                 'agentes.vw_classe_atual','agentes.vw_classe_promover',
                                 'agentes.vw_limite_atual','agentes.vw_loja_dono',
                                 'agentes.vw_alarme_status','agentes.vw_alarme_aberto',
                                 'agentes.vw_alarme_resumo'] LOOP
            IF NOT has_table_privilege(r, t, 'SELECT')
               OR has_table_privilege(r, t, 'INSERT, UPDATE, DELETE, TRUNCATE, MAINTAIN') THEN
                RAISE EXCEPTION '% com permissão errada em %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
        IF has_schema_privilege(r, 'agentes', 'CREATE') THEN
            RAISE EXCEPTION '% pode criar objeto no schema agentes. Nada foi gravado.', r;
        END IF;
    END LOOP;

    SELECT string_agg(relname, ', ') INTO problema
      FROM pg_class
     WHERE relnamespace = 'agentes'::regnamespace
       AND relkind IN ('r','p','v','m','f')
       AND relname NOT IN ('mural','vw_mural_aberto','vw_mural_conversa','vw_pendencias',
                           'classificacao','limite','loja_dono',
                           'vw_classe_atual','vw_classe_promover','vw_limite_atual','vw_loja_dono',
                           'alarme','alarme_evento',
                           'vw_alarme_status','vw_alarme_aberto','vw_alarme_resumo');
    IF problema IS NOT NULL THEN
        RAISE EXCEPTION 'Objeto inesperado no schema agentes: %. Nada foi gravado.', problema;
    END IF;

    RAISE NOTICE 'OK Fase 3a: alarme, alarme_evento + 3 views. Três usuários: SELECT e INSERT (sem id), nada de UPDATE/DELETE.';
END
$$;

COMMIT;

-- =============================================================================
-- PASSO SEGUINTE, no PC do Thiago, chave agentes_leitura:
--     python C:\Users\thiag\Nala-Analises\mural.py provar
--     python C:\Users\thiag\Nala-Analises\vigia_margem.py --simular
-- =============================================================================
