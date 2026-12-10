-- =============================================================================
-- BASE DOS AGENTES — FASE 3b: robô do vigia (agentes_vigia) + contatos,
-- configuração e registro de envios (Telegram/e-mail)
-- (aprovado pelo Thiago em 02/12/2026 via [MESTRE], mural #117 e #119)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase3b_avisos.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- PRÉ-REQUISITO: Fases 1, 1b, 2 e 3a já rodadas.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- QUANDO: fora da janela dos coletores (04:00–06:30 BRT).
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_fase3b_avisos_DESFAZER.sql
-- DEPOIS (PC do Thiago), pela pasta DEV (a main só recebe o código depois):
--   1. python C:\Users\thiag\Nala-Analises-dev\mural.py provar          (chave agentes_leitura)
--   2. python C:\Users\thiag\Nala-Analises-dev\definir_senha_leitura.py agentes_vigia
--      (libera o login do robô, define a senha e prova; a URL vai para o
--       Secrets do GitHub do nala-analises como AGENTES_VIGIA_DB_URL)
--   3. merge dev -> main do nala-analises (Thiago); só então o GitHub mostra o
--      workflow. Rodar "Vigia diário" no modo provar ANTES de ligar o cron.
--
-- O QUE FAZ
--   1. Papel agentes_vigia (o robô do GitHub), SEM LOGIN até o script de senha,
--      sem poder especial (criado por SQL, não pelo console do Neon, que daria
--      neon_superuser). Só leitura por padrão; consulta cortada em 60 s; no
--      máximo 2 conexões.
--      LÊ: fact_vendas_snapshot (só as 11 colunas do vigia: sem nº de pedido),
--          dim_produtos (só sku e nome), fact_ads_performance,
--          dim_estoque_anuncio, dim_lojas e o schema agentes (inclusive
--          contato: é ele quem manda o e-mail).
--      GRAVA (só INSERT, por coluna, sem id): alarme, alarme_evento, mural,
--          envio e classificacao — esta só NOVO -> EM_AVALIACAO automático
--          (o "promover" que o Mestre rodava à mão), travado pelo gatilho.
--      NÃO grava: limite, loja_dono, contato, config. Nada de UPDATE/DELETE.
--   2. Gatilhos com regra própria para o robô (session_user = agentes_vigia):
--        mural          : só tipo 'aviso', sem resposta/dono/status; "de" vira 'Vigia'
--        alarme_evento  : só aberto/checagem/fechado (resposta é da gestora)
--        classificacao  : só EM_AVALIACAO, origem automatica, e só se a classe
--                         atual do anúncio for NOVO
--   3. agentes.contato (append-only; vale a última linha por dono): e-mail e
--      ativo. Só o agentes_leitura (Mestre) grava; as sócias NÃO leem.
--   4. agentes.config (append-only; chave -> valor, vale a última): ex.
--      telegram_grupo. Só o agentes_leitura grava.
--   5. agentes.envio (append-only): cada aviso é uma RESERVA (ok vazio) antes de
--      mandar e um RESULTADO (ok true/false) depois. O gatilho NÃO deixa
--      reservar de novo a mesma (dia, canal, destino, motivo) enquanto houver
--      reserva sem resultado ou resultado ok => duas rodadas no mesmo dia não
--      mandam o aviso duas vezes. Só tenta de novo se a anterior deu erro.
--   6. Views: vw_contato_atual, vw_config_atual.
--   7. Permissões: zera e concede de novo o schema inteiro (as 4 chaves).
--   8. Confere tudo no fim. Desvio => ERRO => nada fica gravado.
--
-- O QUE NÃO FAZ: não define senha (script, fora do git); não grava contato
-- nem chat_id (o Mestre grava com mural.py contato / config).
--
-- É SEGURO RODAR DE NOVO (não mexe no LOGIN nem na senha do robô, se já tiver).
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 1. Papel do robô -------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia') THEN
        CREATE ROLE agentes_vigia NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                                  NOREPLICATION NOBYPASSRLS;
    END IF;
END
$$;
ALTER ROLE agentes_vigia CONNECTION LIMIT 2;
ALTER ROLE agentes_vigia SET default_transaction_read_only = on;
ALTER ROLE agentes_vigia SET statement_timeout = '60s';
ALTER ROLE agentes_vigia SET idle_in_transaction_session_timeout = '60s';

-- 2. Contato ------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.contato (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    dono         text        NOT NULL CHECK (dono IN ('thiago','patricia','larissa','andre')),
    email        text        CHECK (email ~ '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$'
                                    AND length(email) <= 120),
    ativo        boolean     NOT NULL DEFAULT true,
    motivo       text        CHECK (length(motivo) <= 500)
);
CREATE INDEX IF NOT EXISTS ix_contato_dono ON agentes.contato (dono, id DESC);

-- 3. Configuração -------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.config (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    de           text        NOT NULL CHECK (length(btrim(de)) BETWEEN 1 AND 60),
    chave        text        NOT NULL CHECK (chave ~ '^[a-z][a-z0-9_]{2,40}$'),
    valor        text        CHECK (length(valor) <= 500),
    motivo       text        CHECK (length(motivo) <= 500),
    -- chat_id do Telegram: só número (grupo = negativo)
    CONSTRAINT config_telegram_numero CHECK (chave <> 'telegram_grupo' OR valor ~ '^-?[0-9]{5,20}$')
);
CREATE INDEX IF NOT EXISTS ix_config_chave ON agentes.config (chave, id DESC);

-- 4. Envio --------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agentes.envio (
    id           bigserial   PRIMARY KEY,
    criado_em    timestamptz NOT NULL DEFAULT now(),
    autor        text        NOT NULL DEFAULT session_user,
    dia          date        NOT NULL,                 -- dia em São Paulo (o gatilho preenche)
    canal        text        NOT NULL CHECK (canal IN ('telegram','email')),
    destino      text        NOT NULL CHECK (length(btrim(destino)) BETWEEN 1 AND 60),  -- 'grupo' | 'todos'
    motivo       text        NOT NULL CHECK (motivo IN ('diario','falha','atraso','teste')),
    alarme_ids   bigint[]    NOT NULL DEFAULT '{}' CHECK (cardinality(alarme_ids) <= 5000),
    ok           boolean,                              -- NULL = reserva; true/false = resultado
    reserva_id   bigint      REFERENCES agentes.envio(id),
    erro         text        CHECK (length(erro) <= 1000),
    CONSTRAINT envio_reserva_coerente CHECK ((ok IS NULL) = (reserva_id IS NULL)),
    CONSTRAINT envio_erro_so_em_falha CHECK (erro IS NULL OR ok = false)
);
CREATE INDEX IF NOT EXISTS ix_envio_chave ON agentes.envio (dia, canal, destino, motivo, id);
CREATE INDEX IF NOT EXISTS ix_envio_reserva ON agentes.envio (reserva_id);

-- 5. Gatilhos -----------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agentes.contato_config_carimbar()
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
REVOKE ALL ON FUNCTION agentes.contato_config_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_contato_carimbar ON agentes.contato;
CREATE TRIGGER tg_contato_carimbar
    BEFORE INSERT ON agentes.contato
    FOR EACH ROW EXECUTE FUNCTION agentes.contato_config_carimbar();
DROP TRIGGER IF EXISTS tg_config_carimbar ON agentes.config;
CREATE TRIGGER tg_config_carimbar
    BEFORE INSERT ON agentes.config
    FOR EACH ROW EXECUTE FUNCTION agentes.contato_config_carimbar();

CREATE OR REPLACE FUNCTION agentes.envio_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    r record;
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    -- uma rodada por vez para a mesma chave (até o fim da transação)
    PERFORM pg_advisory_xact_lock(hashtextextended(
        'envio|' || NEW.canal || '|' || NEW.destino || '|' || NEW.motivo, 0));
    IF NEW.ok IS NULL THEN
        -- RESERVA: o dia é o de hoje em SP, não o do cliente
        NEW.dia := (now() AT TIME ZONE 'America/Sao_Paulo')::date;
        IF EXISTS (
            SELECT 1 FROM agentes.envio v
             WHERE v.dia = NEW.dia AND v.canal = NEW.canal AND v.destino = NEW.destino
               AND v.motivo = NEW.motivo AND v.ok IS NULL
               AND NOT EXISTS (SELECT 1 FROM agentes.envio x
                                WHERE x.reserva_id = v.id AND x.ok = false)) THEN
            RAISE EXCEPTION 'aviso % / % / % de hoje já foi mandado ou está sendo mandado',
                            NEW.canal, NEW.destino, NEW.motivo
                USING ERRCODE = 'unique_violation';
        END IF;
    ELSE
        -- RESULTADO: copia a chave da reserva; uma reserva só tem um resultado
        SELECT v.dia, v.canal, v.destino, v.motivo, v.ok INTO r
          FROM agentes.envio v WHERE v.id = NEW.reserva_id;
        IF NOT FOUND OR r.ok IS NOT NULL THEN
            RAISE EXCEPTION 'resultado de envio sem reserva válida (#%)', NEW.reserva_id
                USING ERRCODE = 'check_violation';
        END IF;
        IF EXISTS (SELECT 1 FROM agentes.envio x WHERE x.reserva_id = NEW.reserva_id) THEN
            RAISE EXCEPTION 'a reserva #% já tem resultado', NEW.reserva_id
                USING ERRCODE = 'unique_violation';
        END IF;
        NEW.dia := r.dia; NEW.canal := r.canal; NEW.destino := r.destino; NEW.motivo := r.motivo;
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.envio_carimbar() FROM PUBLIC;

DROP TRIGGER IF EXISTS tg_envio_carimbar ON agentes.envio;
CREATE TRIGGER tg_envio_carimbar
    BEFORE INSERT ON agentes.envio
    FOR EACH ROW EXECUTE FUNCTION agentes.envio_carimbar();

-- mural: o mesmo da Fase 1b + regra do robô
CREATE OR REPLACE FUNCTION agentes.mural_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    -- session_user (o login), não current_user: um SET ROLE futuro não forja autor
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF session_user = 'agentes_vigia' THEN
        IF NEW.tipo <> 'aviso' OR NEW.responde_a IS NOT NULL
           OR NEW.status IS NOT NULL OR NEW.dono IS NOT NULL THEN
            RAISE EXCEPTION 'o robô só escreve aviso no mural' USING ERRCODE = 'check_violation';
        END IF;
        NEW.de := 'Vigia';
    END IF;
    IF NEW.status IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM agentes.mural p
            WHERE p.id = NEW.responde_a AND p.tipo = 'pendencia') THEN
        RAISE EXCEPTION 'status só vale em resposta a uma pendência (#% não é pendência)',
                        coalesce(NEW.responde_a::text, 'sem responde_a')
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.mural_carimbar() FROM PUBLIC;

-- classificação: o mesmo da Fase 2 + regra do robô (só o "promover")
CREATE OR REPLACE FUNCTION agentes.classificacao_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
DECLARE
    mkt   text;
    atual text;
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF NEW.loja IS NOT NULL THEN
        SELECT l.marketplace INTO mkt FROM public.dim_lojas l WHERE l.loja = NEW.loja;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'loja "%" não existe em dim_lojas', NEW.loja
                USING ERRCODE = 'check_violation';
        END IF;
        NEW.marketplace := mkt;   -- vem do cadastro, não do cliente
    END IF;
    IF session_user = 'agentes_vigia' THEN
        SELECT c.classe INTO atual
          FROM agentes.classificacao c
         WHERE c.loja IS NOT DISTINCT FROM NEW.loja AND c.anuncio = NEW.anuncio
         ORDER BY c.id DESC LIMIT 1;
        IF NEW.classe <> 'EM_AVALIACAO' OR NEW.origem <> 'automatica'
           OR atual IS DISTINCT FROM 'NOVO' OR NEW.ate IS NOT NULL THEN
            RAISE EXCEPTION 'o robô só promove NOVO -> EM_AVALIACAO (automático)'
                USING ERRCODE = 'check_violation';
        END IF;
        NEW.de := 'automático';
        NEW.desde := (now() AT TIME ZONE 'America/Sao_Paulo')::date;
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.classificacao_carimbar() FROM PUBLIC;

-- evento de alarme: o mesmo da Fase 3a + regra do robô
CREATE OR REPLACE FUNCTION agentes.alarme_evento_carimbar()
RETURNS trigger
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog
AS $$
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    IF session_user = 'agentes_vigia' AND (NEW.tipo = 'resposta' OR NEW.responde_a IS NOT NULL) THEN
        RAISE EXCEPTION 'o robô não responde alarme (resposta é da gestora)'
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.alarme_evento_carimbar() FROM PUBLIC;

-- 6. Views --------------------------------------------------------------------------
CREATE OR REPLACE VIEW agentes.vw_contato_atual
WITH (security_invoker = true) AS
SELECT DISTINCT ON (c.dono) c.dono, c.email, c.ativo, c.de, c.criado_em AS desde
  FROM agentes.contato c
 ORDER BY c.dono, c.id DESC;

CREATE OR REPLACE VIEW agentes.vw_config_atual
WITH (security_invoker = true) AS
SELECT DISTINCT ON (c.chave) c.chave, c.valor, c.de, c.criado_em AS desde
  FROM agentes.config c
 ORDER BY c.chave, c.id DESC;

-- 7. Permissões: zera e concede de novo (o schema inteiro) -------------------------
REVOKE ALL ON ALL TABLES    IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura, agentes_vigia;
REVOKE ALL ON ALL TABLES    IN SCHEMA public  FROM agentes_vigia;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public  FROM agentes_vigia;

-- 7a. As três pessoas (igual à Fase 3a)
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

-- 7b. Só o agentes_leitura (Mestre/Thiago): contatos, configuração e envio
--     (envio para testar o avisar.py no PC do Thiago). As sócias não veem e-mails.
GRANT SELECT ON agentes.contato, agentes.config, agentes.envio,
                agentes.vw_contato_atual, agentes.vw_config_atual
      TO agentes_leitura;
GRANT INSERT (criado_em, autor, de, dono, email, ativo, motivo) ON agentes.contato TO agentes_leitura;
GRANT INSERT (criado_em, autor, de, chave, valor, motivo)       ON agentes.config  TO agentes_leitura;
GRANT INSERT (criado_em, autor, dia, canal, destino, motivo, alarme_ids, ok, reserva_id, erro)
      ON agentes.envio TO agentes_leitura;
GRANT USAGE ON SEQUENCE agentes.contato_id_seq, agentes.config_id_seq, agentes.envio_id_seq
      TO agentes_leitura;

-- 7c. O robô
GRANT USAGE ON SCHEMA public  TO agentes_vigia;
GRANT USAGE ON SCHEMA agentes TO agentes_vigia;
-- vendas e produtos SÓ nas colunas que o vigia usa (sem nº de pedido, sem o
-- custo do cadastro; o custo_total da venda entra porque a causa provável usa)
GRANT SELECT (marketplace_origem, loja_origem, codigo_anuncio, sku, data_venda, quantidade,
              valor_venda_efetivo, margem_total, custo_total, comissao, frete)
      ON public.fact_vendas_snapshot TO agentes_vigia;
GRANT SELECT (sku, nome) ON public.dim_produtos TO agentes_vigia;
GRANT SELECT ON public.fact_ads_performance, public.dim_estoque_anuncio, public.dim_lojas
      TO agentes_vigia;
GRANT SELECT ON agentes.mural, agentes.classificacao, agentes.limite, agentes.loja_dono,
                agentes.alarme, agentes.alarme_evento, agentes.contato, agentes.config, agentes.envio,
                agentes.vw_classe_atual, agentes.vw_classe_promover, agentes.vw_limite_atual,
                agentes.vw_loja_dono, agentes.vw_alarme_status, agentes.vw_alarme_aberto,
                agentes.vw_alarme_resumo, agentes.vw_contato_atual, agentes.vw_config_atual
      TO agentes_vigia;
GRANT INSERT (criado_em, autor, de, para, tipo, assunto, marketplace, loja, sku, anuncio, texto)
      ON agentes.mural TO agentes_vigia;
GRANT INSERT (criado_em, autor, de, marketplace, loja, anuncio, sku, classe, motivo, desde, origem)
      ON agentes.classificacao TO agentes_vigia;
GRANT INSERT (criado_em, autor, de, vigia, regra, marketplace, loja, anuncio, sku, titulo,
              medida, limite, cor, em_jogo_rs, causa, dono, janela, detalhe)
      ON agentes.alarme TO agentes_vigia;
GRANT INSERT (criado_em, autor, de, alarme_id, tipo, texto, medida)
      ON agentes.alarme_evento TO agentes_vigia;
GRANT INSERT (criado_em, autor, dia, canal, destino, motivo, alarme_ids, ok, reserva_id, erro)
      ON agentes.envio TO agentes_vigia;
GRANT USAGE ON SEQUENCE agentes.mural_id_seq, agentes.classificacao_id_seq, agentes.alarme_id_seq,
                        agentes.alarme_evento_id_seq, agentes.envio_id_seq
      TO agentes_vigia;

-- 8. Conferência -------------------------------------------------------------------
DO $$
DECLARE
    r        text;
    t        text;
    problema text;
BEGIN
    -- 8a. pessoas: nada de alterar/apagar em lugar nenhum do schema
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura','agentes_vigia'] LOOP
        FOREACH t IN ARRAY ARRAY['agentes.mural','agentes.classificacao','agentes.limite','agentes.loja_dono',
                                 'agentes.alarme','agentes.alarme_evento','agentes.contato',
                                 'agentes.config','agentes.envio'] LOOP
            IF has_table_privilege(r, t, 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
               OR has_any_column_privilege(r, t, 'UPDATE, REFERENCES') THEN
                RAISE EXCEPTION '% pode alterar/apagar %. Nada foi gravado.', r, t;
            END IF;
            IF has_column_privilege(r, t, 'id', 'INSERT') THEN
                RAISE EXCEPTION '% pode escolher o id em %. Nada foi gravado.', r, t;
            END IF;
            IF has_sequence_privilege(r, t || '_id_seq', 'UPDATE') THEN
                RAISE EXCEPTION '% pode mexer na sequência de %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
        IF has_schema_privilege(r, 'agentes', 'CREATE') OR has_schema_privilege(r, 'public', 'CREATE') THEN
            RAISE EXCEPTION '% pode criar objeto. Nada foi gravado.', r;
        END IF;
    END LOOP;

    -- 8b. as três pessoas: o de antes continua
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        FOREACH t IN ARRAY ARRAY['agentes.mural','agentes.classificacao','agentes.limite','agentes.loja_dono',
                                 'agentes.alarme','agentes.alarme_evento'] LOOP
            IF NOT has_table_privilege(r, t, 'SELECT') OR NOT has_column_privilege(r, t, 'de', 'INSERT') THEN
                RAISE EXCEPTION '% ficou sem SELECT/INSERT em %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
    END LOOP;

    -- 8c. sócias não leem contato/config/envio
    FOREACH r IN ARRAY ARRAY['patricia_leitura','larissa_leitura'] LOOP
        FOREACH t IN ARRAY ARRAY['agentes.contato','agentes.config','agentes.envio',
                                 'agentes.vw_contato_atual','agentes.vw_config_atual'] LOOP
            IF has_table_privilege(r, t, 'SELECT, INSERT') THEN
                RAISE EXCEPTION '% tem acesso a %. Nada foi gravado.', r, t;
            END IF;
        END LOOP;
    END LOOP;

    -- 8d. robô: sem login ainda (ou já liberado pelo script), sem poder especial,
    --     sem grupo, e só o desenho
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentes_vigia'
                 AND (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls))
       OR EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles x ON x.oid = m.member
                   WHERE x.rolname = 'agentes_vigia') THEN
        RAISE EXCEPTION 'agentes_vigia tem poder a mais ou pertence a grupo. Nada foi gravado.';
    END IF;
    FOREACH t IN ARRAY ARRAY['agentes.limite','agentes.loja_dono','agentes.contato','agentes.config'] LOOP
        IF has_any_column_privilege('agentes_vigia', t, 'INSERT') THEN
            RAISE EXCEPTION 'agentes_vigia pode gravar em %. Nada foi gravado.', t;
        END IF;
    END LOOP;
    IF has_column_privilege('agentes_vigia', 'agentes.mural', 'responde_a', 'INSERT')
       OR has_column_privilege('agentes_vigia', 'agentes.mural', 'status', 'INSERT')
       OR has_column_privilege('agentes_vigia', 'agentes.alarme_evento', 'resposta', 'INSERT')
       OR has_column_privilege('agentes_vigia', 'agentes.classificacao', 'ate', 'INSERT') THEN
        RAISE EXCEPTION 'agentes_vigia pode gravar coluna fora do desenho. Nada foi gravado.';
    END IF;
    FOREACH t IN ARRAY ARRAY['agentes.mural','agentes.classificacao','agentes.alarme',
                             'agentes.alarme_evento','agentes.envio'] LOOP
        IF NOT has_column_privilege('agentes_vigia', t, 'criado_em', 'INSERT')
           OR NOT has_table_privilege('agentes_vigia', t, 'SELECT') THEN
            RAISE EXCEPTION 'agentes_vigia ficou sem SELECT/INSERT em %. Nada foi gravado.', t;
        END IF;
    END LOOP;
    SELECT string_agg(c.relname, ', ') INTO problema
      FROM pg_class c
     WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r','p','v','m','f')
       AND has_table_privilege('agentes_vigia', c.oid, 'SELECT')
       AND c.relname NOT IN ('fact_ads_performance','dim_estoque_anuncio','dim_lojas');
    IF problema IS NOT NULL THEN
        RAISE EXCEPTION 'agentes_vigia lê tabela do public fora do desenho: %. Nada foi gravado.', problema;
    END IF;
    IF NOT has_column_privilege('agentes_vigia', 'public.fact_vendas_snapshot', 'margem_total', 'SELECT')
       OR NOT has_column_privilege('agentes_vigia', 'public.dim_produtos', 'nome', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.fact_vendas_snapshot', 'numero_pedido', 'SELECT')
       OR has_column_privilege('agentes_vigia', 'public.dim_produtos', 'custo_final', 'SELECT') THEN
        RAISE EXCEPTION 'agentes_vigia com colunas erradas em vendas/produtos. Nada foi gravado.';
    END IF;
    SELECT string_agg(c.relname, ', ') INTO problema
      FROM pg_class c
     WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r','p','v','m','f')
       AND has_table_privilege('agentes_vigia', c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE');
    IF problema IS NOT NULL THEN
        RAISE EXCEPTION 'agentes_vigia pode escrever no public: %. Nada foi gravado.', problema;
    END IF;

    -- 8e. nenhum objeto fora do desenho no schema
    SELECT string_agg(relname, ', ') INTO problema
      FROM pg_class
     WHERE relnamespace = 'agentes'::regnamespace
       AND relkind IN ('r','p','v','m','f')
       AND relname NOT IN ('mural','vw_mural_aberto','vw_mural_conversa','vw_pendencias',
                           'classificacao','limite','loja_dono',
                           'vw_classe_atual','vw_classe_promover','vw_limite_atual','vw_loja_dono',
                           'alarme','alarme_evento',
                           'vw_alarme_status','vw_alarme_aberto','vw_alarme_resumo',
                           'contato','config','envio','vw_contato_atual','vw_config_atual');
    IF problema IS NOT NULL THEN
        RAISE EXCEPTION 'Objeto inesperado no schema agentes: %. Nada foi gravado.', problema;
    END IF;

    RAISE NOTICE 'OK Fase 3b: agentes_vigia + contato, config, envio + 2 views. Ninguém altera/apaga; sócias sem acesso a contato/envio.';
END
$$;

COMMIT;

-- =============================================================================
-- PASSO SEGUINTE, no PC do Thiago (pasta DEV):
--     python C:\Users\thiag\Nala-Analises-dev\mural.py provar
--     python C:\Users\thiag\Nala-Analises-dev\definir_senha_leitura.py agentes_vigia
-- =============================================================================
