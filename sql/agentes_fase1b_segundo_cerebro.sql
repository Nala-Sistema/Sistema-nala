-- =============================================================================
-- BASE DOS AGENTES — FASE 1b: o mural vira o "segundo cérebro" do Sistema Nala
-- (conversa [BASE DOS AGENTES], 01/12/2026; aprovado pelo Thiago via [MESTRE])
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase1b_segundo_cerebro.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- PRÉ-REQUISITO: C:\Users\thiag\Sistema-nala\sql\agentes_fase1_mural.sql já rodado.
-- ANTES DE RODAR: passar pelo auditor-tecnico.
-- DESFAZER: C:\Users\thiag\Sistema-nala\sql\agentes_fase1b_segundo_cerebro_DESFAZER.sql
-- DEPOIS: python C:\Users\thiag\Nala-Analises\mural.py provar
--
-- O QUE FAZ
--   1. Tipos novos no mural: ideia, pendencia, regra, analise (além de aviso,
--      pergunta, resposta, decisao, ficha).
--   2. Colunas novas:
--        dono   thiago | patricia | larissa | andre | mestre | escala
--        prazo  data
--        status aberta | em_andamento | feita | cancelada — SÓ numa linha que
--               responde a uma pendência. O status da pendência é o da
--               resposta mais nova com status; sem nenhuma, "aberta".
--               A mesma linha pode trocar dono e prazo (vale o mais novo).
--      Pendência nasce com dono (obrigatório). Nada de UPDATE: tudo por linha nova.
--   3. O gatilho passa a recusar status em linha que não responde a uma
--      pendência (o banco garante, não o script).
--   4. View agentes.vw_pendencias: cada pendência com status, dono e prazo
--      ATUAIS, aberta (aberta/em_andamento) e atrasada (prazo antes de hoje,
--      dia de São Paulo).
--   5. Permissões: as mesmas da Fase 1 (SELECT + INSERT por coluna, sem id),
--      agora incluindo as colunas e a view novas. Mais nada.
--   6. Confere tudo no fim; desvio => ERRO => nada fica gravado.
--
-- É SEGURO RODAR DE NOVO. Não apaga nem altera mensagem.
-- =============================================================================
BEGIN;

SET LOCAL lock_timeout = '5s';

-- 1. Tipos ---------------------------------------------------------------------
ALTER TABLE agentes.mural DROP CONSTRAINT IF EXISTS mural_tipo_check;
ALTER TABLE agentes.mural ADD CONSTRAINT mural_tipo_check
    CHECK (tipo IN ('aviso','pergunta','resposta','decisao','ficha',
                    'ideia','pendencia','regra','analise'));

-- 2. Colunas -------------------------------------------------------------------
ALTER TABLE agentes.mural ADD COLUMN IF NOT EXISTS dono   text;
ALTER TABLE agentes.mural ADD COLUMN IF NOT EXISTS prazo  date;
ALTER TABLE agentes.mural ADD COLUMN IF NOT EXISTS status text;

ALTER TABLE agentes.mural DROP CONSTRAINT IF EXISTS mural_dono_check;
ALTER TABLE agentes.mural ADD CONSTRAINT mural_dono_check
    CHECK (dono IN ('thiago','patricia','larissa','andre','mestre','escala'));
ALTER TABLE agentes.mural DROP CONSTRAINT IF EXISTS mural_status_check;
ALTER TABLE agentes.mural ADD CONSTRAINT mural_status_check
    CHECK (status IN ('aberta','em_andamento','feita','cancelada'));
-- status só em resposta/decisão (o gatilho confere que o pai é uma pendência)
ALTER TABLE agentes.mural DROP CONSTRAINT IF EXISTS mural_status_so_em_resposta;
ALTER TABLE agentes.mural ADD CONSTRAINT mural_status_so_em_resposta
    CHECK (status IS NULL OR (tipo IN ('resposta','decisao') AND responde_a IS NOT NULL));
ALTER TABLE agentes.mural DROP CONSTRAINT IF EXISTS mural_pendencia_tem_dono;
ALTER TABLE agentes.mural ADD CONSTRAINT mural_pendencia_tem_dono
    CHECK (tipo <> 'pendencia' OR dono IS NOT NULL);
ALTER TABLE agentes.mural DROP CONSTRAINT IF EXISTS mural_prazo_razoavel;
ALTER TABLE agentes.mural ADD CONSTRAINT mural_prazo_razoavel
    CHECK (prazo IS NULL OR prazo BETWEEN DATE '2026-01-01' AND DATE '2030-12-31');

CREATE INDEX IF NOT EXISTS ix_mural_tipo ON agentes.mural (tipo, criado_em DESC);

-- 3. Gatilho: carimba autor/hora e confere status -------------------------------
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

-- 4. Views ---------------------------------------------------------------------
-- As duas da Fase 1 são refeitas para trazer as colunas novas (m.* expande na
-- criação; colunas novas entram no fim, o que o OR REPLACE aceita).
CREATE OR REPLACE VIEW agentes.vw_mural_aberto
WITH (security_invoker = true) AS
SELECT m.*
  FROM agentes.mural m
 WHERE m.tipo = 'pergunta'
   AND NOT EXISTS (SELECT 1 FROM agentes.mural r
                    WHERE r.responde_a = m.id
                      AND r.tipo IN ('resposta','decisao'));

CREATE OR REPLACE VIEW agentes.vw_mural_conversa
WITH (security_invoker = true) AS
WITH RECURSIVE fio AS (
    SELECT m.id AS raiz_id, 0 AS nivel, ARRAY[m.id] AS caminho, m.*
      FROM agentes.mural m
     WHERE m.responde_a IS NULL
    UNION ALL
    SELECT f.raiz_id, f.nivel + 1, f.caminho || m.id, m.*
      FROM fio f
      JOIN agentes.mural m ON m.responde_a = f.id
     WHERE f.nivel < 50
)
SELECT * FROM fio;

CREATE OR REPLACE VIEW agentes.vw_pendencias
WITH (security_invoker = true) AS
SELECT s.*,
       s.status IN ('aberta','em_andamento') AS aberta,
       -- coalesce: sem prazo = não atrasada (NULL ia para o topo do ORDER BY DESC)
       coalesce(s.status IN ('aberta','em_andamento')
           AND s.prazo < (now() AT TIME ZONE 'America/Sao_Paulo')::date, false) AS atrasada
  FROM (
    SELECT p.id, p.criado_em, p.autor, p.de, p.para, p.assunto, p.marketplace,
           p.loja, p.sku, p.anuncio, p.texto,
           coalesce((SELECT r.status FROM agentes.mural r
                      WHERE r.responde_a = p.id AND r.status IS NOT NULL
                      ORDER BY r.id DESC LIMIT 1), 'aberta')         AS status,
           coalesce((SELECT r.dono FROM agentes.mural r
                      WHERE r.responde_a = p.id AND r.dono IS NOT NULL
                      ORDER BY r.id DESC LIMIT 1), p.dono)           AS dono,
           coalesce((SELECT r.prazo FROM agentes.mural r
                      WHERE r.responde_a = p.id AND r.prazo IS NOT NULL
                      ORDER BY r.id DESC LIMIT 1), p.prazo)          AS prazo,
           coalesce((SELECT max(r.criado_em) FROM agentes.mural r
                      WHERE r.responde_a = p.id), p.criado_em)       AS atualizado_em,
           (SELECT count(*) FROM agentes.mural r WHERE r.responde_a = p.id) AS n_resp
      FROM agentes.mural p
     WHERE p.tipo = 'pendencia') s;

-- 5. Permissões: zera e concede de novo (mesmo desenho da Fase 1) --------------
REVOKE ALL ON ALL TABLES    IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA agentes FROM PUBLIC, agentes_leitura, patricia_leitura, larissa_leitura;

GRANT USAGE ON SCHEMA agentes TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT SELECT ON agentes.mural, agentes.vw_mural_aberto, agentes.vw_mural_conversa,
                agentes.vw_pendencias
      TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT INSERT (criado_em, autor, de, para, tipo, assunto, marketplace, loja, sku,
              anuncio, texto, responde_a, dono, prazo, status)
      ON agentes.mural TO agentes_leitura, patricia_leitura, larissa_leitura;
GRANT USAGE ON SEQUENCE agentes.mural_id_seq TO agentes_leitura, patricia_leitura, larissa_leitura;

-- 6. Conferência ---------------------------------------------------------------
DO $$
DECLARE
    r        text;
    v        text;
    problema text;
BEGIN
    FOREACH r IN ARRAY ARRAY['agentes_leitura','patricia_leitura','larissa_leitura'] LOOP
        IF has_table_privilege(r, 'agentes.mural', 'UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
           OR has_any_column_privilege(r, 'agentes.mural', 'UPDATE, REFERENCES') THEN
            RAISE EXCEPTION '% pode alterar/apagar agentes.mural. Nada foi gravado.', r;
        END IF;
        IF NOT has_table_privilege(r, 'agentes.mural', 'SELECT')
           OR NOT has_column_privilege(r, 'agentes.mural', 'texto', 'INSERT')
           OR NOT has_column_privilege(r, 'agentes.mural', 'status', 'INSERT')
           OR NOT has_column_privilege(r, 'agentes.mural', 'prazo', 'INSERT')
           OR NOT has_column_privilege(r, 'agentes.mural', 'dono', 'INSERT') THEN
            RAISE EXCEPTION '% ficou sem SELECT/INSERT na mural. Nada foi gravado.', r;
        END IF;
        IF has_column_privilege(r, 'agentes.mural', 'id', 'INSERT') THEN
            RAISE EXCEPTION '% pode escolher o id. Nada foi gravado.', r;
        END IF;
        FOREACH v IN ARRAY ARRAY['agentes.vw_mural_aberto','agentes.vw_mural_conversa','agentes.vw_pendencias'] LOOP
            IF NOT has_table_privilege(r, v, 'SELECT')
               OR has_table_privilege(r, v, 'INSERT, UPDATE, DELETE, TRUNCATE, MAINTAIN') THEN
                RAISE EXCEPTION '% com permissão errada em %. Nada foi gravado.', r, v;
            END IF;
        END LOOP;
        IF has_sequence_privilege(r, 'agentes.mural_id_seq', 'UPDATE') THEN
            RAISE EXCEPTION '% pode mexer na sequência. Nada foi gravado.', r;
        END IF;
        IF has_schema_privilege(r, 'agentes', 'CREATE') THEN
            RAISE EXCEPTION '% pode criar objeto no schema agentes. Nada foi gravado.', r;
        END IF;
    END LOOP;

    SELECT string_agg(relname, ', ') INTO problema
      FROM pg_class
     WHERE relnamespace = 'agentes'::regnamespace
       AND relkind IN ('r','p','v','m','f')
       AND relname NOT IN ('mural','vw_mural_aberto','vw_mural_conversa','vw_pendencias');
    IF problema IS NOT NULL THEN
        RAISE EXCEPTION 'Objeto inesperado no schema agentes: %. Nada foi gravado.', problema;
    END IF;

    RAISE NOTICE 'OK 1b: tipos novos, dono/prazo/status, vw_pendencias. Três usuários: SELECT e INSERT (sem id), nada de UPDATE/DELETE.';
END
$$;

COMMIT;

-- =============================================================================
-- PASSO SEGUINTE, no PC do Thiago, chave agentes_leitura:
--     python C:\Users\thiag\Nala-Analises\mural.py provar
-- Tem que terminar com "PROVA OK".
-- =============================================================================
