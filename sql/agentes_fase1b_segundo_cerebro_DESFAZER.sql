-- =============================================================================
-- DESFAZ a Fase 1b (C:\Users\thiag\Sistema-nala\sql\agentes_fase1b_segundo_cerebro.sql)
-- e volta o mural ao desenho da Fase 1.
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase1b_segundo_cerebro_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
--
-- ATENÇÃO: só roda se NÃO houver linha com tipo novo (ideia, pendencia, regra,
-- analise) nem com dono/prazo/status: senão para com erro e nada muda. Se já
-- houver, exporte antes (SELECT * FROM agentes.mural ORDER BY id) e fale com o
-- Mestre: apagar registro do segundo cérebro é decisão, não conserto.
-- =============================================================================
BEGIN;
SET LOCAL lock_timeout = '5s';
-- trava antes de conferir: nada entra entre a conferência e o DROP COLUMN
LOCK TABLE agentes.mural IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM agentes.mural
                WHERE tipo IN ('ideia','pendencia','regra','analise')
                   OR dono IS NOT NULL OR prazo IS NOT NULL OR status IS NOT NULL) THEN
        RAISE EXCEPTION 'Já há registros da Fase 1b no mural. Nada foi desfeito.';
    END IF;
END
$$;

DROP VIEW IF EXISTS agentes.vw_pendencias;
DROP VIEW IF EXISTS agentes.vw_mural_aberto;
DROP VIEW IF EXISTS agentes.vw_mural_conversa;
DROP INDEX IF EXISTS agentes.ix_mural_tipo;
ALTER TABLE agentes.mural
    DROP CONSTRAINT IF EXISTS mural_status_so_em_resposta,
    DROP CONSTRAINT IF EXISTS mural_pendencia_tem_dono,
    DROP CONSTRAINT IF EXISTS mural_prazo_razoavel,
    DROP CONSTRAINT IF EXISTS mural_dono_check,
    DROP CONSTRAINT IF EXISTS mural_status_check,
    DROP COLUMN IF EXISTS dono,
    DROP COLUMN IF EXISTS prazo,
    DROP COLUMN IF EXISTS status,
    DROP CONSTRAINT IF EXISTS mural_tipo_check;
ALTER TABLE agentes.mural ADD CONSTRAINT mural_tipo_check
    CHECK (tipo IN ('aviso','pergunta','resposta','decisao','ficha'));

CREATE OR REPLACE FUNCTION agentes.mural_carimbar()
RETURNS trigger LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog AS $$
BEGIN
    NEW.autor     := session_user;
    NEW.criado_em := now();
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION agentes.mural_carimbar() FROM PUBLIC;

CREATE VIEW agentes.vw_mural_aberto WITH (security_invoker = true) AS
SELECT m.* FROM agentes.mural m
 WHERE m.tipo = 'pergunta'
   AND NOT EXISTS (SELECT 1 FROM agentes.mural r
                    WHERE r.responde_a = m.id AND r.tipo IN ('resposta','decisao'));
CREATE VIEW agentes.vw_mural_conversa WITH (security_invoker = true) AS
WITH RECURSIVE fio AS (
    SELECT m.id AS raiz_id, 0 AS nivel, ARRAY[m.id] AS caminho, m.*
      FROM agentes.mural m WHERE m.responde_a IS NULL
    UNION ALL
    SELECT f.raiz_id, f.nivel + 1, f.caminho || m.id, m.*
      FROM fio f JOIN agentes.mural m ON m.responde_a = f.id WHERE f.nivel < 50)
SELECT * FROM fio;

GRANT SELECT ON agentes.vw_mural_aberto, agentes.vw_mural_conversa
      TO agentes_leitura, patricia_leitura, larissa_leitura;
COMMIT;
