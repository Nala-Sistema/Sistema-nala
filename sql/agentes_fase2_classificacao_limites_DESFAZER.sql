-- =============================================================================
-- DESFAZ a Fase 2 (C:\Users\thiag\Sistema-nala\sql\agentes_fase2_classificacao_limites.sql)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_fase2_classificacao_limites_DESFAZER.sql
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
--
-- ATENÇÃO: só roda se NÃO houver classificação gravada e se limites/donos
-- forem só a carga inicial (autor neondb_owner). Senão para com erro e nada
-- muda: apagar classificação é decisão, não conserto (fale com o Mestre).
-- O mural (Fase 1/1b) não é tocado.
-- =============================================================================
BEGIN;
SET LOCAL lock_timeout = '5s';
LOCK TABLE agentes.classificacao, agentes.limite, agentes.loja_dono IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM agentes.classificacao)
       OR EXISTS (SELECT 1 FROM agentes.limite    WHERE autor <> 'neondb_owner')
       OR EXISTS (SELECT 1 FROM agentes.loja_dono WHERE autor <> 'neondb_owner') THEN
        RAISE EXCEPTION 'Já há classificação ou limite/dono gravado por alguém. Nada foi desfeito.';
    END IF;
END
$$;

DROP VIEW IF EXISTS agentes.vw_classe_promover;
DROP VIEW IF EXISTS agentes.vw_classe_atual;
DROP VIEW IF EXISTS agentes.vw_limite_atual;
DROP VIEW IF EXISTS agentes.vw_loja_dono;
DROP TABLE IF EXISTS agentes.classificacao;
DROP TABLE IF EXISTS agentes.limite;
DROP TABLE IF EXISTS agentes.loja_dono;
DROP FUNCTION IF EXISTS agentes.classificacao_carimbar();
DROP FUNCTION IF EXISTS agentes.limite_carimbar();
DROP FUNCTION IF EXISTS agentes.loja_dono_carimbar();
COMMIT;
