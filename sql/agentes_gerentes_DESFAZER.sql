-- =============================================================================
-- DESFAZ os gerentes (C:\Users\thiag\Sistema-nala\sql\agentes_gerentes.sql)
-- =============================================================================
-- ARQUIVO: C:\Users\thiag\Sistema-nala\sql\agentes_gerentes_DESFAZER.sql
--          (até o merge: C:\Users\thiag\Sistema-nala-gerentes\sql\agentes_gerentes_DESFAZER.sql)
-- ONDE RODAR: projeto Neon "Gestão Marketplaces" (still-shape-14526725),
--             branch "production", banco "neondb".
-- CREDENCIAL: DONO do banco (neondb_owner), no SQL Editor.
-- COMO RODAR: colar o arquivo INTEIRO e executar de uma vez.
--
-- ANTES: desligar os gerentes, senão o passo deles falha na rodada seguinte:
--   python C:\Users\thiag\Nala-Analises\mural.py config --chave gerente_ligado --valor nao --confirmar
--   (desligado, os ESCALADOS voltam ao resumo do avisar.py).
--
-- O QUE FAZ
--   - Volta o gatilho do mural ao texto da Fase 3b (o robô só escreve aviso).
--   - Tira do robô o INSERT em dono, responde_a e status.
--   - NÃO apaga nada: as pautas já gravadas FICAM no mural (histórico). As que
--     estiverem abertas não fecham mais sozinhas: fechar com mural.py atualizar.
--   - Confere no fim.
-- =============================================================================
BEGIN;
SET LOCAL lock_timeout = '5s';

-- 1. Gatilho de volta ao texto da Fase 3b --------------------------------------------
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

-- 2. Permissão -------------------------------------------------------------------------
REVOKE INSERT (dono, responde_a, status) ON agentes.mural FROM agentes_vigia;

-- 3. Conferência --------------------------------------------------------------------
DO $$
DECLARE
    def  text;
    cols text;
BEGIN
    SELECT pg_get_functiondef('agentes.mural_carimbar()'::regprocedure) INTO def;
    IF def LIKE '%Gerente %' OR def NOT LIKE '%o robô só escreve aviso no mural%' THEN
        RAISE EXCEPTION 'gatilho do mural não voltou ao texto da Fase 3b. Nada foi desfeito.';
    END IF;
    SELECT string_agg(a.attname, ',' ORDER BY a.attname) INTO cols
      FROM pg_attribute a
     WHERE a.attrelid = 'agentes.mural'::regclass AND a.attnum > 0 AND NOT a.attisdropped
       AND has_column_privilege('agentes_vigia', 'agentes.mural', a.attname, 'INSERT');
    IF cols IS DISTINCT FROM
       'anuncio,assunto,autor,criado_em,de,loja,marketplace,para,sku,texto,tipo' THEN
        RAISE EXCEPTION 'colunas do robô no mural não voltaram: %. Nada foi desfeito.', cols;
    END IF;
    RAISE NOTICE 'OK: gerentes desfeitos (o robô só escreve aviso; pautas antigas ficam no mural).';
END
$$;

COMMIT;
