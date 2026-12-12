## Cronograma: ler antes de começar

Antes de propor ou construir qualquer coisa do escritório virtual (vigias, supervisor, gerentes, analistas, coletores), leia o cronograma no banco:

    python C:\Users\thiag\Nala-Analises\cronograma.py ler

Só o [MESTRE] grava nele. As outras sessões pedem a mudança pelo mural (`mural.py`).

## Log de Atividades — Notion

Sempre que fizer commit de algo relevante (novo módulo, correção de bug, migração de banco), registre uma entrada no Log de Atividades do Notion usando o MCP do Notion disponível, com:
- Resumo: título curto (ex: "Fix: margem TikTok em _processar_df")
- Data e hora: data e hora atuais no formato YYYY-MM-DDTHH:MM:SS (datetime, não só data)
- Autor: "Claude Code"
- Projeto: "Sistema Nala"
- Área: "Operação Nala"
- Detalhes: o que foi feito, qual arquivo, qual commit hash

Não registre para commits vazios (force redeploy) ou mudanças triviais.
O data source ID do Log de Atividades é: 84942bba-99e0-4dae-abd1-99cfd443a46f
