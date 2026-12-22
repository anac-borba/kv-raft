# 6. Leituras por ReadIndex

**Situação:** aceita (substitui a [decisão 2](0002-leituras-pelo-log.md))

## Contexto
Na primeira versão, toda leitura virava uma entrada no log ([decisão 2](0002-leituras-pelo-log.md)). Era correto, mas cada leitura aumentava o log e esperava uma gravação em disco na maioria dos nós.

## Decisão
Usar o ReadIndex da seção 8 do artigo:
1. O líder anota o índice confirmado atual. Ele só aceita fazer isso depois de confirmar uma entrada do próprio termo, por isso grava uma entrada vazia ao assumir.
2. Envia uma rodada de batimentos e espera a resposta da maioria, o que prova que ainda é líder.
3. Espera a máquina de estados aplicar até aquele índice e responde com o valor local.

## Alternativas consideradas
- **Continuar passando pelo log:** simples, mas grava no disco a cada leitura.
- **Leases (o líder responde sozinho enquanto o prazo da liderança não vence):** dispensa a rodada de batimentos, mas depende de os relógios das máquinas andarem em ritmo parecido.

## Consequências
- As leituras continuam linearizáveis e não aumentam o log nem gravam no disco.
- Cada leitura ainda custa uma rodada de rede até a maioria.
- Um líder isolado numa minoria não consegue confirmar a liderança e recusa a leitura, o que um teste verifica.
