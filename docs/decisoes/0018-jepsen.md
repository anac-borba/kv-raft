# 18. Testar com o Jepsen

**Situação:** aceita

## Contexto
Os testes daqui usam uma rede simulada e um verificador que eu mesma escrevi. Se os dois tiverem o mesmo engano que o banco, ninguém percebe.

## Decisão
O [Jepsen](https://jepsen.io), usado para achar defeitos em bancos conhecidos, testa os programas de verdade. São cinco máquinas no Docker. Dez clientes leem, gravam e trocam valores enquanto ele mata nós, congela processos e corta a rede. No fim, ele confere se existe uma ordem possível para tudo o que os clientes viram.

O teste roda toda semana, por cinco minutos. Depois, tiro de propósito a parte do código em que o líder confirma que ainda é líder antes de responder. O Jepsen tem que reprovar essa versão. Se aprovar, o teste falha.

Na primeira rodada, foram 11.746 pedidos com as falhas ligadas, e 3.051 tiveram a confirmação. A maior parte dos outros chegou enquanto não havia líder. O Jepsen aprovou a versão certa e reprovou a que tinha o defeito.

## Alternativas consideradas
- **Só o verificador próprio:** é rápido e roda a cada mudança, então continua. O Jepsen é a segunda opinião.
- **Maelstrom:** é do mesmo autor e mais simples, mas troca a rede por mensagens dele, e o servidor HTTP ficaria de fora.

## Consequências
- Passar não prova que não há defeito. Prova que nenhum apareceu naqueles minutos.
- As transações entre grupos e a troca de membros ainda não passam por ele.
- Ele precisa de Docker e leva uns dez minutos, então não roda a cada mudança.
