---------------------------- MODULE Transacoes ----------------------------
(* O protocolo de grupos/transacao.go. Cada grupo é tratado como um passo só, porque dentro dele quem garante a ordem é o Raft.
   Um pedido de preparo já enviado pode chegar a qualquer momento e quantas vezes for: assim o TLC também tenta cada um atrasado e repetido. *)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Grupos, Donas, MaxN, ComFecho, DecisaoUnica

Txs == Donas \X (1..MaxN)
Nada == <<"nada", 0>>

VARIABLES
  presa,     \* por grupo: a transação que segura a chave, ou Nada
  fecho,     \* por grupo e dona: a última encerrada
  gravadas,  \* por grupo: as transações que gravaram, na ordem
  registro,  \* por dona: a última decisão
  coord      \* por dona: em que passo está, qual o número, que grupos ouviu e o que disse ao cliente que valeu

vars == <<presa, fecho, gravadas, registro, coord>>

Init ==
  /\ presa = [g \in Grupos |-> Nada]
  /\ fecho = [g \in Grupos |-> [d \in Donas |-> 0]]
  /\ gravadas = [g \in Grupos |-> <<>>]
  /\ registro = [d \in Donas |-> [n |-> 0, foi |-> FALSE]]
  /\ coord = [d \in Donas |-> [passo |-> "livre", n |-> 0, ouviu |-> {}, valeu |-> {}]]

Comecar(d) ==
  /\ coord[d].passo = "livre" /\ coord[d].n < MaxN
  /\ coord' = [coord EXCEPT ![d].passo = "preparando", ![d].n = @ + 1]
  /\ UNCHANGED <<presa, fecho, gravadas, registro>>

(* Vale para um pedido novo, atrasado ou repetido. *)
Preparar(g, t) ==
  /\ t[2] <= coord[t[1]].n
  /\ presa[g] = Nada
  /\ ComFecho => t[2] > fecho[g][t[1]]
  /\ presa' = [presa EXCEPT ![g] = t]
  /\ UNCHANGED <<fecho, gravadas, registro, coord>>

Terminar(g, t, foi) ==
  /\ presa' = [presa EXCEPT ![g] = IF @ = t THEN Nada ELSE @]
  /\ gravadas' = [gravadas EXCEPT ![g] = IF presa[g] = t /\ foi THEN Append(@, t) ELSE @]
  /\ fecho' = [fecho EXCEPT ![g][t[1]] = IF t[2] > @ THEN t[2] ELSE @]

(* Quem coordena só confirma depois de ouvir que todos os grupos prepararam. A chave pode ter sido solta desde então. *)
Ouvir(d, g) ==
  /\ coord[d].passo = "preparando" /\ g \notin coord[d].ouviu /\ presa[g] = <<d, coord[d].n>>
  /\ coord' = [coord EXCEPT ![d].ouviu = @ \cup {g}]
  /\ UNCHANGED <<presa, fecho, gravadas, registro>>

Confirmar(d) ==
  LET n == coord[d].n IN
  /\ coord[d].passo = "preparando"
  /\ coord[d].ouviu = Grupos
  /\ IF registro[d].n < n \/ ~DecisaoUnica
     THEN /\ registro' = [registro EXCEPT ![d] = [n |-> n, foi |-> TRUE]]
          /\ coord' = [coord EXCEPT ![d].passo = "encerrando", ![d].ouviu = {}, ![d].valeu = @ \cup {n}]
     ELSE /\ coord' = [coord EXCEPT ![d].passo = "encerrando", ![d].ouviu = {}]
          /\ UNCHANGED registro
  /\ UNCHANGED <<presa, fecho, gravadas>>

(* Um grupo recusou ou demorou. Ainda não há decisão, e quem coordena nunca mais vai confirmar esta. *)
Abandonar(d) ==
  /\ coord[d].passo = "preparando"
  /\ coord' = [coord EXCEPT ![d].passo = "encerrando", ![d].ouviu = {}]
  /\ UNCHANGED <<presa, fecho, gravadas, registro>>

Foi(d, n) == registro[d].n = n /\ registro[d].foi

Encerrar(d, g) ==
  LET n == coord[d].n IN
  /\ coord[d].passo = "encerrando"
  /\ fecho[g][d] < n \/ presa[g] = <<d, n>>
  /\ Terminar(g, <<d, n>>, Foi(d, n))
  /\ UNCHANGED <<registro, coord>>

(* Só começa outra depois que todos os grupos responderam que encerraram. *)
Liberar(d) ==
  /\ coord[d].passo = "encerrando"
  /\ \A g \in Grupos : fecho[g][d] >= coord[d].n
  /\ coord' = [coord EXCEPT ![d].passo = "livre"]
  /\ UNCHANGED <<presa, fecho, gravadas, registro>>

Cair(d) ==
  /\ coord[d].passo \in {"preparando", "encerrando"}
  /\ coord' = [coord EXCEPT ![d].passo = "caiu", ![d].ouviu = {}]
  /\ UNCHANGED <<presa, fecho, gravadas, registro>>

(* Outro cliente esbarra na chave presa. Primeiro garante que há uma decisão, depois a cumpre. *)
Desfazer(g) ==
  LET t == presa[g] IN
  /\ t # Nada /\ registro[t[1]].n < t[2]
  /\ registro' = [registro EXCEPT ![t[1]] = [n |-> t[2], foi |-> FALSE]]
  /\ UNCHANGED <<presa, fecho, gravadas, coord>>

Cumprir(d, g) ==
  LET n == registro[d].n IN
  /\ n > 0 /\ (fecho[g][d] < n \/ presa[g] = <<d, n>>)
  /\ Terminar(g, <<d, n>>, registro[d].foi)
  /\ UNCHANGED <<registro, coord>>

Next ==
  \/ \E d \in Donas : Comecar(d) \/ Confirmar(d) \/ Abandonar(d) \/ Liberar(d) \/ Cair(d)
  \/ \E d \in Donas, g \in Grupos : Ouvir(d, g) \/ Encerrar(d, g) \/ Cumprir(d, g)
  \/ \E g \in Grupos, t \in Txs : Preparar(g, t)
  \/ \E g \in Grupos : Desfazer(g)

Spec == Init /\ [][Next]_vars /\ \A g \in Grupos : WF_vars(Desfazer(g)) /\ \A d \in Donas : WF_vars(Cumprir(d, g))

----------------------------------------------------------------------------
Posicoes(g, t) == {i \in 1..Len(gravadas[g]) : gravadas[g][i] = t}
Gravou(g, t) == Posicoes(g, t) # {}

NuncaDuasVezes == \A g \in Grupos, t \in Txs : Cardinality(Posicoes(g, t)) <= 1

(* O que foi desfeito não grava em lugar nenhum. O que o cliente ouviu que valeu está gravado, ou preso esperando para gravar. *)
TudoOuNada ==
  \A d \in Donas, n \in 1..MaxN :
    LET t == <<d, n>> IN
    /\ (\E g \in Grupos : Gravou(g, t)) => \A g \in Grupos : Gravou(g, t) \/ presa[g] = t
    /\ n \in coord[d].valeu => \A g \in Grupos : Gravou(g, t) \/ presa[g] = t

(* Os grupos concordam sobre quem veio antes. É isso que faz o resultado ser igual a uma transação por vez. *)
MesmaOrdem ==
  \A g, h \in Grupos, t, u \in Txs :
    \A i \in Posicoes(g, t), j \in Posicoes(g, u), k \in Posicoes(h, t), l \in Posicoes(h, u) : (i < j) => (k < l) \/ t = u

(* Uma chave presa sempre é solta, mesmo que quem coordenava tenha caído. *)
Simetria == Permutations(Grupos) \cup Permutations(Donas)

SempreSolta == \A g \in Grupos, t \in Txs : (presa[g] = t) ~> (presa[g] # t)
============================================================================
