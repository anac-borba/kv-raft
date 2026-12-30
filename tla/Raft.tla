------------------------------- MODULE Raft -------------------------------
(* Eleição, replicação e confirmação, como em raft/raft.go. As mensagens nunca somem de Msgs: podem atrasar, repetir ou nunca ser lidas.
   Ficaram de fora a fotografia, a troca de membros e a pré-votação, que são cobertas pelos testes em Go. *)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Nos, MaxTermo, MaxLog, SoTermoAtual, LogAtualizado

VARIABLES termo, votou, papel, log, commit, votos, casado, Msgs, confirmadas

vars == <<termo, votou, papel, log, commit, votos, casado, Msgs, confirmadas>>

Maiorias == {S \in SUBSET Nos : 2 * Cardinality(S) > Cardinality(Nos)}
Ninguem == "ninguem"
UltimoTermo(l) == IF l = <<>> THEN 0 ELSE l[Len(l)]
Menor(a, b) == IF a < b THEN a ELSE b
Maior(a, b) == IF a > b THEN a ELSE b

(* Uma entrada é só o termo em que foi criada: dentro de um termo há um líder só, então termo e posição já a identificam. *)
Init ==
  /\ termo = [n \in Nos |-> 0]
  /\ votou = [n \in Nos |-> Ninguem]
  /\ papel = [n \in Nos |-> "seguidor"]
  /\ log = [n \in Nos |-> <<>>]
  /\ commit = [n \in Nos |-> 0]
  /\ votos = [n \in Nos |-> {}]
  /\ casado = [n \in Nos |-> [m \in Nos |-> 0]]
  /\ Msgs = {}
  /\ confirmadas = {}

Candidatar(n) ==
  /\ papel[n] # "lider" /\ termo[n] < MaxTermo
  /\ termo' = [termo EXCEPT ![n] = @ + 1]
  /\ votou' = [votou EXCEPT ![n] = n]
  /\ papel' = [papel EXCEPT ![n] = "candidato"]
  /\ votos' = [votos EXCEPT ![n] = {n}]
  /\ Msgs' = Msgs \cup {[tipo |-> "pede", termo |-> termo[n] + 1, de |-> n, tam |-> Len(log[n]), ult |-> UltimoTermo(log[n])]}
  /\ UNCHANGED <<log, commit, casado, confirmadas>>

(* O nó muda de termo ao ver um maior, e aí volta a ser seguidor. *)
Acompanhar(n, t) ==
  /\ termo' = [termo EXCEPT ![n] = Maior(@, t)]
  /\ papel' = [papel EXCEPT ![n] = IF t > termo[n] THEN "seguidor" ELSE @]

Votar(n, m) ==
  /\ m.tipo = "pede" /\ m.de # n /\ m.termo >= termo[n]
  /\ m.termo > termo[n] \/ votou[n] = Ninguem
  /\ LogAtualizado => (m.ult > UltimoTermo(log[n]) \/ (m.ult = UltimoTermo(log[n]) /\ m.tam >= Len(log[n])))
  /\ Acompanhar(n, m.termo)
  /\ votou' = [votou EXCEPT ![n] = m.de]
  /\ Msgs' = Msgs \cup {[tipo |-> "voto", termo |-> m.termo, de |-> n, para |-> m.de]}
  /\ UNCHANGED <<log, commit, votos, casado, confirmadas>>

Contar(n, m) ==
  /\ m.tipo = "voto" /\ m.para = n /\ m.termo = termo[n] /\ papel[n] = "candidato"
  /\ votos' = [votos EXCEPT ![n] = @ \cup {m.de}]
  /\ UNCHANGED <<termo, votou, papel, log, commit, casado, Msgs, confirmadas>>

Assumir(n) ==
  /\ papel[n] = "candidato" /\ votos[n] \in Maiorias /\ Len(log[n]) < MaxLog
  /\ papel' = [papel EXCEPT ![n] = "lider"]
  /\ log' = [log EXCEPT ![n] = Append(@, termo[n])]
  /\ casado' = [casado EXCEPT ![n] = [m \in Nos |-> IF m = n THEN Len(log[n]) + 1 ELSE 0]]
  /\ UNCHANGED <<termo, votou, commit, votos, Msgs, confirmadas>>

Propor(n) ==
  /\ papel[n] = "lider" /\ Len(log[n]) < MaxLog
  /\ log' = [log EXCEPT ![n] = Append(@, termo[n])]
  /\ casado' = [casado EXCEPT ![n][n] = Len(log[n]) + 1]
  /\ UNCHANGED <<termo, votou, papel, commit, votos, Msgs, confirmadas>>

Enviar(n, ant) ==
  /\ papel[n] = "lider" /\ ant \in 0..(Len(log[n]) - 1)
  /\ Msgs' = Msgs \cup {[tipo |-> "anexa", termo |-> termo[n], de |-> n, ant |-> ant, termoAnt |-> IF ant = 0 THEN 0 ELSE log[n][ant],
                         novas |-> <<log[n][ant + 1]>>, commit |-> commit[n]]}
  /\ UNCHANGED <<termo, votou, papel, log, commit, votos, casado, confirmadas>>

Anexar(n, m) ==
  LET ate == m.ant + Len(m.novas)
      igual == Len(log[n]) >= ate /\ log[n][ate] = m.novas[1]
      novo == IF igual THEN log[n] ELSE SubSeq(log[n], 1, m.ant) \o m.novas
      c == Maior(commit[n], Menor(m.commit, ate)) IN
  /\ m.tipo = "anexa" /\ m.de # n /\ m.termo >= termo[n]
  /\ IF m.ant = 0 THEN TRUE ELSE Len(log[n]) >= m.ant /\ log[n][m.ant] = m.termoAnt
  /\ termo' = [termo EXCEPT ![n] = m.termo]
  /\ votou' = [votou EXCEPT ![n] = IF m.termo > termo[n] THEN Ninguem ELSE @]
  /\ papel' = [papel EXCEPT ![n] = "seguidor"]
  /\ log' = [log EXCEPT ![n] = novo]
  /\ commit' = [commit EXCEPT ![n] = c]
  /\ confirmadas' = confirmadas \cup {<<i, novo[i]>> : i \in 1..c}
  /\ Msgs' = Msgs \cup {[tipo |-> "tem", termo |-> m.termo, de |-> n, para |-> m.de, ate |-> ate]}
  /\ UNCHANGED <<votos, casado>>

Casar(n, m) ==
  /\ m.tipo = "tem" /\ m.para = n /\ m.termo = termo[n] /\ papel[n] = "lider"
  /\ casado' = [casado EXCEPT ![n][m.de] = Maior(@, m.ate)]
  /\ UNCHANGED <<termo, votou, papel, log, commit, votos, Msgs, confirmadas>>

(* Seção 5.4.2 do artigo: o líder só confirma contando cópias de uma entrada do próprio termo. *)
Confirmar(n, i) ==
  /\ papel[n] = "lider" /\ i \in (commit[n] + 1)..Len(log[n])
  /\ {m \in Nos : casado[n][m] >= i} \in Maiorias
  /\ SoTermoAtual => log[n][i] = termo[n]
  /\ commit' = [commit EXCEPT ![n] = i]
  /\ confirmadas' = confirmadas \cup {<<j, log[n][j]>> : j \in 1..i}
  /\ UNCHANGED <<termo, votou, papel, log, votos, casado, Msgs>>

Next ==
  \/ \E n \in Nos : Candidatar(n) \/ Assumir(n) \/ Propor(n)
  \/ \E n \in Nos, m \in Msgs : Votar(n, m) \/ Contar(n, m) \/ Anexar(n, m) \/ Casar(n, m)
  \/ \E n \in Nos, i \in 0..MaxLog : Enviar(n, i) \/ Confirmar(n, i)

Spec == Init /\ [][Next]_vars

(* A figura 8 do artigo com três nós: um líder do termo 1 e outro do termo 2 gravaram só em si mesmos.
   Começar daqui deixa o TLC chegar em poucos passos ao caso que a seção 5.4.2 resolve. *)
InitPartido ==
  \E a, b, c \in Nos :
    /\ a # b /\ b # c /\ a # c
    /\ termo = [n \in Nos |-> IF n = a THEN 1 ELSE 2]
    /\ votou = [n \in Nos |-> IF n = a THEN a ELSE c]
    /\ papel = [n \in Nos |-> "seguidor"]
    /\ log = [n \in Nos |-> IF n = a THEN <<1>> ELSE IF n = c THEN <<2>> ELSE <<>>]
    /\ commit = [n \in Nos |-> 0]
    /\ votos = [n \in Nos |-> {}]
    /\ casado = [n \in Nos |-> [m \in Nos |-> 0]]
    /\ Msgs = {}
    /\ confirmadas = {}

SpecPartido == InitPartido /\ [][Next]_vars

----------------------------------------------------------------------------
UmLiderPorTermo == \A a, b \in Nos : papel[a] = "lider" /\ papel[b] = "lider" /\ termo[a] = termo[b] => a = b

LogsIguais ==
  \A a, b \in Nos : \A i \in 1..Menor(Len(log[a]), Len(log[b])) : log[a][i] = log[b][i] => SubSeq(log[a], 1, i) = SubSeq(log[b], 1, i)

(* O que foi confirmado uma vez nunca vira outra coisa naquela posição. *)
NadaConfirmadoMuda == \A x, y \in confirmadas : x[1] = y[1] => x = y

LiderTemTudo == \A n \in Nos : papel[n] = "lider" /\ (\A m \in Nos : termo[m] <= termo[n]) => \A x \in confirmadas : Len(log[n]) >= x[1] /\ log[n][x[1]] = x[2]

Simetria == Permutations(Nos)
============================================================================
