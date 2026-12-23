# KV Raft

[![Testes](https://github.com/anac-borba/kv-raft/actions/workflows/testes.yml/badge.svg)](https://github.com/anac-borba/kv-raft/actions/workflows/testes.yml)
![Cobertura 90%](https://img.shields.io/badge/cobertura-90%25-2ea44f)
![Go](https://img.shields.io/badge/Go-00ADD8)

Como o projeto foi feito, passo a passo: [artigo no portfólio](https://anac-borba.github.io/artigos/kv-raft/).

*Read in English: [README.en.md](README.en.md)*

Banco de dados chave-valor distribuído, com o algoritmo de consenso **Raft** implementado do zero em Go. Os nós elegem um líder, replicam um log e continuam funcionando quando uma minoria cai ou fica isolada na rede, sem perder nenhuma escrita confirmada.

**[Abrir a demonstração](https://anac-borba.github.io/kv-raft/)**: o mesmo código Go, compilado para WebAssembly, roda um cluster de 5 nós no navegador. Dá para derrubar nós, dividir a rede e ver cada mensagem trafegando.

![Demonstração do KV Raft](docs/demo.gif)


## Arquitetura

```mermaid
flowchart LR
  cliente["Cliente<br/>HTTP ou demonstração"] -->|"put, del, get"| lider
  subgraph cluster["Cluster de 5 nós"]
    lider["Líder"] -->|"anexar entradas, batimentos,<br/>fotografia"| s1["Seguidor"]
    lider --> s2["Seguidor"]
    lider --> s3["Seguidor"]
    lider --> s4["Seguidor"]
  end
  lider --> loja["kv.Loja<br/>aplica o log confirmado"]
  lider --> disco["Armazém<br/>termo, voto, log e fotografia<br/>em gravação atômica"]
```

Cada nó tem a própria loja e o próprio armazém. Os nós conversam pela mesma interface de transporte: HTTP em `cmd/kvnode` ou a rede simulada de `sim`, usada nos testes e na demonstração.
## O que está implementado

- **Eleição de líder** com tempo de eleição aleatório e a regra de voto que só aceita candidatos com log atualizado (seção 5.4.1 do artigo).
- **Replicação de log** com recuo rápido em caso de conflito e confirmação por maioria, só para entradas do termo atual (seção 5.4.2), com a entrada no-op que todo líder grava ao assumir.
- **Persistência** do termo, do voto e do log com gravação atômica (arquivo temporário, `fsync` e renomeação), para que um nó volte de uma queda sem violar a segurança.
- **Leituras linearizáveis por ReadIndex**: o líder confirma com uma rodada de batimentos que ainda é líder e responde com o estado já aplicado, sem gravar a leitura no log.
- **Compactação do log com fotografias**: a cada tantas entradas, o estado vira uma fotografia e o log encolhe. Um nó que ficou para trás recebe a fotografia inteira.
- **Servidor HTTP** (`cmd/kvnode`): cada nó é um processo; escritas enviadas a um seguidor são redirecionadas ao líder.

## Testes

Os testes de [`sim/`](sim) montam clusters com rede simulada, atraso aleatório, quedas e partições, e verificam as garantias do Raft:

| Teste | Garantia |
| --- | --- |
| `TestUmLiderPorTermo` | Nunca existem dois líderes no mesmo termo |
| `TestReplicaEmTodos` | Toda escrita confirmada chega a todos os nós |
| `TestQuedaDoLider` | Um novo líder assume e nada confirmado se perde; o nó que volta recebe o que perdeu |
| `TestParticaoMinoria` | Uma minoria isolada não confirma nada e descarta o que não foi confirmado ao voltar |
| `TestLogsIguais` | Todos os logs são idênticos até o índice confirmado, mesmo com quedas no meio |

O CI roda tudo três vezes com o detector de condições de corrida do Go (`-race`).

## Rodar

```bash
go test -race ./...

# cluster de 3 processos (o segredo impede que outra máquina da rede finja ser um nó)
export KVRAFT_SEGREDO=troque-isto
go run ./cmd/kvnode -id 1 -addr :8001 -pares 2=http://localhost:8002,3=http://localhost:8003
go run ./cmd/kvnode -id 2 -addr :8002 -pares 1=http://localhost:8001,3=http://localhost:8003
go run ./cmd/kvnode -id 3 -addr :8003 -pares 1=http://localhost:8001,2=http://localhost:8002

curl -L -X PUT -d "Kubrick" localhost:8001/kv/diretor
curl -L localhost:8002/kv/diretor
```

## Estrutura

- `raft/`: o algoritmo (eleição, replicação, persistência)
- `kv/`: a máquina de estados chave-valor
- `sim/`: cluster em memória com rede simulada, usado nos testes e na demonstração
- `cmd/kvnode/`: servidor HTTP de um nó
- `cmd/wasm/` e `web/`: demonstração no navegador

## Decisões técnicas

As principais escolhas do projeto, com as alternativas e as consequências, estão em [docs/decisoes](docs/decisoes/README.md).

## Licença

MIT
