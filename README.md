# Chat Distribuído e Serviço de Nomes — PP 1.3 

Aplicação distribuída de **chat em grupo** construída sobre o substrato de
*multipoint messaging*. Cada peer é uma instância da aplicação que participa do
mesmo grupo: mensagens digitadas em qualquer peer são propagadas a todos os
outros via *multicast* UDP.

A descoberta de peers é feita por um **Serviço de Nomes** simples (sem
hierarquia e sem replicação), que também acumula a função de **Serviço de
Diretório** — aceita consultas por atributo (`tipo = "peer"`) e devolve a lista
de peers e seus endereços. Ele **substitui o antigo GroupMngr** e elimina a
configuração estática de endereços: o **único endereço no arquivo de
configuração é o do próprio Serviço de Nomes**.

## Arquitetura

```
                    ┌──────────────────────────┐
                    │      nameService.py       │  HTTP :5680
                    │  Serviço de Nomes +       │
                    │  Diretório (bind/lookup/  │
                    │  unbind/register/discover)│
                    └────────────┬──────────────┘
            bind+register / discover / unbind (HTTP/JSON)
            ┌───────────────┼───────────────┐
      ┌─────┴─────┐   ┌─────┴─────┐   ┌─────┴─────┐
      │ chatPeer  │◀─▶│ chatPeer  │◀─▶│ chatPeer  │
      │  Alice    │UDP│   Bob     │UDP│  Carol    │
      └───────────┘   └───────────┘   └───────────┘
              (multicast manual: cada peer envia
               sendto() para a IP/porta de cada peer
               descoberto via discover("peer"))
```

- **nameService** roda em uma VM central (ex.: AWS EC2). Mantém os registros
  nome→endereço (e o tipo de cada nome) e atende as operações via HTTP/JSON.
- **chatPeer** é o cliente interativo. Fluxo de cada peer:
  - ao subir: `bind(peer_id, "ip:port")` → `register(peer_id, "peer")`
  - descoberta: `discover("peer")` para obter os demais peers
  - ao sair: `unbind(peer_id)`
- Cada peer tem 3 fluxos de execução:
  - *main thread*: lê do `stdin` e dispara mensagens.
  - *receiver thread*: escuta UDP e imprime mensagens recebidas.
  - *refresher thread*: a cada `PEER_LIST_REFRESH_SEC` segundos refaz
    `discover("peer")` para descobrir novos peers (permite entrada dinâmica).

`peer_id = "username@ip:port"` é o **nome** (único); o **endereço** registrado é
`"ip:port"`.

## Serviço de Nomes — interface (REST/JSON)

| Operação | Semântica | Endpoint REST |
|---|---|---|
| `bind(nome, endereço)` | cria/atualiza registro nome→endereço; retorna ok/erro | `PUT /names/{nome}` body `{"address":"ip:port"}` |
| `lookup(nome)` | retorna o endereço associado (ou erro se não existe) | `GET /names/{nome}` |
| `unbind(nome)` | remove o nome e o registro associado | `DELETE /names/{nome}` |
| `register(nome, tipo)` | associa um tipo a um nome já vinculado; erro se não existe | `PUT /names/{nome}/type` body `{"type":"peer"}` |
| `discover(tipo)` | lista `{nome, endereço}` de todos os processos do tipo | `GET /discover?type=peer` |

Respostas em JSON. Códigos HTTP usados: `200` (ok), `400` (entrada inválida),
`404` (nome inexistente em `lookup`/`register`).

**Decisões de design:**
- `bind` é idempotente (cria ou atualiza) — devolve `ok`; `erro` só em entrada
  inválida. Permite que um peer reinicie na mesma porta sem falhar.
- `register` exige que o nome já tenha sido vinculado por `bind` (`404` caso
  contrário), como pede a especificação.
- `discover` é a consulta por atributo (`type`), cobrindo o papel de Diretório.

### Mensagens entre peers (UDP, pickle)

```python
{
    'type':       'CHAT' | 'JOIN' | 'LEAVE',
    'peer_id':    'username@ip:port',
    'username':   str,
    'lamport':    int,    # relógio lógico de Lamport
    'wall_clock': float,  # time.time() do remetente, para exibição
    'text':       str     # vazio para JOIN/LEAVE
}
```

- **JOIN** é enviado uma vez pelo peer logo após o registro.
- **LEAVE** é enviado quando o usuário digita `/quit` (ou Ctrl+D / Ctrl+C).
- **CHAT** carrega o texto digitado pelo usuário.

### Relógio de Lamport

Cada peer mantém um contador `L`. Ao enviar uma mensagem: `L ← L + 1`. Ao
receber uma mensagem com lamport `L_r`: `L ← max(L, L_r) + 1`. O valor é
mostrado em cada linha do display, dando uma noção de ordem causal entre
mensagens mesmo com UDP fora de ordem.

## Pré-requisitos

- Python 3.8+
- Sem dependências externas (só a biblioteca padrão: `http.server`, `json`,
  `urllib`, `socket`, `pickle`, `threading`, `argparse`).

## Configuração

Edite [`constMP.py`](constMP.py). O **único endereço de processo** na
configuração é o do Serviço de Nomes:

```python
class Config:
    NAMESERVICE_ADDR      = '127.0.0.1'  # IP do Serviço de Nomes (AWS por padrão)
    NAMESERVICE_PORT      = 5680
    PEER_UDP_PORT         = 6789  # porta que o próprio peer escolhe para si
    PEER_LIST_REFRESH_SEC = 5     # intervalo do discover periódico
```

`PEER_UDP_PORT` não é o endereço de outro processo — é a porta que o próprio
peer escolhe e registra para si (auto-configuração). Em AWS, troque
`NAMESERVICE_ADDR` para o IP público da VM do Serviço de Nomes.

## Como rodar — local (mesma máquina)

**Terminal 1 — Serviço de Nomes:**
```bash
python3 nameService.py
```

**Terminal 2 — peer "Alice":**
```bash
python3 chatPeer.py --name Alice --port 6789
```

**Terminal 3 — peer "Bob":**
```bash
python3 chatPeer.py --name Bob --port 6790
```

Como ambos rodam na mesma máquina, cada peer usa uma porta UDP distinta
(`--port`). Em cada terminal de peer aparecerá o prompt `Alice> ` / `Bob> `;
digite mensagens e veja-as aparecer no outro terminal.

Adicione um terceiro peer quando quiser:
```bash
python3 chatPeer.py --name Carol --port 6791
```
Os peers já em execução descobrem o Carol no próximo `discover` (≤ 5 s) e o
JOIN dele é exibido por todos.

### Inspecionar o Serviço de Nomes via `curl`

```bash
curl -X PUT localhost:5680/names/alice@127.0.0.1:6789 -d '{"address":"127.0.0.1:6789"}'
curl localhost:5680/names/alice@127.0.0.1:6789               # lookup
curl -X PUT localhost:5680/names/alice@127.0.0.1:6789/type -d '{"type":"peer"}'
curl "localhost:5680/discover?type=peer"                     # discover
curl -X DELETE localhost:5680/names/alice@127.0.0.1:6789     # unbind
```

## Como rodar — AWS (uma VM por peer)

1. Suba uma VM para o Serviço de Nomes e anote o IP público.
2. Em `constMP.py`, ajuste `NAMESERVICE_ADDR` para esse IP.
3. Libere no Security Group: TCP 5680 (Serviço de Nomes) e UDP 6789 (peers).
4. Na VM do Serviço de Nomes:
   ```bash
   python3 nameService.py
   ```
5. Em cada VM de peer (com o `constMP.py` atualizado):
   ```bash
   python3 chatPeer.py --name <SeuNome>
   ```
   Como cada peer está em uma VM distinta, o default `--port 6789` está OK.
   O peer detecta o IP público automaticamente via `api.ipify.org` (ou passe
   `--ip` para sobrescrever).

## Comandos do peer

| Comando | Efeito                                              |
|---------|-----------------------------------------------------|
| `/quit` | Envia LEAVE, faz `unbind` no Serviço de Nomes e encerra. |
| `/who`  | Lista os peers conhecidos atualmente.               |
| `/help` | Mostra esta lista.                                  |
| qualquer outro texto | Envia como mensagem CHAT a todos os peers. |

## Limitações conhecidas

- **UDP sem confirmação:** mensagens podem ser perdidas em redes com
  congestionamento. Para a finalidade da disciplina (demonstrar comunicação
  multipoint), isso é aceitável.
- **Sem ordem total garantida:** o Lamport indica ordem causal, mas dois peers
  podem renderizar mensagens concorrentes em ordens diferentes.
- **Serviço de Nomes sem replicação:** é um ponto único de falha (intencional —
  a tarefa pede um serviço simples, sem replicação).
- **Janela de descoberta:** quando um peer entra, os outros só o "veem" no
  próximo `discover` (`PEER_LIST_REFRESH_SEC`).

## Estrutura

```
constMP.py     Configuração (Config class) — só o endereço do Serviço de Nomes
nameService.py Serviço de Nomes + Diretório (HTTP/JSON)
nameClient.py  Cliente REST do Serviço de Nomes (usado pelo chatPeer)
chatPeer.py    Peer interativo (UDP + stdin)
README.md      Este documento
```

## Atividade — referência

> Partindo do resultado da tarefa em grupo anterior, implemente um Serviço de
> Nomes simples (sem hierarquia e sem replicação) e utilize-o para substituir a
> necessidade de configuração estática dos endereços (IP e porta) dos processos
> do sistema. O único endereço permitido no arquivo de configuração deve ser o
> do próprio Serviço de Nomes. O serviço acumula a função de um Serviço de
> Diretório, aceitando consultas baseadas em atributos (tipo = "peer").
>
> Operações: `bind(nome, endereço)`, `lookup(nome)`, `unbind(nome)`,
> `register(nome, tipo)`, `discover(tipo)`.
