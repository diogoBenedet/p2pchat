# Explicação Detalhada do Código (Bloco a Bloco)

Este documento analisa o código refatorado do `p2pchat.py`, explicando a função de cada bloco lógico.

---

### 1. Importações e Configurações Globais
```python
import socket, threading, json, sys, random, heapq
from datetime import datetime

C = {"V": "\033[92m", "A": "\033[93m", "R": "\033[91m", "CI": "\033[96m", "RE": "\033[0m"}
TIMEOUT, PROB, MAX_PAYLOAD, MAX_TRY = 3, 0.1, 100, 10
```
**Explicação:**
- Importa as bibliotecas necessárias para rede (`socket`), concorrência (`threading`), dados (`json`), sistema (`sys`, `heapq`) e tempo.
- O dicionário `C` armazena códigos ANSI para cores no terminal (Verde, Amarelo, Vermelho, Ciano e Reset).
- Define constantes como o tempo de espera de confirmação (3s), a probabilidade de descarte (10%), o tamanho máximo da mensagem e o limite de retransmissões.

---

### 2. Carregamento de Configurações
```python
def load_cfg(f, is_enlace=False):
    res = [] if is_enlace else {}
    try:
        with open(f, "r") as file:
            for l in file:
                p = l.strip().split()
                if not p or l.startswith("#"): continue
                if is_enlace: res.append((p[0], p[1], int(p[2])))
                else: res[p[0]] = {"porta": int(p[1]), "ip": p[2]}
    except: pass
    return res
```
**Explicação:**
- Uma função única que lê tanto o arquivo de roteadores quanto o de enlaces.
- Se `is_enlace` for `True`, ela retorna uma lista de tuplas (origem, destino, custo).
- Caso contrário, retorna um dicionário mapeando IDs para endereços IP e portas.

---

### 3. Algoritmo de Dijkstra
```python
def dijkstra(nos, enlaces, src):
    dist, prev, g = {n: float('inf') for n in nos}, {n: None for n in nos}, {n: [] for n in nos}
    dist[src] = 0
    for o, d, c in enlaces:
        g[o].append((c, d)); g[d].append((c, o))
    h = [(0, src)]
    while h:
        d_u, u = heapq.heappop(h)
        if d_u > dist[u]: continue
        for w, v in g[u]:
            if dist[u] + w < dist[v]:
                dist[v] = dist[u] + w; prev[v] = u; heapq.heappush(h, (dist[v], v))
    return dist, prev
```
**Explicação:**
- Implementa o cálculo de caminho mínimo.
- Constrói um grafo de adjacência a partir dos enlaces.
- Usa um "min-heap" (`heapq`) para explorar sempre o caminho de menor custo acumulado até o momento, atualizando as distâncias dos vizinhos conforme necessário.

---

### 4. Reconstrução de Caminho e Tabela
```python
def get_path(prev, src, dst):
    path, curr = [], dst
    while curr: path.append(curr); curr = prev[curr]
    return path[::-1] if path and path[-1] == src else []

def build_table(me, nos, enlaces):
    d, p, t = dijkstra(nos, enlaces, me), {}, {}
    for dst in nos:
        if dst == me: continue
        pth = get_path(d[1], me, dst)
        if len(pth) >= 2: t[dst] = {"hop": pth[1], "path": pth, "cost": d[0][dst]}
    return t
```
**Explicação:**
- `get_path`: Reconstrói a lista de nós do caminho percorrendo o dicionário de predecessores de trás para frente.
- `build_table`: Para cada nó na rede, calcula a rota e armazena o "próximo salto" (Next Hop) e o custo total em uma tabela de fácil acesso.

---

### 5. Classe de Gerenciamento de Estado
```python
class State:
    def __init__(self):
        self.l, self.acks, self.seq, self.proc = threading.Lock(), {}, 0, {}
    def next_seq(self):
        with self.l: self.seq += 1; return self.seq
    def wait_ack(self, k):
        ev = threading.Event()
        with self.l: self.acks[k] = ev
        return ev
    def signal_ack(self, k):
        with self.l: 
            if k in self.acks: self.acks[k].set()
    def done_ack(self, k):
        with self.l: self.acks.pop(k, None)
    def is_new(self, k, addr):
        with self.l:
            if k in self.proc: return False
            self.proc[k] = addr; return True
```
**Explicação:**
- Gerencia o acesso compartilhado entre a thread de interface e a thread de rede.
- `next_seq`: Gera números de sequência únicos.
- `wait_ack`/`signal_ack`: Mecanismo para fazer o remetente "dormir" até que a confirmação (ACK) chegue.
- `is_new`: Verifica se um pacote já foi processado (deduplicação) para evitar processar a mesma mensagem duas vezes.

---

### 6. Envio Confiável (Stop-and-Wait)
```python
def send_rel(s, me, k, pkt, cfgs, hop, st, prev_addr=None):
    ev = st.wait_ack(k)
    ok = False
    for i in range(1, MAX_TRY + 1):
        print(f"  {C['CI']}[Roteador {me}] Tentativa {i}/{MAX_TRY}: Seq={k[1]} -> hop {hop}{C['RE']}")
        send_udp(s, cfgs[hop]["ip"], cfgs[hop]["porta"], pkt)
        if ev.wait(TIMEOUT): ok = True; break
        ev.clear()
    st.done_ack(k)
    if ok and prev_addr: send_udp(s, prev_addr[0], prev_addr[1], {"tipo": "ACK", "seq": k[1], "origem_msg": k[0]})
    return ok
```
**Explicação:**
- Implementa a lógica de retransmissão.
- Envia o pacote e aguarda pelo evento de ACK.
- Se o tempo esgotar, tenta novamente até o limite definido.
- Se for um encaminhamento (`prev_addr` presente), ele avisa ao nó anterior que a mensagem foi passada adiante com sucesso.

---

### 7. Thread Receptora
```python
def receiver(s, me, cfgs, st):
    while True:
        try:
            d, addr = s.recvfrom(4096)
            p = json.loads(d.decode('utf-8'))
            if p["tipo"] == "ACK": st.signal_ack((p["origem_msg"], p["seq"]))
            elif p["tipo"] == "MSG":
                # ... lógica de descarte, deduplicação e entrega/encaminhamento ...
```
**Explicação:**
- Roda em segundo plano escutando o socket.
- Trata dois tipos de pacotes:
    - **ACK**: Desbloqueia a thread de envio.
    - **MSG**: 
        1. Sorteia se o pacote será descartado (simulação de falha).
        2. Se for para o próprio nó, exibe a mensagem.
        3. Se for para outro nó, inicia uma nova thread para encaminhar a mensagem.

---

### 8. Interface e Ponto de Entrada
```python
def main():
    # ... inicialização de configurações e socket ...
    threading.Thread(target=receiver, args=(s, me, cfgs, st), daemon=True).start()
    try: ui(s, me, cfgs, t, st)
    except KeyboardInterrupt: pass
```
**Explicação:**
- O `main` carrega os arquivos, calcula a tabela de rotas inicial e abre o socket UDP.
- Dispara a thread `receiver` para que o nó possa receber mensagens enquanto o usuário interage com o menu `ui`.
