import socket, threading, json, sys, random, heapq
from datetime import datetime

# Configurações e Cores
C = {"V": "\033[92m", "A": "\033[93m", "R": "\033[91m", "CI": "\033[96m", "RE": "\033[0m"}
TIMEOUT, PROB, MAX_PAYLOAD, MAX_TRY = 3, 0.1, 100, 10

# ============================================
# LEITURA DOS ARQUIVOS DE CONFIGURAÇÃO
# ============================================

def load_cfg(f, is_enlace=False):
    # """
    # Essa função lê arquivos de configuração.

    # Existem dois tipos:
    # 1) roteador.config -> define cada nó (ID, porta, IP)
    # 2) enlaces.config -> define conexões entre nós (origem, destino, custo)

    # Exemplo de roteador.config:
    # A 5000 127.0.0.1

    # Exemplo de enlaces.config:
    # A B 2
    # """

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

# ============================================
# ALGORITMO DE DIJKSTRA (CAMINHO MÍNIMO)
# ============================================

def dijkstra(nos, enlaces, src):
    # """
    # Esse algoritmo encontra o menor caminho entre um nó origem
    # e todos os outros nós da rede.

    # Ideia simples:
    # - Começa no nó origem
    # - Sempre escolhe o caminho mais barato conhecido
    # - Vai expandindo até encontrar todos os caminhos mínimos
    # """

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

# ============================================
# RECONSTRUÇÃO DO CAMINHO
# ============================================

def get_path(prev, src, dst):
    # """
    # Depois do Dijkstra, temos apenas os "pais".
    # Aqui reconstruímos o caminho completo.

    # Exemplo:
    # prev[B] = A
    # prev[C] = B

    # Caminho A → C:
    # A → B → C
    # """

    path, curr = [], dst
    while curr: path.append(curr); curr = prev[curr]
    return path[::-1] if path and path[-1] == src else []

# ============================================
# TABELA DE ROTEAMENTO
# ============================================

def build_table(me, nos, enlaces):
    # """
    # Cada roteador monta sua própria tabela.

    # Exemplo:
    # destino: C
    # caminho: A → B → C
    # próximo salto: B
    # custo: 5
    # """

    d, p, t = dijkstra(nos, enlaces, me), {}, {}
    for dst in nos:
        if dst == me: continue
        pth = get_path(d[1], me, dst)
        if len(pth) >= 2: t[dst] = {"hop": pth[1], "path": pth, "cost": d[0][dst]}
    return t

def log(me, cat, seq, src, dst, msg, extra=""):
    with open(f"roteador_{me}.log", "a", encoding="utf-8") as f:
        f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] [{cat}] Seq={seq} Orig={src} Dest={dst} Msg='{msg[:MAX_PAYLOAD]}' {extra}\n")

# ============================================
# CLASSE DE ESTADO (CONTROLE INTERNO)
# ============================================

class State:
    # """
    # Essa classe controla:

    # - números de sequência
    # - ACKs (confirmações)
    # - mensagens já processadas

    # Isso evita:
    # - duplicação de mensagens
    # - confusão entre ACKs
    # """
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

def send_udp(s, ip, p, d): s.sendto(json.dumps(d).encode('utf-8'), (ip, p))

# ============================================
# ENVIO CONFIÁVEL
# ============================================

def send_rel(s, me, k, pkt, cfgs, hop, st, prev_addr=None):
    # """
    # Simula TCP usando UDP:

    # - envia pacote
    # - espera ACK
    # - se não receber, reenvia

    # Isso garante confiabilidade
    # """

    ev = st.wait_ack(k)
    ok = False
    for i in range(1, MAX_TRY + 1):
        print(f"  {C['CI']}[Roteador {me}] Tentativa {i}/{MAX_TRY}: Seq={k[1]} -> hop {hop}{C['RE']}")
        send_udp(s, cfgs[hop]["ip"], cfgs[hop]["porta"], pkt)
        if ev.wait(TIMEOUT): ok = True; break
        print(f"  {C['A']}[Roteador {me}] Timeout! Reenviando Seq={k[1]}...{C['RE']}"); ev.clear()
    st.done_ack(k)
    if ok and prev_addr: send_udp(s, prev_addr[0], prev_addr[1], {"tipo": "ACK", "seq": k[1], "origem_msg": k[0]})
    if not ok: print(f"  {C['R']}[Roteador {me}] FALHA: Seq={k[1]} após {MAX_TRY} tentativas{C['RE']}")
    return ok

# ============================================
# RECEBIMENTO DE PACOTES
# ============================================

def receiver(s, me, cfgs, st):
    # """
    # Essa função fica rodando para sempre,
    # recebendo mensagens da rede.
    # """

    while True:
        try:
            d, addr = s.recvfrom(4096)
            p = json.loads(d.decode('utf-8'))
            if p["tipo"] == "ACK": st.signal_ack((p["origem_msg"], p["seq"]))
            elif p["tipo"] == "MSG":
                seq, src, dst, path, idx, msg = p["seq"], p["origem"], p["destino"], p["caminho"], p["idx_salto"], p["conteudo"]
                k = (src, seq)
                if random.random() < PROB:
                    print(f"  {C['R']}!!! PACOTE DESCARTADO (10%): Seq={seq} de {src}{C['RE']}")
                    log(me, "DESCARTADA", seq, src, dst, msg)
                    continue
                if not st.is_new(k, addr):
                    send_udp(s, addr[0], addr[1], {"tipo": "ACK", "seq": seq, "origem_msg": src})
                    continue
                if dst == me:
                    print(f"\n{C['V']}*** MENSAGEM RECEBIDA ***{C['RE']}\nDe: {src}\nMsg: {msg}\n{C['V']}************************{C['RE']}")
                    log(me, "RECEBIDA", seq, src, dst, msg)
                    send_udp(s, addr[0], addr[1], {"tipo": "ACK", "seq": seq, "origem_msg": src})
                else:
                    nxt = path[idx + 1]
                    print(f"\n{C['A']}Roteador {me} encaminhando (Seq: {seq}) para {dst}{C['RE']}")
                    log(me, "ENCAMINHADA", seq, src, dst, msg, f"ProxHop={nxt}")
                    p["idx_salto"] += 1
                    threading.Thread(target=send_rel, args=(s, me, k, p, cfgs, nxt, st, addr), daemon=True).start()
        except: pass

def show_t(me, t):
    print(f"\n{C['CI']}{'='*60}\nTabela de Encaminhamento - Roteador {me}\n{'='*60}\n{'Destino':<10} {'Próximo':<10} {'Custo':<8} Caminho\n{'-'*55}")
    for d, i in sorted(t.items()): print(f"{d:<10} {i['hop']:<10} {i['cost']:<8} {' -> '.join(i['path'])}")
    print(f"{'='*60}{C['RE']}")

# ============================================
# INTERFACE DO USUÁRIO
# ============================================

def ui(s, me, cfgs, t, st):
    # """
    # Permite ao usuário interagir:
    # - enviar mensagens
    # - ver tabela
    # """

    print(f"\n{C['V']}[Roteador {me}] Porta {cfgs[me]['porta']}{C['RE']}")
    show_t(me, t)
    while True:
        o = input("\n[M] Enviar | [T] Tabela | [S] Sair\nOpção: ").strip().upper()
        if o == "T": show_t(me, t)
        elif o == "S": break
        elif o == "M":
            dsts = sorted(k for k in cfgs if k != me)
            print(f"Destinos: {', '.join(dsts)}")
            d = input("ID: ").strip()
            if d not in t: print(f"{C['R']}Erro: Destino inválido ou sem rota.{C['RE']}"); continue
            msg = input(f"Msg (max {MAX_PAYLOAD}): ").strip()[:MAX_PAYLOAD]
            seq, path, hop = st.next_seq(), t[d]["path"], t[d]["hop"]
            pkt = {"tipo": "MSG", "seq": seq, "origem": me, "destino": d, "caminho": path, "idx_salto": 1, "conteudo": msg, "ts": str(datetime.now())}
            print(f"\n{C['CI']}Enviando (Seq: {seq}) para {d}\nRota: {' -> '.join(path)}{C['RE']}")
            log(me, "ENVIADA", seq, me, d, msg, f"Caminho={'->'.join(path)}")
            send_rel(s, me, (me, seq), pkt, cfgs, hop, st)

# ============================================
# MAIN (INÍCIO DO PROGRAMA)
# ============================================

def main():

    # """
    # Aqui tudo começa:

    # 1. Lê configurações
    # 2. Calcula rotas (Dijkstra)
    # 3. Abre socket
    # 4. Inicia thread de recepção
    # 5. Abre interface
    # """

    if len(sys.argv) < 2: print("Uso: python p2pchat.py <ID>"); sys.exit(1)
    me = sys.argv[1]
    cfgs, enl = load_cfg("roteador.config"), load_cfg("enlaces.config", True)
    if me not in cfgs: print(f"Erro: ID {me} não encontrado."); sys.exit(1)
    t = build_table(me, list(cfgs.keys()), enl)
    st = State()
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.bind(("0.0.0.0", cfgs[me]["porta"]))
    threading.Thread(target=receiver, args=(s, me, cfgs, st), daemon=True).start()
    try: ui(s, me, cfgs, t, st)
    except KeyboardInterrupt: pass
    finally: s.close()

if __name__ == "__main__": main()
