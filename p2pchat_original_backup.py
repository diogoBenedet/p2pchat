"""
Sistema de Mensageria P2P Confiavel com Roteamento por Dijkstra
Disciplina: Redes de Computadores

Uso: python p2pchat.py <ID_DO_ROTEADOR>
Exemplo: python p2pchat.py 1

Arquivos necessarios:
  roteador.config  - mapeamento ID -> Porta, IP
  enlaces.config   - topologia com custos (grafo nao-dirigido)

Protocolo de transporte: UDP puro (SOCK_DGRAM)
Protocolo de confiabilidade: Stop-and-Wait com ACK e timeout
"""

import socket
import threading
import json
import sys
import random
import heapq
from datetime import datetime

# =============================================================================
# CORES ANSI para terminal (apenas estetica, nao afeta a logica)
# =============================================================================
VERDE    = "\033[92m"
AMARELO  = "\033[93m"
VERMELHO = "\033[91m"
CIANO    = "\033[96m"
RESET    = "\033[0m"

# =============================================================================
# CONSTANTES DO PROTOCOLO
# =============================================================================

# Tempo de espera (segundos) por ACK antes de reenviar o pacote
TIMEOUT_ACK = 3

# Probabilidade de descarte aleatorio em cada roteador (requisito: 10%)
PROB_DESCARTE = 0.10

# Tamanho maximo da mensagem de texto (payload), em caracteres
MAX_PAYLOAD = 100

# Tamanho do buffer de recepcao UDP em bytes
BUFFER_SIZE = 4096

# Numero maximo de tentativas antes de desistir do envio
MAX_TENTATIVAS = 10


# =============================================================================
# SECAO 1 — LEITURA DOS ARQUIVOS DE CONFIGURACAO
# =============================================================================

def carregar_roteadores(arquivo="roteador.config"):
    """
    Le o arquivo roteador.config e monta o dicionario de enderecos.

    Formato de cada linha: ID PORTA IP
    Exemplo: 1 25001 127.0.0.1

    Retorna:
        dict { id_str: {"porta": int, "ip": str} }
    """
    roteadores = {}
    with open(arquivo, "r") as f:
        for linha in f:
            linha = linha.strip()
            # Ignora linhas vazias e comentarios
            if not linha or linha.startswith("#"):
                continue
            partes = linha.split()
            rid, porta, ip = partes[0], int(partes[1]), partes[2]
            roteadores[rid] = {"porta": porta, "ip": ip}
    return roteadores


def carregar_enlaces(arquivo="enlaces.config"):
    """
    Le o arquivo enlaces.config e retorna a lista de arestas do grafo.

    Formato de cada linha: ID_ORIGEM ID_DESTINO CUSTO
    O grafo e tratado como nao-dirigido: cada enlace vale nos dois sentidos.

    Retorna:
        list of (origem_str, destino_str, custo_int)
    """
    enlaces = []
    with open(arquivo, "r") as f:
        for linha in f:
            linha = linha.strip()
            if not linha or linha.startswith("#"):
                continue
            partes = linha.split()
            origem, destino, custo = partes[0], partes[1], int(partes[2])
            enlaces.append((origem, destino, custo))
    return enlaces


# =============================================================================
# SECAO 2 — ALGORITMO DE DIJKSTRA E TABELA DE ENCAMINHAMENTO
# =============================================================================

def dijkstra(nos, enlaces, origem):
    """
    Algoritmo de Dijkstra para caminho de custo minimo.

    Explora nos em ordem crescente de custo acumulado usando um min-heap.
    Para cada no visitado, "relaxa" (atualiza) as arestas dos vizinhos:
    se o custo de chegar ao vizinho pelo no atual for menor do que o
    melhor custo conhecido, atualiza.

    Parametros:
        nos    : lista com todos os IDs de nos da rede
        enlaces: lista de tuplas (origem, destino, custo)
        origem : ID do no de partida

    Retorna:
        dist : { no: custo_minimo_desde_origem }
        prev : { no: no_anterior_no_caminho_otimo }
    """
    # Distancias iniciais: infinito para todos, 0 para a origem
    dist = {no: float('inf') for no in nos}
    dist[origem] = 0
    prev = {no: None for no in nos}

    # Monta lista de adjacencia a partir da lista de arestas
    grafo = {no: [] for no in nos}
    for (o, d, c) in enlaces:
        grafo[o].append((c, d))
        grafo[d].append((c, o))  # Bidirecional: adiciona o sentido inverso

    # Fila de prioridade (min-heap): elemento = (custo_acumulado, id_no)
    heap = [(0, origem)]

    while heap:
        custo_atual, u = heapq.heappop(heap)

        # Se ja encontramos um caminho melhor para u, descarta esta entrada
        if custo_atual > dist[u]:
            continue

        # Relaxamento das arestas do no u
        for (peso, v) in grafo[u]:
            nova_dist = dist[u] + peso
            if nova_dist < dist[v]:
                dist[v] = nova_dist
                prev[v] = u
                heapq.heappush(heap, (nova_dist, v))

    return dist, prev


def reconstruir_caminho(prev, origem, destino):
    """
    Reconstroi o caminho completo de 'origem' a 'destino' a partir
    do dicionario 'prev' gerado pelo Dijkstra.

    Percorre de tras pra frente (destino -> origem via prev) e inverte.

    Retorna:
        list [origem, ..., destino]  ou  [] se nao ha caminho
    """
    caminho = []
    atual = destino
    while atual is not None:
        caminho.append(atual)
        atual = prev[atual]
    caminho.reverse()

    # Verifica se o caminho realmente parte da origem esperada
    if caminho and caminho[0] == origem:
        return caminho
    return []


def construir_tabela_encaminhamento(meu_id, nos, enlaces):
    """
    Constroi a tabela de encaminhamento local usando Dijkstra.

    Para cada destino possivel determina:
      - proximo_hop : primeiro salto apos o no local
      - caminho     : rota completa [meu_id, ..., destino]
      - custo       : custo total acumulado

    Esta tabela e usada para decidir para onde enviar cada pacote.

    Retorna:
        dict { destino: {"proximo_hop": str, "caminho": list, "custo": int} }
    """
    dist, prev = dijkstra(nos, enlaces, meu_id)
    tabela = {}

    for destino in nos:
        if destino == meu_id:
            continue  # Nao criamos rota para nos mesmos

        caminho = reconstruir_caminho(prev, meu_id, destino)
        if len(caminho) >= 2:
            tabela[destino] = {
                "proximo_hop": caminho[1],  # Primeiro no apos mim no caminho
                "caminho"    : caminho,
                "custo"      : dist[destino]
            }

    return tabela


# =============================================================================
# SECAO 3 — REGISTRO DE LOG
# =============================================================================

def registrar_log(meu_id, categoria, seq, origem, destino, conteudo, extra=""):
    """
    Grava um evento no arquivo de log local do roteador.

    Categorias possiveis:
        ENVIADA     — mensagem originada neste no
        ENCAMINHADA — mensagem em transito que passou por este no
        RECEBIDA    — mensagem cujo destino final e este no
        DESCARTADA  — pacote eliminado pelo mecanismo de 10%

    Cada roteador mantem seu proprio arquivo: roteador_<ID>.log
    """
    arquivo_log = f"roteador_{meu_id}.log"
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    linha = (
        f"[{ts}] [{categoria}] "
        f"Seq={seq} Origem={origem} Destino={destino} "
        f"Msg='{conteudo[:MAX_PAYLOAD]}' {extra}\n"
    )
    with open(arquivo_log, "a", encoding="utf-8") as f:
        f.write(linha)


# =============================================================================
# SECAO 4 — ESTADO DO NO (compartilhado entre threads, thread-safe)
# =============================================================================

class EstadoNo:
    """
    Centraliza o estado mutavel do roteador, compartilhado entre a
    thread receptora e a thread principal.

    Usa threading.Lock para acesso exclusivo e threading.Event para
    sincronizacao do mecanismo stop-and-wait (aguardar ACK).
    """

    def __init__(self):
        self._lock = threading.Lock()

        # Mapeia chave (id_origem, seq) -> threading.Event
        # Usado para bloquear o remetente ate o ACK chegar
        self._ack_eventos = {}

        # Contador de sequencia local (incrementado a cada mensagem enviada)
        self._seq = 0

        # Conjunto de pacotes ja processados: { (id_origem, seq): addr_anterior }
        # Necessario para deduplicacao: se o ACK se perder e o hop anterior
        # reenviar, nao devemos reprocessar o pacote (apenas re-ACK)
        self._processados = {}

    def proximo_seq(self):
        """Retorna o proximo numero de sequencia de forma atomica."""
        with self._lock:
            self._seq += 1
            return self._seq

    def aguardar_ack(self, chave):
        """
        Cria e registra um Event para a chave (id_origem, seq).
        O remetente chama wait() neste Event e fica bloqueado ate
        a thread receptora chamar sinalizar_ack().
        """
        evento = threading.Event()
        with self._lock:
            self._ack_eventos[chave] = evento
        return evento

    def sinalizar_ack(self, chave):
        """
        Chamado pela thread receptora ao receber um pacote ACK.
        Acorda o remetente que estava em wait().
        """
        with self._lock:
            if chave in self._ack_eventos:
                self._ack_eventos[chave].set()

    def limpar_ack(self, chave):
        """Remove o Event apos o uso para nao vazar memoria."""
        with self._lock:
            self._ack_eventos.pop(chave, None)

    def marcar_processado(self, chave, addr_anterior):
        """
        Tenta marcar (id_origem, seq) como processado.

        Retorna True se era novo (processar normalmente).
        Retorna False se ja foi processado antes (e duplicata).
        """
        with self._lock:
            if chave in self._processados:
                return False  # Duplicata
            self._processados[chave] = addr_anterior
            return True  # Novo, pode processar


# =============================================================================
# SECAO 5 — ENVIO COM STOP-AND-WAIT (confiabilidade sobre UDP)
# =============================================================================

def enviar_udp(sock, ip, porta, pacote_dict):
    """Serializa o dicionario para JSON e envia via UDP."""
    dados = json.dumps(pacote_dict).encode('utf-8')
    sock.sendto(dados, (ip, porta))


def enviar_com_confiabilidade(sock, meu_id, chave, pacote,
                               roteadores, proximo_hop, estado,
                               addr_anterior=None):
    """
    Implementa o protocolo Stop-and-Wait sobre UDP.

    Funcionamento:
    1. Envia o pacote para o proximo_hop via UDP
    2. Aguarda ACK por TIMEOUT_ACK segundos (bloqueando no Event)
    3. Se nao receber ACK (timeout), retransmite
    4. Repete ate MAX_TENTATIVAS ou ate receber o ACK

    O descarte de 10% e simulado no RECEPTOR: da perspectiva do
    remetente, o pacote simplesmente "sumiu" (timeout sem resposta).

    Se addr_anterior nao e None, significa que somos um roteador
    intermediario: apos confirmar o forward, enviamos ACK para tras.

    Parametros:
        chave        : (id_origem, seq) — identificador unico do pacote
        addr_anterior: (ip, porta) de quem nos enviou o pacote, ou None
    """
    ip_hop    = roteadores[proximo_hop]["ip"]
    porta_hop = roteadores[proximo_hop]["porta"]

    # Registra o Event antes de enviar, para nao perder ACKs que
    # cheguem muito rapido (race condition)
    evento = estado.aguardar_ack(chave)
    sucesso = False

    for tentativa in range(1, MAX_TENTATIVAS + 1):
        print(f"  {CIANO}[Roteador {meu_id}] "
              f"Tentativa {tentativa}/{MAX_TENTATIVAS}: "
              f"Seq={chave[1]} -> hop {proximo_hop}{RESET}")

        # Envia o pacote UDP (sem garantia de entrega — responsabilidade do ACK)
        enviar_udp(sock, ip_hop, porta_hop, pacote)

        # Bloqueia ate TIMEOUT_ACK segundos aguardando o ACK
        recebeu = evento.wait(timeout=TIMEOUT_ACK)

        if recebeu:
            # ACK chegou dentro do prazo
            print(f"  {VERDE}[Roteador {meu_id}] "
                  f"ACK confirmado para Seq={chave[1]}{RESET}")
            sucesso = True
            break
        else:
            # Timeout: o pacote foi descartado ou o ACK se perdeu
            print(f"  {AMARELO}[Roteador {meu_id}] "
                  f"Timeout! Reenviando Seq={chave[1]}...{RESET}")
            # Reseta o Event para a proxima tentativa
            evento.clear()

    # Remove o Event do estado (limpeza de memoria)
    estado.limpar_ack(chave)

    # Se forwarding confirmado E ha hop anterior aguardando ACK, envia
    if sucesso and addr_anterior is not None:
        ack = {
            "tipo"      : "ACK",
            "seq"       : chave[1],
            "origem_msg": chave[0]  # Identifica de qual mensagem original e este ACK
        }
        enviar_udp(sock, addr_anterior[0], addr_anterior[1], ack)

    if not sucesso:
        print(f"  {VERMELHO}[Roteador {meu_id}] "
              f"FALHA DEFINITIVA: Seq={chave[1]} apos {MAX_TENTATIVAS} tentativas{RESET}")

    return sucesso


# =============================================================================
# SECAO 6 — THREAD RECEPTORA
# =============================================================================

def receber_mensagens(sock, meu_id, roteadores, estado):
    """
    Thread permanente de recepcao de pacotes UDP.

    Trata dois tipos de pacote:

    "ACK":
        Confirmacao de entrega enviada pelo proximo hop.
        Apenas sinaliza o Event correspondente para desbloquear
        a funcao enviar_com_confiabilidade() que esta em wait().

    "MSG":
        Mensagem de dados propriamente dita.
        Fluxo de processamento:
        1. Simulacao de descarte aleatorio (10%)
           -> Se descartado: nao envia ACK (forca retransmissao)
        2. Deduplicacao: verifica se ja processamos este (origem, seq)
           -> Se duplicata: reenviar ACK (o original pode ter se perdido)
        3. Se sou o destino final: entrega e envia ACK para o hop anterior
        4. Se sou intermediario: envia ACK para o hop anterior e
           em paralelo encaminha para o proximo hop (stop-and-wait)

    Estrutura do campo idx_salto no pacote MSG:
        Indica o indice do no ATUAL no array caminho[].
        - Origem envia com idx_salto=1 (primeiro receptor)
        - Cada receptor encaminha com idx_salto incrementado
        Exemplo: caminho=["1","2","3","4"], origem="1", destino="4"
          R1 envia idx=1 -> R2 recebe (caminho[1]=R2), encaminha idx=2
          R2 envia idx=2 -> R3 recebe (caminho[2]=R3), encaminha idx=3
          R3 envia idx=3 -> R4 recebe (caminho[3]=R4), destino final
    """
    while True:
        try:
            dados, addr_origem = sock.recvfrom(BUFFER_SIZE)
            pacote = json.loads(dados.decode('utf-8'))
            tipo = pacote.get("tipo")

            # ------------------------------------------------------------------
            # Tratamento de ACK: apenas sinaliza quem esta aguardando
            # ------------------------------------------------------------------
            if tipo == "ACK":
                # A chave (origem_msg, seq) identifica univocamente o pacote
                chave = (pacote["origem_msg"], pacote["seq"])
                estado.sinalizar_ack(chave)
                continue  # Volta a escutar imediatamente

            # ------------------------------------------------------------------
            # Tratamento de MSG (mensagem de dados)
            # ------------------------------------------------------------------
            if tipo == "MSG":
                seq         = pacote["seq"]
                origem_msg  = pacote["origem"]
                destino_msg = pacote["destino"]
                caminho     = pacote["caminho"]   # Rota completa calculada na origem
                idx_salto   = pacote["idx_salto"] # Meu indice no caminho
                conteudo    = pacote["conteudo"]
                chave       = (origem_msg, seq)

                # --------------------------------------------------------------
                # PASSO 1: Simulacao de descarte aleatorio (requisito 10%)
                # Acontece ANTES de qualquer processamento.
                # Nao enviamos ACK -> hop anterior ira timeout e reenviar.
                # --------------------------------------------------------------
                if random.random() < PROB_DESCARTE:
                    print(f"\n{VERMELHO}*** DESCARTE *** "
                          f"[Roteador {meu_id}] Seq={seq} de {origem_msg} "
                          f"descartado aleatoriamente!{RESET}")
                    registrar_log(meu_id, "DESCARTADA", seq,
                                  origem_msg, destino_msg, conteudo)
                    continue  # Sem ACK = forca retransmissao pelo hop anterior

                # --------------------------------------------------------------
                # PASSO 2: Deduplicacao
                # Se o ACK que enviamos antes se perdeu, o hop anterior
                # retransmitiu. Nao devemos reprocessar; apenas re-ACK.
                # --------------------------------------------------------------
                if not estado.marcar_processado(chave, addr_origem):
                    # Pacote duplicado: so reenvia o ACK
                    ack = {"tipo": "ACK", "seq": seq, "origem_msg": origem_msg}
                    enviar_udp(sock, addr_origem[0], addr_origem[1], ack)
                    continue

                # --------------------------------------------------------------
                # PASSO 3a: Sou o destino final?
                # --------------------------------------------------------------
                if destino_msg == meu_id:
                    print(f"\n{VERDE}{'='*55}")
                    print(f"Roteador {meu_id} — MENSAGEM RECEBIDA")
                    print(f"  Seq      : {seq}")
                    print(f"  Origem   : {origem_msg}")
                    print(f"  Caminho  : {' -> '.join(caminho)}")
                    print(f"  Conteudo : {conteudo}")
                    print(f"{'='*55}{RESET}")
                    registrar_log(meu_id, "RECEBIDA", seq,
                                  origem_msg, destino_msg, conteudo)

                    # Envia ACK diretamente para o hop que nos enviou o pacote
                    ack = {"tipo": "ACK", "seq": seq, "origem_msg": origem_msg}
                    enviar_udp(sock, addr_origem[0], addr_origem[1], ack)

                # --------------------------------------------------------------
                # PASSO 3b: Sou um roteador intermediario
                # --------------------------------------------------------------
                else:
                    # O proximo no no caminho
                    proximo_idx = idx_salto + 1
                    proximo_hop = caminho[proximo_idx]

                    # Requisito: imprimir status de encaminhamento
                    print(f"\n{AMARELO}Roteador {meu_id} encaminhando mensagem "
                          f"(Seq: {seq}) para o destino {destino_msg}{RESET}")
                    registrar_log(meu_id, "ENCAMINHADA", seq, origem_msg,
                                  destino_msg, conteudo,
                                  f"ProxHop={proximo_hop}")

                    # Atualiza o indice para o proximo receptor
                    pacote_fwd = dict(pacote)           # copia rasa do pacote
                    pacote_fwd["idx_salto"] = proximo_idx

                    # Encaminha em thread separada para nao travar o receptor.
                    # addr_origem e passado para que, apos confirmar o forward,
                    # o ACK seja enviado de volta para o hop anterior.
                    threading.Thread(
                        target=enviar_com_confiabilidade,
                        args=(sock, meu_id, chave, pacote_fwd,
                              roteadores, proximo_hop, estado, addr_origem),
                        daemon=True
                    ).start()

        except json.JSONDecodeError:
            # Pacote malformado ou corrompido: descarta silenciosamente
            pass
        except Exception as e:
            print(f"{VERMELHO}[Erro receptor Roteador {meu_id}]: {e}{RESET}")


# =============================================================================
# SECAO 7 — INTERFACE DO USUARIO
# =============================================================================

def imprimir_tabela(meu_id, tabela):
    """Exibe a tabela de encaminhamento calculada pelo Dijkstra."""
    print(f"\n{CIANO}{'='*62}")
    print(f"  Tabela de Encaminhamento — Roteador {meu_id}")
    print(f"{'='*62}")
    print(f"  {'Destino':<10} {'Proximo Hop':<13} {'Custo':<8} Caminho")
    print(f"  {'-'*57}")
    for dest, info in sorted(tabela.items()):
        caminho_str = " -> ".join(info["caminho"])
        print(f"  {dest:<10} {info['proximo_hop']:<13} "
              f"{info['custo']:<8} {caminho_str}")
    print(f"{'='*62}{RESET}")


def interface_usuario(sock, meu_id, roteadores, tabela, estado):
    """
    Loop principal de interacao com o usuario.

    Opcoes disponiveis:
      [M] Enviar mensagem — solicita destino e texto, monta o pacote
          com a rota calculada pelo Dijkstra e envia com stop-and-wait.
      [T] Ver tabela — exibe a tabela de encaminhamento.
      [S] Sair — encerra o programa.
    """
    print(f"\n{VERDE}[Roteador {meu_id}] "
          f"Iniciado na porta {roteadores[meu_id]['porta']}{RESET}")
    imprimir_tabela(meu_id, tabela)

    while True:
        print(f"\n{'─'*45}")
        print(f"  [M] Enviar mensagem")
        print(f"  [T] Ver tabela de encaminhamento")
        print(f"  [S] Sair")
        print(f"{'─'*45}")

        opcao = input("Opcao: ").strip().upper()

        if opcao == "T":
            imprimir_tabela(meu_id, tabela)

        elif opcao == "M":
            # Lista os destinos validos para o usuario escolher
            destinos = sorted(k for k in roteadores if k != meu_id)
            print(f"Destinos disponiveis: {', '.join(destinos)}")
            destino = input("ID do destino: ").strip()

            if destino not in roteadores:
                print(f"{VERMELHO}Erro: destino '{destino}' nao existe.{RESET}")
                continue
            if destino == meu_id:
                print(f"{VERMELHO}Erro: nao e possivel enviar para si mesmo.{RESET}")
                continue
            if destino not in tabela:
                print(f"{VERMELHO}Erro: sem rota para '{destino}'.{RESET}")
                continue

            conteudo = input(f"Mensagem (max {MAX_PAYLOAD} chars): ").strip()
            if len(conteudo) > MAX_PAYLOAD:
                print(f"{VERMELHO}Erro: mensagem muito longa "
                      f"({len(conteudo)} chars, limite {MAX_PAYLOAD}).{RESET}")
                continue

            # Obtem a rota calculada pelo Dijkstra para este destino
            seq       = estado.proximo_seq()
            caminho   = tabela[destino]["caminho"]
            prox_hop  = tabela[destino]["proximo_hop"]
            chave     = (meu_id, seq)

            # Monta o pacote de dados (MSG)
            # idx_salto=1 indica que o proximo receptor e caminho[1]
            # (a origem e caminho[0] = meu_id, ja enviou)
            pacote = {
                "tipo"     : "MSG",
                "seq"      : seq,
                "origem"   : meu_id,
                "destino"  : destino,
                "caminho"  : caminho,    # Rota completa para rastreabilidade
                "idx_salto": 1,          # Proximo receptor e caminho[1]
                "conteudo" : conteudo,
                "timestamp": str(datetime.now())
            }

            # Exibe e registra o inicio do envio
            print(f"\n{CIANO}Roteador {meu_id} encaminhando mensagem "
                  f"(Seq: {seq}) para o destino {destino}")
            print(f"Caminho calculado: {' -> '.join(caminho)}{RESET}")

            registrar_log(meu_id, "ENVIADA", seq, meu_id, destino, conteudo,
                          f"Caminho={'->'.join(caminho)}")

            # Envia com stop-and-wait; bloqueia ate confirmacao ou falha
            # addr_anterior=None pois somos a origem (nao ha hop atras)
            sucesso = enviar_com_confiabilidade(
                sock, meu_id, chave, pacote, roteadores, prox_hop, estado,
                addr_anterior=None
            )

            if sucesso:
                print(f"{VERDE}Mensagem entregue ao proximo hop ({prox_hop})!{RESET}")
            else:
                print(f"{VERMELHO}Falha no envio. Rede indisponivel.{RESET}")

        elif opcao == "S":
            print(f"[Roteador {meu_id}] Encerrando...")
            break
        else:
            print("Opcao invalida.")


# =============================================================================
# SECAO 8 — PONTO DE ENTRADA
# =============================================================================

def main():
    """
    Inicializa o roteador seguindo os passos do enunciado:

    1. Le o ID do roteador via argumento de linha de comando
    2. Carrega roteador.config (ID -> porta, IP)
    3. Carrega enlaces.config  (topologia com custos)
    4. Executa Dijkstra e constroi a tabela de encaminhamento
    5. Abre socket UDP e vincula na porta correspondente
    6. Inicia thread receptora (daemon) para escutar pacotes
    7. Entra no loop de interface com o usuario
    """
    if len(sys.argv) < 2:
        print("Uso: python p2pchat.py <ID_DO_ROTEADOR>")
        print("Exemplo: python p2pchat.py 1")
        sys.exit(1)

    meu_id = sys.argv[1]

    # Carrega as configuracoes dos arquivos
    try:
        roteadores = carregar_roteadores("roteador.config")
        enlaces    = carregar_enlaces("enlaces.config")
    except FileNotFoundError as e:
        print(f"Erro: arquivo de configuracao nao encontrado: {e}")
        sys.exit(1)

    if meu_id not in roteadores:
        print(f"Erro: ID '{meu_id}' nao encontrado em roteador.config")
        sys.exit(1)

    # Extrai a lista de todos os nos e calcula a tabela de encaminhamento
    nos    = list(roteadores.keys())
    tabela = construir_tabela_encaminhamento(meu_id, nos, enlaces)

    # Inicializa o estado compartilhado entre threads
    estado = EstadoNo()

    # Cria o socket UDP
    # AF_INET   = familia de enderecos IPv4
    # SOCK_DGRAM = UDP: sem conexao, sem garantia de entrega (implementamos nos)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    # 0.0.0.0 aceita pacotes de qualquer interface de rede local
    sock.bind(("0.0.0.0", roteadores[meu_id]["porta"]))

    # Inicia a thread receptora como daemon (encerra automaticamente com o processo)
    t_receptor = threading.Thread(
        target=receber_mensagens,
        args=(sock, meu_id, roteadores, estado),
        daemon=True
    )
    t_receptor.start()

    # Loop de interface com o usuario (bloqueia ate o usuario escolher Sair)
    try:
        interface_usuario(sock, meu_id, roteadores, tabela, estado)
    except KeyboardInterrupt:
        print(f"\n[Roteador {meu_id}] Interrompido (Ctrl+C).")
    finally:
        sock.close()


if __name__ == "__main__":
    main()
