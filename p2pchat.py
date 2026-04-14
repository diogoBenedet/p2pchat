import socket
import threading
import json
from datetime import datetime

# --- CORES BÁSICAS (Apenas estética no terminal) ---
VERDE = "\033[92m"
AMARELO = "\033[93m"
RESET = "\033[0m"

# ==============================================================================
# 1. CONFIGURAÇÕES INICIAIS
# ==============================================================================

# Identificação do nó (quem está executando este programa)
MEU_NOME = input("Digite o nome deste nó (Ex: Alice): ")

# 0.0.0.0 permite receber mensagens de qualquer IP
MEU_IP = '0.0.0.0'

# Porta onde o nó vai escutar mensagens UDP
MINHA_PORTA = int(input("Digite a porta deste nó (Ex: 5000): "))

# Lista de nós conhecidos na rede (simula uma rede P2P simples)
contatos = {
    "1": {"nome": "Nó A", "ip": "127.0.0.1", "porta": 5000},
    "2": {"nome": "Nó B", "ip": "127.0.0.1", "porta": 5001},
    "3": {"nome": "Nó C", "ip": "127.0.0.1", "porta": 5002}
}

# Armazena mensagens recebidas (necessário para encaminhamento)
historico = []

# ==============================================================================
# 2. FUNÇÃO DE ESCUTA (THREAD)
# ==============================================================================

def receber_mensagens(meu_socket):
    # Loop infinito para escutar mensagens continuamente
    while True:
        try:
            # Recebe dados do socket UDP
            dados_em_bytes, endereco_origem = meu_socket.recvfrom(1024)

            # Desserializa: bytes -> string -> dicionário
            mensagem = json.loads(dados_em_bytes.decode('utf-8'))

            # Salva no histórico para possível encaminhamento
            historico.append(mensagem)

            print("\n" + "-" * 50)

            # Diferencia visualmente mensagens diretas e encaminhadas
            if mensagem['status_encaminhamento']:
                print(f"{AMARELO}🔄 PACOTE ENCAMINHADO RECEBIDO{RESET}")
            else:
                print(f"{VERDE}💬 PACOTE DIRETO RECEBIDO{RESET}")

            # Remove milissegundos do timestamp (melhor visualização)
            data_limpa = mensagem['data_hora'][:19]

            # Exibe estrutura completa da mensagem (requisito do trabalho)
            print(f"🕒 Data/Hora: {data_limpa}")
            print(f"📤 Remetente: {mensagem['remetente']['nome']} ({mensagem['remetente']['ip']}:{mensagem['remetente']['porta']})")
            print(f"📥 Destino Final: {mensagem['destinatario']['nome']} ({mensagem['destinatario']['ip']}:{mensagem['destinatario']['porta']})")
            print(f"📝 Conteúdo: '{mensagem['conteudo']}'")

            print("-" * 50)

            # Mantém o fluxo do terminal amigável
            print("\nComando (1, 2, 3 ou E): ", end="")

        except ConnectionResetError:
            # Erro comum no Windows quando destino não está ativo
            pass
        except Exception as e:
            print(f"\nErro no recebimento: {e}")
            break

# ==============================================================================
# 3. FUNÇÃO DE ENVIO
# ==============================================================================

def enviar_mensagem(meu_socket, id_destino, texto, foi_encaminhada=False):
    destino = contatos[id_destino]

    # Estrutura do pacote (protocolo da aplicação)
    pacote = {
        "data_hora": str(datetime.now()),

        "remetente": {
            "nome": MEU_NOME,
            "ip": "127.0.0.1",
            "porta": MINHA_PORTA
        },

        "destinatario": {
            "nome": destino['nome'],
            "ip": destino['ip'],
            "porta": destino['porta']
        },

        "conteudo": texto,

        # Flag indica se a mensagem foi encaminhada ou original
        "status_encaminhamento": foi_encaminhada
    }

    # Serializa (dict -> JSON -> bytes) para envio via rede
    dados_em_bytes = json.dumps(pacote).encode('utf-8')

    # Envia o datagrama UDP para o destino
    meu_socket.sendto(dados_em_bytes, (destino['ip'], destino['porta']))

# ==============================================================================
# 4. FUNÇÃO PRINCIPAL (INTERFACE)
# ==============================================================================

def main():
    # Criação do socket UDP
    meu_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    # Associa o socket ao IP e porta definidos
    meu_socket.bind((MEU_IP, MINHA_PORTA))

    # Thread para escutar mensagens sem travar o programa
    thread_escuta = threading.Thread(target=receber_mensagens, args=(meu_socket,))
    thread_escuta.start()

    print(f"\n--- Nó {MEU_NOME} rodando na porta {MINHA_PORTA} ---")

    # Loop principal de interação com o usuário
    while True:
        print("\n[1] Nó A | [2] Nó B | [3] Nó C | [E] Encaminhar")
        opcao = input("Comando: ").upper()

        # Envio de mensagem direta
        if opcao in ["1", "2", "3"]:
            texto = input("Digite a mensagem: ")
            enviar_mensagem(meu_socket, opcao, texto)
            print(f"{VERDE}✓ Enviado com sucesso!{RESET}")

        # Encaminhamento da última mensagem recebida
        elif opcao == "E":
            if len(historico) > 0:
                ultima_msg = historico[-1]
                destino = input("Encaminhar para qual nó (1, 2 ou 3)? ")

                if destino in ["1", "2", "3"]:
                    # Mantém o contexto da mensagem original
                    novo_texto = f"Original de [{ultima_msg['remetente']['nome']}]: '{ultima_msg['conteudo']}'"

                    enviar_mensagem(meu_socket, destino, novo_texto, foi_encaminhada=True)
                    print(f"{VERDE}✓ Encaminhado com sucesso!{RESET}")
                else:
                    print("Opção inválida. Tente novamente.")
                
            else:
                print("Você ainda não recebeu nenhuma mensagem para encaminhar.")
        else:
            print("Opção inválida. Tente novamente.")

# Ponto de entrada do programa
if __name__ == "__main__":
    main()