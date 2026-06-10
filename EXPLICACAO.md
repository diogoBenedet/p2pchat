# Explicação Completa — Sistema de Mensageria P2P Confiável

---

## Índice

1. [Visão Geral](#1-visão-geral)
2. [Arquivos do Projeto](#2-arquivos-do-projeto)
3. [Topologia da Rede](#3-topologia-da-rede)
4. [Seção 1 — Leitura das Configurações](#4-seção-1--leitura-das-configurações)
5. [Seção 2 — Algoritmo de Dijkstra](#5-seção-2--algoritmo-de-dijkstra)
6. [Seção 3 — Sistema de Log](#6-seção-3--sistema-de-log)
7. [Seção 4 — Estado do Nó (Thread-Safety)](#7-seção-4--estado-do-nó-thread-safety)
8. [Seção 5 — Stop-and-Wait sobre UDP](#8-seção-5--stop-and-wait-sobre-udp)
9. [Seção 6 — Thread Receptora](#9-seção-6--thread-receptora)
10. [Seção 7 — Interface do Usuário](#10-seção-7--interface-do-usuário)
11. [Fluxo Completo de uma Mensagem](#11-fluxo-completo-de-uma-mensagem)
12. [Simulação de Falhas e Confiabilidade](#12-simulação-de-falhas-e-confiabilidade)
13. [Estrutura dos Pacotes](#13-estrutura-dos-pacotes)
14. [Como Executar](#14-como-executar)

---

## 1. Visão Geral

O sistema implementa uma rede de roteadores P2P onde mensagens de texto trafegam
de um nó a outro seguindo o **caminho de menor custo** calculado pelo algoritmo de
Dijkstra. A transmissão é feita exclusivamente via **UDP**, e a confiabilidade de
entrega é garantida pela aplicação através do protocolo **Stop-and-Wait com ACK e
timeout** — ou seja, a confiabilidade é responsabilidade da aplicação, não do
sistema operacional.

```
[Usuário digita mensagem]
        |
        v
[Dijkstra calcula rota: 1 -> 2 -> 3 -> 4]
        |
        v
[Roteador 1] --UDP--> [Roteador 2] --UDP--> [Roteador 3] --UDP--> [Roteador 4]
              <--ACK--              <--ACK--              <--ACK--
```

Cada salto (hop) é independente: um roteador só encaminha para o próximo depois
de ter recebido confirmação do salto anterior.

---

## 2. Arquivos do Projeto

| Arquivo            | Papel                                                       |
|--------------------|-------------------------------------------------------------|
| `p2pchat.py`       | Código principal do roteador                                |
| `roteador.config`  | Mapeamento de ID para porta e IP de cada nó                 |
| `enlaces.config`   | Topologia da rede: pares de nós e custo do enlace           |
| `roteador_X.log`   | Log gerado em tempo de execução por cada roteador X         |

### roteador.config

```
1 25001 127.0.0.1
2 25002 127.0.0.1
...
```

Cada linha tem três campos: `ID`, `PORTA`, `IP`. O programa lê este arquivo para
saber em qual porta cada nó está ouvindo e para onde enviar os pacotes.

### enlaces.config

```
1 2 10
2 3 5
...
```

Cada linha representa um enlace bidirecional: `ID_ORIGEM ID_DESTINO CUSTO`. O
custo é um valor inteiro que representa o "peso" do enlace — pode representar
latência, distância física ou qualquer métrica de roteamento.

---

## 3. Topologia da Rede

```
        1
       / \
     10   20
     /     \
    2---5---3
     \     / \
     15   8   12
       \ /     \
        4---3---5
```

| Enlace | Custo |
|--------|-------|
| 1 – 2  | 10    |
| 1 – 3  | 20    |
| 2 – 3  | 5     |
| 2 – 4  | 15    |
| 3 – 4  | 8     |
| 3 – 5  | 12    |
| 4 – 5  | 3     |

### Tabela de encaminhamento do Roteador 1 (resultado do Dijkstra):

| Destino | Próx. Hop | Custo | Caminho completo  |
|---------|-----------|-------|-------------------|
| 2       | 2         | 10    | 1 -> 2            |
| 3       | 2         | 15    | 1 -> 2 -> 3       |
| 4       | 2         | 23    | 1 -> 2 -> 3 -> 4  |
| 5       | 2         | 26    | 1 -> 2 -> 3 -> 4 -> 5 |

O caminho de 1 para 3 **não** é o enlace direto 1-3 (custo 20), mas sim
1 -> 2 -> 3 (custo 10+5=15), porque é mais barato.

---

## 4. Seção 1 — Leitura das Configurações

### `carregar_roteadores(arquivo)`

Lê o arquivo `roteador.config` linha por linha. Para cada linha válida (não vazia
e não comentário), divide pelo espaço e extrai ID, porta e IP. Retorna um
dicionário:

```python
{
    "1": {"porta": 25001, "ip": "127.0.0.1"},
    "2": {"porta": 25002, "ip": "127.0.0.1"},
    ...
}
```

### `carregar_enlaces(arquivo)`

Lê o arquivo `enlaces.config` e retorna uma lista de tuplas:

```python
[("1", "2", 10), ("1", "3", 20), ("2", "3", 5), ...]
```

Estas tuplas representam as **arestas do grafo** que será explorado pelo Dijkstra.

---

## 5. Seção 2 — Algoritmo de Dijkstra

### Por que Dijkstra?

Dijkstra é o algoritmo padrão para encontrar o caminho de menor custo em grafos
com pesos positivos. Ele garante que a rota calculada é a **ótima** (de menor
custo total) entre dois nós.

### Como o Dijkstra funciona (passo a passo)

**Entrada:** lista de nós, lista de enlaces, nó de origem.

**Estrutura de dados principal:** min-heap (fila de prioridade).

```
1. Inicializa dist[origem] = 0, dist[todos os outros] = infinito
2. Coloca (0, origem) no heap
3. Enquanto o heap não estiver vazio:
   a. Retira o nó u com menor custo acumulado
   b. Se o custo retirado > dist[u]: era uma entrada desatualizada, ignora
   c. Para cada vizinho v de u:
      - nova_dist = dist[u] + peso(u, v)
      - Se nova_dist < dist[v]: atualiza dist[v] e prev[v] = u
      - Coloca (nova_dist, v) no heap
```

**Por que verificar `custo_atual > dist[u]`?**  
O heap pode ter múltiplas entradas para o mesmo nó (de atualizações anteriores).
Esta verificação descarta entradas obsoletas sem precisar remover do heap
(operação custosa).

### `reconstruir_caminho(prev, origem, destino)`

Após o Dijkstra, o dicionário `prev` contém, para cada nó, qual foi o nó
anterior no caminho ótimo. Para reconstruir o caminho de 1 até 4:

```
prev[4] = 3  ->  prev[3] = 2  ->  prev[2] = 1  ->  prev[1] = None
```

Percorremos de trás para frente: [4, 3, 2, 1], depois invertemos: [1, 2, 3, 4].

### `construir_tabela_encaminhamento(meu_id, nos, enlaces)`

Executa Dijkstra uma vez a partir do nó local e, para cada destino, armazena:
- `proximo_hop`: o segundo elemento do caminho (o primeiro salto a dar)
- `caminho`: a rota completa (para ser embutida no pacote)
- `custo`: custo total acumulado

Esta tabela é construída **uma única vez na inicialização** e permanece estática
durante toda a execução (topologia estática, conforme o enunciado).

---

## 6. Seção 3 — Sistema de Log

### `registrar_log(meu_id, categoria, seq, origem, destino, conteudo, extra)`

Cada roteador mantém um arquivo `roteador_<ID>.log`. Toda atividade de mensagens
é registrada cronologicamente com uma das quatro categorias:

| Categoria    | Quando é registrada                                      |
|--------------|----------------------------------------------------------|
| `ENVIADA`    | O nó originou a mensagem (usuário digitou e enviou)      |
| `ENCAMINHADA`| O nó recebeu e repassou para o próximo hop               |
| `RECEBIDA`   | O nó é o destino final da mensagem                       |
| `DESCARTADA` | O mecanismo de 10% de perda aleatória foi acionado       |

**Exemplo de linha no log:**
```
[2024-05-29 14:32:10] [ENCAMINHADA] Seq=3 Origem=1 Destino=4 Msg='ola mundo' ProxHop=3
```

O log é aberto em modo append (`"a"`) para não sobrescrever entradas anteriores.

---

## 7. Seção 4 — Estado do Nó (Thread-Safety)

O programa usa duas threads concorrentes:
- **Thread principal**: interface do usuário (envia mensagens)
- **Thread receptora**: escuta o socket UDP (recebe mensagens e ACKs)

Ambas as threads acessam dados compartilhados, o que exige sincronização para
evitar condições de corrida (*race conditions*).

### Classe `EstadoNo`

#### `_lock` (threading.Lock)
Garante que apenas uma thread por vez acessa as estruturas internas. Toda
modificação de `_ack_eventos`, `_seq` e `_processados` é feita dentro de
`with self._lock:`.

#### `_ack_eventos` (dict)
Mapeia `(id_origem, seq) -> threading.Event`. Um `threading.Event` é um objeto
de sincronização que permite que uma thread "durma" esperando que outra thread
"acorde" ela.

Fluxo:
```
Thread principal:        Thread receptora:
  evento = aguardar_ack(chave)
  enviar_udp(...)
  evento.wait(timeout=3)   -- dorme ate 3 segundos --
                                  ACK chega
                             sinalizar_ack(chave)  -- acorda a thread principal
  [continua]
```

#### `_seq` (int)
Contador de sequência global do nó, incrementado atomicamente pelo método
`proximo_seq()`. Identifica unicamente cada mensagem originada neste nó.

#### `_processados` (dict)
Mapeia `(id_origem, seq) -> addr_anterior`. Serve para **deduplicação**: se um
pacote que já processamos chegar novamente (porque nosso ACK anterior se perdeu
e o hop anterior retransmitiu), nós simplesmente reenviamos o ACK sem
reprocessar a mensagem. Isso evita entregas duplicadas.

---

## 8. Seção 5 — Stop-and-Wait sobre UDP

### Por que Stop-and-Wait?

O UDP não garante entrega. Um pacote pode se perder no meio do caminho (neste
projeto, simulamos isso com descarte aleatório de 10%). O Stop-and-Wait é o
mecanismo mais simples de confiabilidade:

> "Envio um pacote. Espero a confirmação. Se não vier, reenvio."

É chamado *Stop-and-Wait* porque apenas **um** pacote fica em trânsito por vez —
o remetente para (stop) e espera (wait) antes de enviar o próximo.

### `enviar_com_confiabilidade(...)`

```
Para tentativa de 1 até MAX_TENTATIVAS:
    1. Registra o Event para aguardar ACK
    2. Envia o pacote UDP para o próximo hop
    3. Aguarda event.wait(timeout=TIMEOUT_ACK)
       - Se recebeu ACK: sucesso, encerra o loop
       - Se timeout: limpa o event, tenta de novo
Se sucesso E tem hop anterior: envia ACK para trás
```

**Por que registrar o Event ANTES de enviar?**  
Se o ACK chegar muito rapidamente (antes de chamarmos `event.wait()`), a thread
receptora já terá chamado `event.set()`, e o `wait()` retornará imediatamente
`True`. Se registrássemos o Event após o envio, poderíamos perder esse ACK.

### Tempo de espera (TIMEOUT_ACK = 3 segundos)

Se em 3 segundos o ACK não chegou, assumimos que o pacote foi perdido e
retransmitimos. Este valor deve ser maior do que o tempo de ida e volta (RTT)
esperado na rede.

### Cadeia de ACKs (por salto)

```
R1 ----MSG----> R2 ----MSG----> R3 ----MSG----> R4
R1 <----ACK---- R2              R3              R4
                R2 <----ACK---- R3
                                R3 <----ACK---- R4
```

Cada hop confirma a entrega para o hop anterior. O ACK de R4 para R3 faz R3
enviar ACK para R2, e assim por diante. Isso garante que R1 saiba que R2 recebeu
o pacote, R2 saiba que R3 recebeu, e assim por diante.

**Importante:** o ACK de R2 para R1 só é enviado **após** R2 confirmar a entrega
para R3. Isso garante que a cadeia de responsabilidade funciona corretamente —
R1 só fica satisfeito quando o pacote avançou um passo a mais na rota.

---

## 9. Seção 6 — Thread Receptora

### `receber_mensagens(sock, meu_id, roteadores, estado)`

Esta thread roda em loop infinito, bloqueando em `sock.recvfrom(BUFFER_SIZE)`
até um pacote UDP chegar. Ao chegar, desserializa o JSON e age de acordo com
o campo `"tipo"`.

### Tratamento de ACK

```python
chave = (pacote["origem_msg"], pacote["seq"])
estado.sinalizar_ack(chave)
```

Simples: apenas acorda a thread que estava esperando por este ACK específico.

### Tratamento de MSG — Passo a Passo

#### Passo 1: Descarte Aleatório (10%)

```python
if random.random() < PROB_DESCARTE:
    # registra no log como DESCARTADA
    # NÃO envia ACK
    continue
```

`random.random()` retorna um float uniforme entre 0.0 e 1.0. Se cair abaixo de
0.10 (10% dos casos), o pacote é descartado silenciosamente. Sem ACK, o hop
anterior vai fazer timeout e retransmitir.

#### Passo 2: Deduplicação

```python
if not estado.marcar_processado(chave, addr_origem):
    # Duplicata: só reenvia o ACK
    enviar_udp(sock, addr_origem[0], addr_origem[1], ack)
    continue
```

Cenário que gera duplicatas: o roteador R2 recebe, processa e envia ACK para R1.
Mas o ACK se perde no caminho. R1 faz timeout e retransmite o mesmo pacote.
R2 recebe de novo. Sem deduplicação, R2 entregaria a mensagem duas vezes.

#### Passo 3a: Sou o destino final

```python
if destino_msg == meu_id:
    # exibe e registra a mensagem
    # envia ACK para addr_origem (hop anterior)
```

Compara o campo `"destino"` do pacote com o ID local. Se for igual, entrega.

#### Passo 3b: Sou um roteador intermediário

```python
else:
    proximo_idx = idx_salto + 1
    proximo_hop = caminho[proximo_idx]
    # exibe e registra como ENCAMINHADA
    pacote_fwd["idx_salto"] = proximo_idx
    threading.Thread(target=enviar_com_confiabilidade, ...).start()
```

O campo `idx_salto` no pacote indica qual é o índice do **receptor atual** dentro
do array `caminho`. Ao encaminhar, incrementamos esse índice para apontar para o
próximo receptor.

**Por que em uma thread separada?**  
Se fizéssemos o forward de forma bloqueante dentro da thread receptora, ela
ficaria parada esperando ACK e não conseguiria receber outros pacotes (como
retransmissões do hop anterior ou ACKs de outros fluxos). A thread separada
permite que o receptor continue funcionando enquanto o forward acontece em
paralelo.

### O campo `idx_salto` explicado

O array `caminho` contém a rota completa: `["1", "2", "3", "4"]`.

| Quem tem o pacote | `idx_salto` | `caminho[idx_salto]` |
|-------------------|-------------|----------------------|
| Roteador 1 (origem) | — | envia com idx=1      |
| Roteador 2 recebe   | 1 | caminho[1] = "2" = eu|
| Roteador 2 encaminha| 2 | caminho[2] = "3"     |
| Roteador 3 recebe   | 2 | caminho[2] = "3" = eu|
| Roteador 3 encaminha| 3 | caminho[3] = "4"     |
| Roteador 4 recebe   | 3 | caminho[3] = "4" = eu, destino! |

---

## 10. Seção 7 — Interface do Usuário

A função `interface_usuario` roda na thread principal em um loop simples de menu.

### Opção M (Enviar mensagem)

1. Pede o ID do destino e valida (existe? é acessível? não é eu mesmo?)
2. Pede o texto e valida (máximo 100 caracteres)
3. Gera número de sequência com `estado.proximo_seq()`
4. Monta o pacote com `tipo="MSG"`, seq, origem, destino, caminho completo e `idx_salto=1`
5. Registra no log como `ENVIADA`
6. Chama `enviar_com_confiabilidade(...)` — **bloqueia** até o primeiro hop confirmar

### Opção T (Ver tabela)

Exibe a tabela de encaminhamento calculada pelo Dijkstra na inicialização.

### Opção S (Sair)

Encerra o loop. O `finally:` no `main()` fecha o socket.

---

## 11. Fluxo Completo de uma Mensagem

**Exemplo:** Roteador 1 envia "ola" para Roteador 5.
**Caminho calculado pelo Dijkstra:** 1 -> 2 -> 3 -> 4 -> 5 (custo 26).

```
1. Usuário no Roteador 1 digita "ola" e escolhe destino "5".

2. Roteador 1 monta o pacote:
   {tipo:"MSG", seq:1, origem:"1", destino:"5",
    caminho:["1","2","3","4","5"], idx_salto:1, conteudo:"ola"}

3. Roteador 1 chama enviar_com_confiabilidade() para o hop "2".
   -> UDP: R1 envia pacote para porta 25002

4. Roteador 2 recebe o pacote:
   - random.random() >= 0.10 (não descartou)
   - Marca como processado
   - idx_salto=1, caminho[1]="2"=eu, destino="5"≠"2" → sou intermediário
   - Imprime: "Roteador 2 encaminhando mensagem (Seq: 1) para o destino 5"
   - Lança thread de forward para "3" (idx_salto=2)
   
5. Thread do Roteador 2 chama enviar_com_confiabilidade() para "3".
   -> UDP: R2 envia pacote para porta 25003

6. Roteador 3 recebe o pacote:
   - Suponha que random.random() < 0.10 → DESCARTE!
   - Imprime: "*** DESCARTE *** Roteador 3 Seq=1 descartado aleatoriamente!"
   - Registra no log como DESCARTADA
   - NÃO envia ACK

7. Roteador 2 aguarda 3 segundos... timeout!
   -> Imprime: "Timeout! Reenviando Seq=1..."
   -> UDP: R2 reenvia o mesmo pacote para R3

8. Roteador 3 recebe novamente:
   - random.random() >= 0.10 (desta vez não descartou)
   - Processa normalmente
   - Imprime: "Roteador 3 encaminhando mensagem (Seq: 1) para o destino 5"
   - Lança thread de forward para "4" (idx_salto=3)
   - Envia ACK para R2 após confirmar entrega ao R4

9. Roteador 4 recebe:
   - Imprime: "Roteador 4 encaminhando mensagem (Seq: 1) para o destino 5"
   - Lança thread de forward para "5" (idx_salto=4)
   - Envia ACK para R3 após confirmar entrega ao R5

10. Roteador 5 recebe:
    - idx_salto=4, caminho[4]="5"=eu, destino="5"=eu → destino final!
    - Imprime: "Roteador 5 — MENSAGEM RECEBIDA: 'ola'"
    - Envia ACK para R4
    - Registra no log como RECEBIDA

11. ACKs propagam de volta:
    R5 -> R4 (ACK): R4 desbloqueia e envia ACK para R3
    R4 -> R3 (ACK): R3 desbloqueia e envia ACK para R2
    R3 -> R2 (ACK): R2 desbloqueia e envia ACK para R1
    R2 -> R1 (ACK): R1 desbloqueia, imprime "Mensagem entregue!"
```

---

## 12. Simulação de Falhas e Confiabilidade

### Descarte Aleatório

A linha `if random.random() < PROB_DESCARTE:` é executada a cada pacote MSG
recebido por qualquer roteador. Com `PROB_DESCARTE = 0.10`:

- 10% dos pacotes são descartados silenciosamente
- O remetente do salto anterior percebe o descarte via timeout
- Retransmite o mesmo pacote (mesmo seq, mesmo conteúdo)
- O processo se repete até o pacote ser aceito ou MAX_TENTATIVAS ser atingido

**Por que o descarte acontece no RECEPTOR e não no remetente?**  
Porque simula a realidade da rede: os pacotes não "sabem" que vão se perder.
Do ponto de vista do remetente, o pacote "desapareceu" — ele não recebe ACK.

### Deduplicação

Sem deduplicação, o seguinte cenário causaria entrega dupla:

```
R1 -> R2: MSG (seq=1)       OK
R2 -> R1: ACK (seq=1)       PERDIDO
R1 aguarda 3s... timeout
R1 -> R2: MSG (seq=1)       OK (retransmissão)
                             SEM deduplicação: R2 entregaria 2 vezes
                             COM deduplicação: R2 só reenvia o ACK
```

### Garantia de Entrega

A entrega é garantida (enquanto houver nós funcionando) porque:
1. Cada salto repete indefinidamente até receber ACK (até MAX_TENTATIVAS)
2. A probabilidade de 10 descartes consecutivos é 0.10^10 ≈ 0,000000001%

---

## 13. Estrutura dos Pacotes

### Pacote MSG (mensagem de dados)

```json
{
    "tipo"     : "MSG",
    "seq"      : 7,
    "origem"   : "1",
    "destino"  : "5",
    "caminho"  : ["1", "2", "3", "4", "5"],
    "idx_salto": 1,
    "conteudo" : "ola mundo",
    "timestamp": "2024-05-29 14:32:10.123456"
}
```

| Campo       | Descrição                                              |
|-------------|--------------------------------------------------------|
| `tipo`      | Distingue MSG de ACK                                   |
| `seq`       | Número de sequência único (por roteador de origem)     |
| `origem`    | ID do nó que criou a mensagem                          |
| `destino`   | ID do nó que deve receber a mensagem                   |
| `caminho`   | Rota completa calculada pelo Dijkstra                  |
| `idx_salto` | Índice do receptor atual no array `caminho`            |
| `conteudo`  | Texto da mensagem (máximo 100 caracteres)              |
| `timestamp` | Hora de criação (apenas informativo)                   |

### Pacote ACK (confirmação)

```json
{
    "tipo"      : "ACK",
    "seq"       : 7,
    "origem_msg": "1"
}
```

| Campo       | Descrição                                              |
|-------------|--------------------------------------------------------|
| `tipo`      | Identifica como confirmação                            |
| `seq`       | Número de sequência da MSG sendo confirmada            |
| `origem_msg`| ID do nó que originou a MSG (para formar a chave de lookup) |

A combinação `(origem_msg, seq)` identifica **unicamente** o pacote confirmado,
mesmo em cenários onde múltiplos fluxos de mensagens coexistem na rede.

---

## 14. Como Executar

### Pré-requisitos

- Python 3.7 ou superior
- Arquivos `roteador.config` e `enlaces.config` no mesmo diretório

### Iniciar os roteadores (um terminal por nó)

```bash
python p2pchat.py 1
python p2pchat.py 2
python p2pchat.py 3
python p2pchat.py 4
python p2pchat.py 5
```

### Enviar uma mensagem

No terminal do Roteador 1, por exemplo:
```
Opcao: M
Destinos disponíveis: 2, 3, 4, 5
ID do destino: 5
Mensagem (max 100 chars): ola mundo
```

### Saída esperada nos terminais

**Roteador 1:**
```
Roteador 1 encaminhando mensagem (Seq: 1) para o destino 5
Caminho calculado: 1 -> 2 -> 3 -> 4 -> 5
  Tentativa 1/10: Seq=1 -> hop 2
  ACK confirmado para Seq=1
Mensagem entregue ao próximo hop (2)!
```

**Roteador 2:**
```
Roteador 2 encaminhando mensagem (Seq: 1) para o destino 5
  Tentativa 1/10: Seq=1 -> hop 3
  ACK confirmado para Seq=1
```

**Roteador 5:**
```
===================================================
Roteador 5 — MENSAGEM RECEBIDA
  Seq      : 1
  Origem   : 1
  Caminho  : 1 -> 2 -> 3 -> 4 -> 5
  Conteudo : ola mundo
===================================================
```

### Verificar os logs

Após a execução, cada nó terá um arquivo de log:

```
cat roteador_1.log
cat roteador_3.log   # Pode conter DESCARTADA e ENCAMINHADA
cat roteador_5.log   # Deve conter RECEBIDA
```
