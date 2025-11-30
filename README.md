# Protocolo Janelas Deslizantes (Sliding Window)

## Descrição

Implementação do protocolo de Janelas Deslizantes para transferência confiável de arquivos usando UDP e threads POSIX.

## Características Implementadas

### Cliente (client.cpp)

- **Janela deslizante com tamanho configurável** (WINDOW_SIZE = 5)
- **Envio de múltiplos pacotes** sem esperar ACK individual
- **Números de sequência** em cada pacote
- **Controle de timeout individual** para cada frame na janela
- **Retransmissão automática** em caso de timeout
- **Thread dedicada** para receber ACKs
- **Deslizamento da janela** conforme ACKs são recebidos

### Servidor (server.cpp)

- **Recepção e processamento de pacotes com sequência**
- **Envio de ACKs específicos** para cada pacote recebido
- **Buffer de reordenação** para lidar com pacotes fora de ordem
- **Suporte a múltiplos clientes** simultâneos (usando threads)
- **Detecção de pacotes duplicados**

## Parâmetros Configuráveis

No arquivo `client.cpp`:

```cpp
#define WINDOW_SIZE 5     // Tamanho da janela (número de pacotes enviados sem ACK)
#define TIMEOUT 2000      // Timeout em milissegundos
#define MAX_RETRIES 5     // Número máximo de retentativas por pacote
#define BUFLEN 512        // Tamanho do buffer
```

## Compilação

### No Linux:

```bash
make
```

Ou manualmente:

```bash
g++ -o client client.cpp -pthread
g++ -o server server.cpp -pthread
```

## Execução

### 1. Iniciar o servidor:

```bash
./server
```

### 2. Em outro terminal, enviar um arquivo:

```bash
./client files_to_send/teste.txt
```

## Diferenças entre Stop-and-Wait e Janelas Deslizantes

### Stop-and-Wait (implementação anterior):

- Envia **1 pacote por vez**
- Aguarda ACK antes de enviar o próximo
- Janela de tamanho = 1
- Simples mas **ineficiente** (muito tempo ocioso)

### Janelas Deslizantes (implementação atual):

- Envia **múltiplos pacotes** (tamanho da janela = 5)
- Não precisa esperar ACK de cada pacote
- ACKs podem chegar fora de ordem
- **Muito mais eficiente** para redes com latência
- Aproveita melhor a largura de banda
- Complexidade maior no controle

## Funcionamento do Protocolo

### Cliente:

1. Envia nome do arquivo (aguarda ACK)
2. Divide arquivo em pacotes com números de sequência
3. Mantém janela de WINDOW_SIZE pacotes
4. Envia pacotes dentro da janela sem esperar ACK
5. Thread separada recebe ACKs
6. Quando ACK chega, marca pacote como confirmado
7. Janela "desliza" quando pacote da base é confirmado
8. Retransmite pacotes após timeout
9. Finaliza quando todos os pacotes são confirmados

### Servidor:

1. Recebe e confirma nome do arquivo
2. Recebe pacotes de dados com sequência
3. Envia ACK imediato para cada pacote recebido
4. Armazena pacotes fora de ordem em buffer
5. Escreve pacotes no arquivo na ordem correta
6. Detecta fim da transmissão (pacote menor que tamanho padrão)

## Estrutura da Janela (Cliente)

```
Janela: [base ... base+WINDOW_SIZE-1]

Exemplo com WINDOW_SIZE=5:
Base=10, next=14

Janela: [10, 11, 12, 13, 14]
         ^               ^
         base            next-1

- Pacotes 10-13 enviados aguardando ACK
- Pacote 14 pronto para enviar
- Quando ACK de 10 chegar, janela desliza:
  Nova janela: [11, 12, 13, 14, 15]
```

## Observações

- **IMPORTANTE**: Este código foi desenvolvido para Linux e usa:
  - Sockets BSD (arpa/inet.h, sys/socket.h)
  - POSIX Threads (pthread.h)
  - Funções POSIX (unistd.h)
- Para executar no Windows, seria necessário adaptar para Winsock2 e threads Win32

- O diretório `received_files/` é criado automaticamente pelo servidor

- Arquivos duplicados recebem sufixo numérico (\_1, \_2, etc.)

## Teste de Performance

Para testar a eficiência do protocolo, experimente:

1. Enviar arquivos grandes
2. Ajustar WINDOW_SIZE (valores: 1, 5, 10, 20)
3. Ajustar TIMEOUT
4. Comparar tempo de transferência

**Janela maior = transferência mais rápida** (até certo ponto)

## Autor

Arthur do Rosário Joras
Trabalho de Redes de Computadores - UERGS 2025/II
