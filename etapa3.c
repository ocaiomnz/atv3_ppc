/* File: etapa3.c
 * Implementação da Etapa 3: Relógios Vetoriais com Produtor/Consumidor e Threads
 * 
 * Compilação: mpicc -pthread -o etapa3 etapa3.c
 * Execução:   mpiexec -n 3 ./etapa3
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <mpi.h>
#include <unistd.h>

#define BUFFER_SIZE 10
#define NUM_PROCESSES 3

// Estrutura do relógio vetorial
typedef struct Clock {
    int p[NUM_PROCESSES];  // Vetor de relógios para 3 processos
} Clock;

// Estrutura da mensagem
typedef struct Message {
    Clock clock;           // Relógio vetorial
    int src;               // Processo fonte
    int dest;              // Processo destino
    int tag;               // Tag MPI (opcional)
} Message;

// Estrutura da fila (produtor/consumidor)
typedef struct Queue {
    Message buffer[BUFFER_SIZE];
    int front;
    int rear;
    int count;
    pthread_mutex_t mutex;
    pthread_cond_t condFull;
    pthread_cond_t condEmpty;
} Queue;

// Variáveis globais por processo MPI
Queue receptionQueue;  // Fila de recepção
Queue sendQueue;      // Fila de envio
int running = 1;      // Flag de controle
int my_rank;          // Rank MPI do processo atual

// Protótipos de função
void initQueue(Queue *q);
void destroyQueue(Queue *q);
int enqueue(Queue *q, Message msg);
Message dequeue(Queue *q);
int isQueueFull(Queue *q);
int isQueueEmpty(Queue *q);
void Event(int pid, Clock *clock, const char* label);
void Send(int pid, Clock *clock, int dest, const char* label);
void Receive(int pid, Clock *clock, const char* label);
void* receiver_thread(void* arg);
void* sender_thread(void* arg);
void* central_thread(void* arg);

/*--------------------------------------------------------------------*/
// Inicializa uma fila
void initQueue(Queue *q) {
    q->front = 0;
    q->rear = 0;
    q->count = 0;
    pthread_mutex_init(&q->mutex, NULL);
    pthread_cond_init(&q->condFull, NULL);
    pthread_cond_init(&q->condEmpty, NULL);
}

/*--------------------------------------------------------------------*/
// Destrói uma fila
void destroyQueue(Queue *q) {
    pthread_mutex_destroy(&q->mutex);
    pthread_cond_destroy(&q->condFull);
    pthread_cond_destroy(&q->condEmpty);
}

/*--------------------------------------------------------------------*/
// Verifica se a fila está cheia
int isQueueFull(Queue *q) {
    return q->count == BUFFER_SIZE;
}

/*--------------------------------------------------------------------*/
// Verifica se a fila está vazia
int isQueueEmpty(Queue *q) {
    return q->count == 0;
}

/*--------------------------------------------------------------------*/
// Adiciona uma mensagem na fila (produtor)
int enqueue(Queue *q, Message msg) {
    if (isQueueFull(q)) {
        return 0;  // Falha
    }
    
    q->buffer[q->rear] = msg;
    q->rear = (q->rear + 1) % BUFFER_SIZE;
    q->count++;
    
    return 1;  // Sucesso
}

/*--------------------------------------------------------------------*/
// Remove uma mensagem da fila (consumidor)
Message dequeue(Queue *q) {
    Message msg = q->buffer[q->front];
    q->front = (q->front + 1) % BUFFER_SIZE;
    q->count--;
    
    return msg;
}

/*--------------------------------------------------------------------*/
// Thread receptora: recebe mensagens MPI e coloca na fila de recepção
void* receiver_thread(void* arg) {
    MPI_Status status;
    
    while (running) {
        Message msg;
        
        // Recebe qualquer mensagem (de qualquer fonte)
        MPI_Recv(msg.clock.p, NUM_PROCESSES, MPI_INT, 
                 MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &status);
        
        msg.src = status.MPI_SOURCE;
        msg.dest = my_rank;
        msg.tag = status.MPI_TAG;
        
        // Coloca na fila de recepção
        pthread_mutex_lock(&receptionQueue.mutex);
        
        // Espera se a fila estiver cheia
        while (isQueueFull(&receptionQueue) && running) {
            pthread_cond_wait(&receptionQueue.condFull, &receptionQueue.mutex);
        }
        
        if (!running) {
            pthread_mutex_unlock(&receptionQueue.mutex);
            break;
        }
        
        enqueue(&receptionQueue, msg);
        printf("(Receptor P%d) Recebeu de P%d e colocou na fila de recepção (tamanho: %d/%d)\n",
               my_rank, msg.src, receptionQueue.count, BUFFER_SIZE);
        
        pthread_mutex_unlock(&receptionQueue.mutex);
        pthread_cond_signal(&receptionQueue.condEmpty);
    }
    
    printf("(Receptor P%d) Finalizando...\n", my_rank);
    return NULL;
}

/*--------------------------------------------------------------------*/
// Thread emissora: pega mensagens da fila de envio e envia via MPI
void* sender_thread(void* arg) {
    while (running) {
        // Tenta obter uma mensagem da fila de envio
        pthread_mutex_lock(&sendQueue.mutex);
        
        // Espera se a fila estiver vazia
        while (isQueueEmpty(&sendQueue) && running) {
            pthread_cond_wait(&sendQueue.condEmpty, &sendQueue.mutex);
        }
        
        if (!running) {
            pthread_mutex_unlock(&sendQueue.mutex);
            break;
        }
        
        // Remove mensagem da fila
        Message msg = dequeue(&sendQueue);
        pthread_mutex_unlock(&sendQueue.mutex);
        
        // Envia via MPI
        MPI_Send(msg.clock.p, NUM_PROCESSES, MPI_INT, 
                 msg.dest, msg.tag, MPI_COMM_WORLD);
        
        printf("(Emissor P%d) Enviou para P%d (fila de envio: %d/%d)\n",
               my_rank, msg.dest, sendQueue.count, BUFFER_SIZE);
        
        pthread_cond_signal(&sendQueue.condFull);
    }
    
    printf("(Emissor P%d) Finalizando...\n", my_rank);
    return NULL;
}

/*--------------------------------------------------------------------*/
// Função Event: evento local
void Event(int pid, Clock *clock, const char* label) {
    // Incrementa o relógio do próprio processo
    clock->p[pid]++;
    
    printf("Evento '%s' em P%d. Relógio: (%d, %d, %d)\n", 
           label, pid, clock->p[0], clock->p[1], clock->p[2]);
}

/*--------------------------------------------------------------------*/
// Função Send: coloca mensagem na fila de envio
void Send(int pid, Clock *clock, int dest, const char* label) {
    // Incrementa o relógio local
    clock->p[pid]++;
    
    // Cria mensagem
    Message msg;
    memcpy(&msg.clock, clock, sizeof(Clock));
    msg.src = pid;
    msg.dest = dest;
    msg.tag = 0;  // Tag padrão
    
    // Coloca na fila de envio
    pthread_mutex_lock(&sendQueue.mutex);
    
    // Espera se a fila estiver cheia
    while (isQueueFull(&sendQueue)) {
        printf("(P%d) Fila de envio CHEIA! Aguardando espaço...\n", pid);
        pthread_cond_wait(&sendQueue.condFull, &sendQueue.mutex);
    }
    
    enqueue(&sendQueue, msg);
    
    pthread_mutex_unlock(&sendQueue.mutex);
    pthread_cond_signal(&sendQueue.condEmpty);
    
    printf("Send '%s': P%d -> P%d. Relógio: (%d, %d, %d)\n", 
           label, pid, dest, clock->p[0], clock->p[1], clock->p[2]);
}

/*--------------------------------------------------------------------*/
// Função Receive: pega mensagem da fila de recepção
void Receive(int pid, Clock *clock, const char* label) {
    pthread_mutex_lock(&receptionQueue.mutex);
    
    // Espera se a fila estiver vazia
    while (isQueueEmpty(&receptionQueue)) {
        printf("(P%d) Fila de recepção VAZIA! Aguardando mensagens...\n", pid);
        pthread_cond_wait(&receptionQueue.condEmpty, &receptionQueue.mutex);
    }
    
    // Remove mensagem da fila
    Message msg = dequeue(&receptionQueue);
    
    pthread_mutex_unlock(&receptionQueue.mutex);
    pthread_cond_signal(&receptionQueue.condFull);
    
    // Atualização do relógio vetorial
    clock->p[pid]++;  // Evento de recepção
    
    // Aplica o máximo entre os relógios
    for (int i = 0; i < NUM_PROCESSES; i++) {
        if (msg.clock.p[i] > clock->p[i]) {
            clock->p[i] = msg.clock.p[i];
        }
    }
    
    printf("Receive '%s': P%d <- P%d. Relógio: (%d, %d, %d)\n", 
           label, pid, msg.src, clock->p[0], clock->p[1], clock->p[2]);
}

/*--------------------------------------------------------------------*/
// Thread central: executa o fluxo de eventos de cada processo
void* central_thread(void* arg) {
    Clock clock = {{0, 0, 0}};  // Inicializa todos os relógios com 0
    
    printf("=== P%d iniciado ===\n", my_rank);
    printf("Relógio inicial: (%d, %d, %d)\n\n", 
           clock.p[0], clock.p[1], clock.p[2]);
    
    // Pequena espera para sincronização inicial
    usleep(100000 * (my_rank + 1));
    
    if (my_rank == 0) {
        // ===== FLUXO DO PROCESSO 0 =====
        Event(0, &clock, "a");
        
        Send(0, &clock, 1, "msg de b");
        
        Receive(0, &clock, "c (recebe de P1-h)");
        
        Send(0, &clock, 2, "msg de d");
        
        Receive(0, &clock, "e (recebe de P2-l)");
        
        Send(0, &clock, 1, "msg de f");
        
        Event(0, &clock, "g");
        
    } else if (my_rank == 1) {
        // ===== FLUXO DO PROCESSO 1 =====
        Send(1, &clock, 0, "msg de h");
        
        Receive(1, &clock, "i (recebe de P0-b)");
        
        Receive(1, &clock, "j (recebe de P0-f)");
        
    } else if (my_rank == 2) {
        // ===== FLUXO DO PROCESSO 2 =====
        Event(2, &clock, "k");
        
        Send(2, &clock, 0, "msg de l");
        
        Receive(2, &clock, "m (recebe de P0-d)");
    }
    
    printf("\n=== P%d finalizado ===\n", my_rank);
    printf("Relógio final: (%d, %d, %d)\n\n", 
           clock.p[0], clock.p[1], clock.p[2]);
    
    // Sinaliza para as threads pararem após completar o fluxo
    usleep(500000);  // Aguarda mensagens pendentes
    running = 0;
    
    // Sinaliza as threads em espera
    pthread_cond_broadcast(&receptionQueue.condEmpty);
    pthread_cond_broadcast(&receptionQueue.condFull);
    pthread_cond_broadcast(&sendQueue.condEmpty);
    pthread_cond_broadcast(&sendQueue.condFull);
    
    return NULL;
}

/*--------------------------------------------------------------------*/
int main(int argc, char** argv) {
    int provided;
    
    // Inicializa MPI com suporte a threads
    MPI_Init_thread(&argc, &argv, MPI_THREAD_MULTIPLE, &provided);
    if (provided < MPI_THREAD_MULTIPLE) {
        printf("AVISO: MPI_THREAD_MULTIPLE não suportado completamente (%d)\n", provided);
        printf("Usando o nível disponível: %d\n", provided);
    }
    
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    
    // Inicializa as filas
    initQueue(&receptionQueue);
    initQueue(&sendQueue);
    
    printf("\n========================================\n");
    printf("Processo P%d iniciando com 3 threads:\n", my_rank);
    printf("1. Thread receptora\n");
    printf("2. Thread central (fluxo principal)\n");
    printf("3. Thread emissora\n");
    printf("========================================\n\n");
    
    // Cria as threads
    pthread_t receiver, sender, central;
    
    // Cria thread receptora
    if (pthread_create(&receiver, NULL, receiver_thread, NULL) != 0) {
        perror("Erro ao criar thread receptora");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    
    // Cria thread emissora
    if (pthread_create(&sender, NULL, sender_thread, NULL) != 0) {
        perror("Erro ao criar thread emissora");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    
    // Cria thread central
    if (pthread_create(&central, NULL, central_thread, NULL) != 0) {
        perror("Erro ao criar thread central");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    
    // Aguarda a thread central terminar (ela define running = 0)
    pthread_join(central, NULL);
    
    // Aguarda as outras threads
    pthread_join(receiver, NULL);
    pthread_join(sender, NULL);
    
    // Estatísticas finais
    printf("\n=== ESTATÍSTICAS FINAIS P%d ===\n", my_rank);
    printf("Elementos restantes na fila de recepção: %d\n", receptionQueue.count);
    printf("Elementos restantes na fila de envio: %d\n", sendQueue.count);
    
    // Libera recursos
    destroyQueue(&receptionQueue);
    destroyQueue(&sendQueue);
    
    MPI_Finalize();
    return 0;
}