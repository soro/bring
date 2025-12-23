Usage example

#include <stdio.h>
#include <pthread.h>
#include <unistd.h>
#include "broadcast_queue.h"

// 1. Define your payload
typedef struct {
    uint64_t timestamp;
    double price;
    char symbol[8];
} Tick;

// 2. Generate the Queue (Name: TickQ, Type: Tick, Size: 1024, Segments: 4)
SBQ_DEFINE(TickQ, Tick, 1024, 4)

TickQ_t* queue;
atomic_bool running = ATOMIC_VAR_INIT(true);

void* producer(void* arg) {
    uint64_t seq = 0;
    while (atomic_load(&running)) {
        // Step A: Allocate Slot (Zero-Copy)
        TickQ_Ticket ticket = TickQ_alloc(queue);
        
        if (ticket.success) {
            // Step B: Write directly to memory
            ticket.ptr->timestamp = seq++;
            ticket.ptr->price = 100.0 + (seq * 0.01);
            strncpy(ticket.ptr->symbol, "BTC", 8);
            
            // Step C: Commit
            TickQ_commit(ticket);
        } else {
            // Queue full - Yield
            // thrd_yield();
        }
    }
    return NULL;
}

void* consumer(void* arg) {
    int id = *(int*)arg;
    
    // Subscribe
    TickQ_Subscriber sub = TickQ_subscribe(queue);
    
    uint64_t count = 0;
    while (atomic_load(&running)) {
        // Poll
        Tick* t = TickQ_poll(&sub);
        if (t) {
            count++;
            // Note: 't' is valid only until next poll()
        }
    }
    
    TickQ_unsubscribe(&sub);
    printf("Consumer %d processed %lu ticks\n", id, count);
    return NULL;
}

int main() {
    // Allocation on Heap (Aligned)
    queue = TickQ_alloc();
    if (!queue) return 1;

    pthread_t p, c1, c2;
    int id1=1, id2=2;
    
    pthread_create(&p, NULL, producer, NULL);
    pthread_create(&c1, NULL, consumer, &id1);
    pthread_create(&c2, NULL, consumer, &id2);
    
    sleep(1);
    atomic_store(&running, false);
    
    pthread_join(p, NULL);
    pthread_join(c1, NULL);
    pthread_join(c2, NULL);

    TickQ_free(queue);
    return 0;
}
