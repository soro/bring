#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <unistd.h>

typedef void (*run_endpoint)(void *);
typedef void (*run_indexed)(void *, size_t);

/* Observe the address across a separately compiled call. */
uintptr_t bring_test_address(const void *address)
{
    return (uintptr_t)address;
}

struct worker {
    run_indexed run;
    void *context;
    size_t index;
    pthread_t thread;
};

static void *run_on_worker(void *opaque)
{
    struct worker *worker = opaque;
    worker->run(worker->context, worker->index);
    return NULL;
}

/* All callbacks finish before control returns to the owner of the context. */
void bring_test_run_group(size_t count, run_indexed run, void *context)
{
    if (!count)
        abort();
    struct worker *workers = calloc(count, sizeof(*workers));
    if (!workers)
        abort();
    alarm(30);
    for (size_t i = 0; i + 1 < count; ++i) {
        workers[i].run = run;
        workers[i].context = context;
        workers[i].index = i;
        if (pthread_create(&workers[i].thread, NULL, run_on_worker, &workers[i]) != 0)
            abort();
    }
    run(context, count - 1);
    for (size_t i = 0; i + 1 < count; ++i) {
        if (pthread_join(workers[i].thread, NULL) != 0)
            abort();
    }
    alarm(0);
    free(workers);
}

struct endpoint_task {
    run_endpoint run;
    void *endpoint;
};

static void run_endpoint_task(void *context, size_t index)
{
    const struct endpoint_task *tasks = context;
    tasks[index].run(tasks[index].endpoint);
}

void bring_test_run_workers(run_endpoint write, void *writer, run_endpoint read, void *reader)
{
    struct endpoint_task tasks[] = {{write, writer}, {read, reader}};
    bring_test_run_group(2, run_endpoint_task, tasks);
}
