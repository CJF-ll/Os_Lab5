#define _POSIX_C_SOURCE 200809L
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <string.h>

enum { CAP = 3, WORKERS = 3, MAX_TASKS = 10000 };
typedef struct { int id; int (*run)(int); } Task;
static Task queue[CAP];
static int head, tail, count, closed, total, fast;
static int seen[MAX_TASKS+1], results[MAX_TASKS+1], jobs[WORKERS];
static int full_waits, empty_waits;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t space = PTHREAD_COND_INITIALIZER;
static pthread_cond_t ready = PTHREAD_COND_INITIALIZER;

static void check(int error) {
    if (error) { fprintf(stderr, "%s\n", strerror(error)); exit(1); }
}
static int square(int x) { return x*x; }

// 主线程提交任务。队列满时释放锁并等待空位。
static void submit(Task task) {
    check(pthread_mutex_lock(&lock));
    while (count == CAP) {
        full_waits++;
        check(pthread_cond_wait(&space, &lock));
    }
    queue[tail] = task;
    tail = (tail+1)%CAP;
    count++;
    check(pthread_cond_signal(&ready));
    check(pthread_mutex_unlock(&lock));
}

static void *worker(void *arg) {
    int id = *(int *)arg;
    for (;;) {
        check(pthread_mutex_lock(&lock));
        while (!count && !closed) {
            empty_waits++;
            check(pthread_cond_wait(&ready, &lock));
        }
        // 关闭后仍取完剩余任务，队列空了才退出。
        if (!count && closed) {
            check(pthread_mutex_unlock(&lock));
            return NULL;
        }
        Task t = queue[head];
        head = (head+1)%CAP;
        count--;
        check(pthread_cond_signal(&space));
        check(pthread_mutex_unlock(&lock));

        // 锁外执行，让其他线程能同时领取任务。
        if (!fast) nanosleep(&(struct timespec){0, 80000000}, NULL);
        int value = t.run(t.id);
        check(pthread_mutex_lock(&lock));
        if (t.id < 1 || t.id > total || seen[t.id]++) abort();
        results[t.id] = value;
        jobs[id]++;
        if (!fast) printf("worker %d: task %d -> %d\n", id+1, t.id, value);
        check(pthread_mutex_unlock(&lock));
    }
}

int main(int argc, char **argv) {
    fast = argc > 1 && !strcmp(argv[1], "stress");
    total = fast ? MAX_TASKS : 9;
    pthread_t threads[WORKERS];
    int ids[WORKERS];
    for (int i=0; i<WORKERS; i++) {
        ids[i] = i;
        check(pthread_create(&threads[i], NULL, worker, &ids[i]));
    }
    for (int i=1; i<=total; i++) submit((Task){i, square});
    check(pthread_mutex_lock(&lock));
    closed = 1;
    check(pthread_cond_broadcast(&ready));
    check(pthread_mutex_unlock(&lock));
    for (int i=0; i<WORKERS; i++) check(pthread_join(threads[i], NULL));
    for (int i=1; i<=total; i++)
        if (seen[i]!=1 || results[i]!=i*i) return 1;
    if (count) return 1;
    printf("jobs: %d / %d / %d | full waits: %d | empty waits: %d\n",
           jobs[0], jobs[1], jobs[2], full_waits, empty_waits);
    printf("PASS: %d tasks, each once, all squares correct, queue empty\n", total);
    return 0;
}
