#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <string.h>

#ifndef WORKERS
#define WORKERS 3
#endif
enum { CAP = 3, MAX_TASKS = 10000 };
typedef struct { void (*run)(void *); void *data; } Task;
static Task queue[CAP];
static int head, tail, count, closed = 1, total, fast;
static int seen[MAX_TASKS+1], results[MAX_TASKS+1], jobs[WORKERS];
static int full_waits, empty_waits;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t space = PTHREAD_COND_INITIALIZER;
static sem_t ready;
static pthread_t threads[WORKERS];
static int ids[WORKERS];
static _Thread_local int worker_id;

static void check(int error) {
    if (error) { fprintf(stderr, "%s\n", strerror(error)); exit(1); }
}

static void notify(void) {
    if (sem_post(&ready)) { perror("sem_post"); abort(); }
}

// 保留原来的有界环形队列。队满时等待空位，成功提交才增加任务许可。
int pool_submit(void (*run)(void *), void *data) {
    if (!run) return -1;
    check(pthread_mutex_lock(&lock));
    while (count == CAP && !closed) {
        full_waits++;
        check(pthread_cond_wait(&space, &lock));
    }
    if (closed) {
        check(pthread_mutex_unlock(&lock));
        return -1;
    }
    queue[tail] = (Task){run, data};
    tail = (tail+1)%CAP;
    count++;
    notify();
    check(pthread_mutex_unlock(&lock));
    return 0;
}

static void *worker(void *arg) {
    int id = *(int *)arg;
    worker_id = id+1;
    for (;;) {
        // 不持有队列锁等待任务。先尝试一次，以便统计没有现成许可的次数。
        if (sem_trywait(&ready)) {
            if (errno != EAGAIN && errno != EINTR) abort();
            check(pthread_mutex_lock(&lock));
            empty_waits++;
            check(pthread_mutex_unlock(&lock));
            while (sem_wait(&ready))
                if (errno != EINTR) abort();
        }
        check(pthread_mutex_lock(&lock));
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
        t.run(t.data);
        jobs[id]++;  // 每个工人只写自己的计数，主线程在 join 后读取。
    }
}

// 主线程负责初始化和关闭。提交的参数须保持有效到回调结束。
void pool_init(void) {
    head = tail = count = closed = full_waits = empty_waits = 0;
    if (sem_init(&ready, 0, 0)) { perror("sem_init"); exit(1); }
    for (int i=0; i<WORKERS; i++) {
        ids[i] = i;
        jobs[i] = 0;
        check(pthread_create(&threads[i], NULL, worker, &ids[i]));
        if (!fast) printf("Thread %d created.\n", i);
    }
}

void pool_shutdown(void) {
    check(pthread_mutex_lock(&lock));
    closed = 1;
    check(pthread_cond_broadcast(&space));
    for (int i=0; i<WORKERS; i++) notify();
    check(pthread_mutex_unlock(&lock));
    for (int i=0; i<WORKERS; i++) check(pthread_join(threads[i], NULL));
    if (sem_destroy(&ready)) { perror("sem_destroy"); exit(1); }
    puts("Joined the threads.");
}

// 默认演示加法，stress 沿用原版的 10000 个平方任务。
typedef struct { int id, a, b; } Input;
static Input inputs[MAX_TASKS+1];

static void record(int id, int value) {
    check(pthread_mutex_lock(&lock));
    if (id < 1 || id > total || seen[id]++) abort();
    results[id] = value;
    check(pthread_mutex_unlock(&lock));
}

static void add(void *arg) {
    Input *t = arg;
    nanosleep(&(struct timespec){0, 80000000}, NULL);
    int value = t->a + t->b;
    record(t->id, value);
    printf("worker %d: task %d: %d + %d = %d\n", worker_id, t->id, t->a, t->b, value);
}

static void square(void *arg) {
    int x = ((Input *)arg)->id;
    record(x, x*x);
}

int main(int argc, char **argv) {
    fast = argc > 1 && !strcmp(argv[1], "stress");
    if (argc > 2 || (argc == 2 && !fast)) return 2;
    total = fast ? MAX_TASKS : 15;
    pool_init();
    for (int i=1; i<=total; i++) {
        inputs[i] = (Input){i, i, i+1};
        if (pool_submit(fast ? square : add, &inputs[i])) {
            pool_shutdown();
            return 1;
        }
    }
    pool_shutdown();
    for (int i=1; i<=total; i++)
        if (seen[i]!=1 || results[i]!=(fast ? i*i : i+i+1)) return 1;
    if (count) return 1;
    printf("jobs:");
    for (int i=0; i<WORKERS; i++) printf(" %d", jobs[i]);
    printf(" | full waits: %d | empty waits: %d\n", full_waits, empty_waits);
    printf("PASS: %d tasks, each once, all %s correct, queue empty\n",
           total, fast ? "squares" : "sums");
    return 0;
}
