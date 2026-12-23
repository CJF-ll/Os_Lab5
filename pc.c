#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

enum { SIZE = 5, CAP = SIZE-1, LIMIT = 128 };
typedef int buffer_item;
typedef struct { unsigned seed; } Args;
static buffer_item q[SIZE];
static int in, out, n, timed, testing;
static unsigned long produced, consumed;
static pthread_mutex_t m = PTHREAD_MUTEX_INITIALIZER;
static sem_t full, empty;
static atomic_int stop, failed;

// 保留原版的 in、out 和计数 n。数组有 5 格，预留一格，最多存 4 项。
int buffer_init(void) {
    in = out = n = 0;
    produced = consumed = 0;
    return 0;
}

int insert_item(buffer_item item) {
    pthread_mutex_lock(&m);
    if ((in+1)%SIZE == out) {
        pthread_mutex_unlock(&m);
        return 1;
    }
    q[in]=item; in=(in+1)%SIZE; n++;
    produced++;
    if (!testing) printf("produce %d, count %d\n", item, n);
    pthread_mutex_unlock(&m);
    return 0;
}

int remove_item(buffer_item *item) {
    pthread_mutex_lock(&m);
    if (!item || in == out) {
        pthread_mutex_unlock(&m);
        return 1;
    }
    *item=q[out]; out=(out+1)%SIZE; n--;
    consumed++;
    if (!testing) printf("consume %d, count %d\n", *item, n);
    pthread_mutex_unlock(&m);
    return 0;
}

static void post(sem_t *s) {
    if (sem_post(s)) { perror("sem_post"); abort(); }
}

// 不持锁等待。主线程为退出而发的许可不能用于实际读写。
static int acquire(sem_t *s, const char *msg) {
    if (stop) return 0;
    if (sem_trywait(s)) {
        if (errno != EAGAIN && errno != EINTR) abort();
        puts(msg);
        while (sem_wait(s))
            if (errno != EINTR) abort();
    }
    if (stop) { post(s); return 0; }
    return 1;
}

static void delay(Args *a) {
    long ms = timed ? 100 + rand_r(&a->seed)%401 : 20;
    struct timespec t = {0, ms*1000000L};
    while (nanosleep(&t, &t) && errno == EINTR) {}
}

static void fail(const char *msg) {
    fprintf(stderr, "ERROR: %s\n", msg);
    failed = 1;
    stop = 1;
}

static void *producer(void *arg) {
    Args *a = arg;
    for (int i=1; !stop && (timed || i<=9); i++) {
        delay(a);
        if (!acquire(&empty, "FULL: producer waits")) break;
        int item = timed ? rand_r(&a->seed)%100 : i;
        if (insert_item(item)) {
            post(&empty);
            fail("insert into full buffer");
            break;
        }
        post(&full);
    }
    return NULL;
}

static void *consumer(void *arg) {
    Args *a = arg;
    for (int i=1; !stop && (timed || i<=9); i++) {
        delay(a);
        if (!acquire(&full, "EMPTY: consumer waits")) break;
        int x;
        if (remove_item(&x)) {
            post(&full);
            fail("remove from empty buffer");
            break;
        }
        post(&empty);
        if (!timed && x != i) { fail("FIFO order"); break; }
    }
    return NULL;
}

static int number(const char *s, int max) {
    char *end;
    long x = strtol(s, &end, 10);
    return *end || x < 1 || x > max ? -1 : (int)x;
}

static int boundary(void) {
    int x;
    testing = 1;
    if (!remove_item(&x)) return 1;
    for (int i=1; i<=4; i++) if (insert_item(i)) return 1;
    if (!insert_item(5)) return 1;
    for (int i=1; i<=4; i++) if (remove_item(&x) || x != i) return 1;
    if (!remove_item(&x)) return 1;
    for (int i=0; i<1000; i++)
        if (insert_item(i) || remove_item(&x) || x != i) return 1;
    puts("PASS: fifth insert rejected, empty remove rejected, 1000 FIFO pairs");
    return 0;
}

int main(int argc, char **argv) {
    int seconds=0, p=1, c=1;
    buffer_init();
    if (argc == 2 && !strcmp(argv[1], "--check")) return boundary();
    // 无参数时仍按原版顺序生产、消费 1 到 9。
    timed = argc != 1;
    if (timed && (argc != 4 || (seconds=number(argv[1],86400)) < 0 ||
                  (p=number(argv[2],LIMIT)) < 0 || (c=number(argv[3],LIMIT)) < 0)) {
        fprintf(stderr,"Usage: %s [seconds(1..86400) producers(1..128) consumers(1..128)]\n",argv[0]);
        return 2;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (sem_init(&empty,0,CAP)) { perror("empty"); return 1; }
    if (sem_init(&full,0,0)) { perror("full"); sem_destroy(&empty); return 1; }
    pthread_t threads[2*LIMIT];
    Args args[2*LIMIT];
    int started = 0;
    if (timed) printf("seconds=%d producers=%d consumers=%d\n", seconds, p, c);
    for (; started<p+c; started++) {
        args[started].seed = 12345u + 7919u*(unsigned)started;
        int err = pthread_create(&threads[started], NULL,
                                 started<p ? producer : consumer, &args[started]);
        if (err) { fail(strerror(err)); break; }
    }
    if (timed && !failed) {
        struct timespec t = {seconds, 0};
        while (nanosleep(&t,&t) && errno == EINTR) {}
    }
    if (timed || failed) {
        stop = 1;
        for (int i=0; i<started; i++) post(i<p ? &empty : &full);
    }
    for (int i=0; i<started; i++)
        if (pthread_join(threads[i],NULL)) abort();
    sem_destroy(&empty);
    sem_destroy(&full);
    printf("produced=%lu consumed=%lu left=%d joined=%d\n", produced, consumed, n, started);
    if (failed || n<0 || n>CAP || produced!=consumed+(unsigned)n) return 1;
    if (!timed) {
        if (n || consumed!=9) return 1;
        puts("PASS: all 9 items consumed in order");
    }
    puts("Program finished.");
    return 0;
}
