#include <pthread.h>
#include <stdio.h>
#include <unistd.h>
#include <assert.h>
int q[3],in,out,n;
pthread_mutex_t m=PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t full=PTHREAD_COND_INITIALIZER;
pthread_cond_t empty=PTHREAD_COND_INITIALIZER;
void *producer(void *arg){
for(int i=1;i<=9;i++){
pthread_mutex_lock(&m);
while(n==3){puts("FULL: producer waits");pthread_cond_wait(&full,&m);}
q[in]=i;in=(in+1)%3;n++;
printf("produce %d, count %d\n",i,n);
pthread_cond_signal(&empty);pthread_mutex_unlock(&m);
usleep(20000);
}
return 0;
}
void *consumer(void *arg){
for(int i = 1;i<=9;i++){
pthread_mutex_lock(&m);
while(n == 0){puts("EMPTY: consumer waits");pthread_cond_wait(&empty,&m);}
int x = q[out];out = (out+1)%3;n--;
printf("consume %d, count %d\n",x,n);assert(x == i);
pthread_cond_signal(&full);pthread_mutex_unlock(&m);
usleep(20000);
}
return 0;
}
int main(void){
pthread_t p,c;
if(pthread_create(&p,0,producer,0))return 1;
if(pthread_create(&c,0,consumer,0))return 1;
pthread_join(p,0);pthread_join(c,0);
assert(n == 0);puts("PASS: all 9 items consumed in order");
return 0;
}
