// Linux CO-RE timing probes. Maps contain process identifiers, FDs and single-bit flags.
typedef unsigned int u32;
typedef unsigned long long u64;
#define SEC(name) __attribute__((section(name),used))
#define CORE(expr) __builtin_preserve_access_index(expr)
static void *(*lookup)(void*,const void*)=(void*)1;
static long (*update)(void*,const void*,const void*,u64)=(void*)2;
static long (*del)(void*,const void*)=(void*)3;
static u64 (*now)(void)=(void*)5;
static u64 (*who)(void)=(void*)14;
static void *(*task)(void)=(void*)35;
static long (*read_kernel)(void*,u32,const void*)=(void*)113;
static long (*emit)(void*,void*,u64,u64)=(void*)130;
struct map {u32 type,key,value,entries,flags;};
struct map SEC("maps") DROPS={2,4,8,1,0}, EVENTS={27,0,0,1<<20,0}, TRACK={1,4,4,4096,0}, FDS={1,4,4,4096,0}, READS={1,4,4,4096,0}, FIRST={1,8,4,8192,0};
volatile const u32 ROOT=0;volatile const int SOCKET=-1;
struct signal_struct{unsigned long maxrss;};
struct task_struct{int pid,tgid,exit_code;struct signal_struct *signal;};
struct raw{u64 args[3];};
struct syscall{u64 common,id; long args[6];};
struct record{u64 ns;u32 kind,pid;int a,b;u64 reserved;};
static __attribute__((always_inline)) int record(u32 kind,u32 pid,int a,int b){
    struct record e={now(),kind,pid,a,b,0};if(emit(&EVENTS,&e,sizeof(e),0)<0){u32 zero=0;u64 *count=lookup(&DROPS,&zero);if(count)__sync_fetch_and_add(count,1);}return 0;
}
static __attribute__((always_inline)) int tracked(u32 pid){return pid==ROOT||lookup(&TRACK,&pid)!=0;}
SEC("raw_tracepoint/sched_process_fork") int forked(struct raw *ctx){
    u32 pid=who()>>32;if(!tracked(pid))return 0;
    struct task_struct *c=(void*)ctx->args[1];u32 tid=0,tgid=0;
    read_kernel(&tid,4,CORE(&c->pid));read_kernel(&tgid,4,CORE(&c->tgid));
    if(tgid && tid==tgid){update(&TRACK,&tgid,&pid,0);record('F',pid,tgid,0);}return 0;
}
SEC("raw_tracepoint/sched_process_exec") int execed(void *ctx){
    u32 pid=who()>>32;return tracked(pid)?record('E',pid,0,0):0;
}
SEC("raw_tracepoint/sched_process_exit") int exited(void *ctx){
    u64 ids=who();u32 pid=ids>>32;if(pid!=(u32)ids||!tracked(pid))return 0;
    struct task_struct *t=task();struct signal_struct *s=0;unsigned long rss=0;int code=0;
    read_kernel(&code,4,CORE(&t->exit_code));read_kernel(&s,sizeof(s),CORE(&t->signal));if(s)read_kernel(&rss,sizeof(rss),CORE(&s->maxrss));
    record('X',pid,code,(int)rss);del(&TRACK,&pid);del(&FDS,&pid);return 0;
}
SEC("tracepoint/syscalls/sys_enter_connect") int connect_fd(struct syscall *ctx){
    u32 p=who()>>32;if(p==ROOT && SOCKET<0){int fd=ctx->args[0];update(&FDS,&p,&fd,0);}return 0;
}
static __attribute__((always_inline)) int begin(struct syscall *ctx){
    u64 ids=who();u32 p=ids>>32,tid=ids;if(p!=ROOT)return 0;int fd=ctx->args[0];int *bound=lookup(&FDS,&p);
    if((SOCKET>=0 && fd==SOCKET)||(bound&&fd==*bound))update(&READS,&tid,&fd,0);return 0;
}
static __attribute__((always_inline)) int once(u32 kind,u32 p,int fd){
    u64 key=((u64)p<<32)|kind;int one=1;if(update(&FIRST,&key,&one,1)==0)record(kind,p,fd,0);return 0;
}
static __attribute__((always_inline)) int end(struct syscall *ctx){
    u64 ids=who();u32 p=ids>>32,tid=ids;if(p!=ROOT)return 0;int *fd=lookup(&READS,&tid);
    if(fd && ctx->args[0]>0)once('D',p,*fd);del(&READS,&tid);return 0;
}
SEC("tracepoint/syscalls/sys_enter_read") int read_enter(struct syscall *ctx){return begin(ctx);}
SEC("tracepoint/syscalls/sys_exit_read") int read_exit(struct syscall *ctx){return end(ctx);}
SEC("tracepoint/syscalls/sys_enter_recvfrom") int recv_enter(struct syscall *ctx){return begin(ctx);}
SEC("tracepoint/syscalls/sys_exit_recvfrom") int recv_exit(struct syscall *ctx){return end(ctx);}
SEC("uprobe") int tls_read(void *ctx){u32 p=who()>>32;return p==ROOT?once('T',p,0):0;}
char LICENSE[] SEC("license")="GPL";
