#include <stdint.h>
#include <stdlib.h>

typedef struct ts_conn ts_conn;

ts_conn *ts_open(const char *host, const char *port, const char *name, const uint8_t *pin, size_t room, uintptr_t h);
void ts_receive(ts_conn *c);
void *ts_buffer(ts_conn *c);
void ts_send(ts_conn *c, const void *p, size_t n);
int ts_lossy(ts_conn *c); // 丢包多不多；顺便让系统再统计一次，结果下次调用时才看得到
void ts_cancel(ts_conn *c);
void ts_free(ts_conn *c);
