#include <stdint.h>
#include <stdlib.h>

typedef struct tq_conn tq_conn;
typedef struct tq_stream tq_stream;

tq_conn *tq_open(const char *host, const char *port, const char *name, const uint8_t *pin, uintptr_t h);
void tq_close(tq_conn *c); // 之后等 tqState 报 3，才能 tq_free
void tq_free(tq_conn *c);

tq_stream *tq_stream_open(tq_conn *c, int uni, uintptr_t h); // 开不了时返回空
void tq_receive(tq_stream *s, uint32_t most);
void tq_take(tq_stream *s, void *p, size_t off, size_t n); // 从刚收到的那段里拷出来
void tq_done(tq_stream *s);                                // 刚收到的那段用完了
void tq_send(tq_stream *s, const void *p, size_t n, int last);
void tq_cancel(tq_stream *s, int hard); // 之后等 tqStreamGone，才能 tq_stream_free
void tq_stream_free(tq_stream *s);
