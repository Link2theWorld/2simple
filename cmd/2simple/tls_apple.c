//go:build appletls && darwin

#include "tls_apple.h"
#include <CommonCrypto/CommonDigest.h>
#include <Network/Network.h>
#include <Security/Security.h>
#include <stdatomic.h>
#include <string.h>

extern void tsState(uintptr_t h, int state, int code);
extern void tsRead(uintptr_t h, int n, int code);
extern void tsSent(uintptr_t h, int code);

// 统计结果回来得晚，连接可能已经释放了，所以单独放，谁最后用完谁释放。
struct stats {
	atomic_int refs;
	atomic_ullong in, gap, out, again; // 收到、收到时前面有缺口、发出、重发，都是字节
};

static void drop(struct stats *s) {
	if (atomic_fetch_sub(&s->refs, 1) == 1) free(s);
}

struct ts_conn {
	struct stats *s;
	nw_data_transfer_report_t report;
	nw_connection_t c;
	uintptr_t h;
	size_t room;
	char *buf;
	uint8_t pin[32];
	dispatch_group_t busy; // 还没回来的收发
};

static dispatch_queue_t queue(void) {
	static dispatch_queue_t q;
	static dispatch_once_t once;
	dispatch_once(&once, ^{ q = dispatch_queue_create("ts.tls", DISPATCH_QUEUE_SERIAL); });
	return q;
}

ts_conn *ts_open(const char *host, const char *port, const char *name, const uint8_t *pin, size_t room, uintptr_t h) {
	ts_conn *t = calloc(1, sizeof *t);
	t->h = h;
	t->room = room;
	t->buf = malloc(room);
	t->busy = dispatch_group_create();
	t->s = calloc(1, sizeof *t->s);
	atomic_init(&t->s->refs, 1);
	bool pinned = pin != NULL;
	if (pinned) memcpy(t->pin, pin, 32);
	nw_parameters_t p = nw_parameters_create_secure_tcp(^(nw_protocol_options_t o) {
		sec_protocol_options_t s = nw_tls_copy_sec_protocol_options(o);
		sec_protocol_options_set_tls_server_name(s, name);
		sec_protocol_options_add_tls_application_protocol(s, "h2");
		sec_protocol_options_add_tls_application_protocol(s, "http/1.1");
		if (pinned) // 测试用自签证书，按指纹认
			sec_protocol_options_set_verify_block(s, ^(sec_protocol_metadata_t m, sec_trust_t st, sec_protocol_verify_complete_t done) {
				SecTrustRef trust = sec_trust_copy_ref(st);
				CFArrayRef chain = SecTrustCopyCertificateChain(trust);
				bool ok = false;
				if (chain && CFArrayGetCount(chain) > 0) {
					CFDataRef d = SecCertificateCopyData((SecCertificateRef)CFArrayGetValueAtIndex(chain, 0));
					uint8_t sum[32];
					CC_SHA256(CFDataGetBytePtr(d), (CC_LONG)CFDataGetLength(d), sum);
					ok = memcmp(sum, t->pin, 32) == 0;
					CFRelease(d);
				}
				if (chain) CFRelease(chain);
				CFRelease(trust);
				done(ok);
			}, queue());
		sec_release(s);
	}, ^(nw_protocol_options_t o) {
		nw_tcp_options_set_no_delay(o, true);
		nw_tcp_options_set_enable_keepalive(o, false);
		nw_tcp_options_set_connection_timeout(o, 10);
	});
	nw_parameters_set_prefer_no_proxy(p, true);
	nw_endpoint_t e = nw_endpoint_create_host(host, port);
	t->c = nw_connection_create(e, p);
	nw_release(e);
	nw_release(p);
	nw_connection_set_queue(t->c, queue());
	nw_connection_set_state_changed_handler(t->c, ^(nw_connection_state_t s, nw_error_t err) {
		int code = err ? nw_error_get_error_code(err) : 0;
		switch (s) {
		case nw_connection_state_ready: {
			nw_protocol_definition_t def = nw_protocol_copy_tls_definition();
			nw_protocol_metadata_t m = nw_connection_copy_protocol_metadata(t->c, def);
			const char *alpn = NULL;
			sec_protocol_metadata_t sm = m ? nw_tls_copy_sec_protocol_metadata(m) : NULL;
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations" // 新接口只有较新的系统才有
			if (sm) alpn = sec_protocol_metadata_get_negotiated_protocol(sm);
#pragma clang diagnostic pop
			tsState(t->h, alpn && strcmp(alpn, "h2") == 0 ? 0 : 2, 0);
			if (sm) sec_release(sm);
			if (m) nw_release(m);
			nw_release(def);
			break;
		}
		case nw_connection_state_waiting: // 网络不通时系统会一直等，这里直接算失败
		case nw_connection_state_failed:
			tsState(t->h, 1, code);
			break;
		case nw_connection_state_cancelled:
			// 等所有收发都回来了再说结束，之后就可以放心释放
			dispatch_group_notify(t->busy, queue(), ^{ tsState(t->h, 3, 0); });
			break;
		default:
			break;
		}
	});
	nw_connection_start(t->c);
	return t;
}

void ts_receive(ts_conn *t) {
	dispatch_group_enter(t->busy);
	nw_connection_receive(t->c, 1, (uint32_t)t->room, ^(dispatch_data_t d, nw_content_context_t ctx, bool complete, nw_error_t err) {
		__block size_t n = 0;
		if (d) dispatch_data_apply(d, ^bool(dispatch_data_t r, size_t off, const void *b, size_t len) {
			memcpy(t->buf + off, b, len);
			n = off + len;
			return true;
		});
		tsRead(t->h, (int)n, err ? abs(nw_error_get_error_code(err)) : n == 0 && complete ? -1 : 0);
		dispatch_group_leave(t->busy);
	});
}

void *ts_buffer(ts_conn *t) { return t->buf; }

void ts_send(ts_conn *t, const void *p, size_t n) {
	dispatch_data_t d = dispatch_data_create(p, n, queue(), DISPATCH_DATA_DESTRUCTOR_DEFAULT);
	dispatch_group_enter(t->busy);
	nw_connection_send(t->c, d, NW_CONNECTION_DEFAULT_MESSAGE_CONTEXT, false, ^(nw_error_t err) {
		tsSent(t->h, err ? 1 : 0);
		dispatch_group_leave(t->busy);
	});
	dispatch_release(d);
}

int ts_lossy(ts_conn *t) {
	struct stats *s = t->s;
	if (t->report) {
		atomic_fetch_add(&s->refs, 1);
		nw_data_transfer_report_collect(t->report, queue(), ^(nw_data_transfer_report_t r) {
			atomic_fetch_add(&s->in, nw_data_transfer_report_get_received_transport_byte_count(r, NW_ALL_PATHS));
			atomic_fetch_add(&s->gap, nw_data_transfer_report_get_received_transport_out_of_order_byte_count(r, NW_ALL_PATHS));
			atomic_fetch_add(&s->out, nw_data_transfer_report_get_sent_transport_byte_count(r, NW_ALL_PATHS));
			atomic_fetch_add(&s->again, nw_data_transfer_report_get_sent_transport_retransmitted_byte_count(r, NW_ALL_PATHS));
			drop(s);
		});
		nw_release(t->report);
	}
	t->report = nw_connection_create_new_data_transfer_report(t->c);
	unsigned long long in = s->in, gap = s->gap, out = s->out, again = s->again;
	return (gap > 2800 && gap * 50 > in) || (again > 2800 && again * 50 > out);
}

void ts_cancel(ts_conn *t) { nw_connection_force_cancel(t->c); }

void ts_free(ts_conn *t) {
	if (t->report) nw_release(t->report);
	drop(t->s);
	nw_release(t->c);
	dispatch_release(t->busy);
	free(t->buf);
	free(t);
}
