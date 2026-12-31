//go:build appletls && darwin

#include "quic_apple.h"
#include <CommonCrypto/CommonDigest.h>
#include <Network/Network.h>
#include <Security/Security.h>
#include <string.h>

extern void tqState(uintptr_t h, int state, int code);
extern void tqRead(uintptr_t h, int n, int end);
extern void tqSent(uintptr_t h, int code);
extern void tqStreamGone(uintptr_t h, int final);

struct tq_conn {
	nw_connection_group_t g;
	uintptr_t h;
	uint8_t pin[32];
};

struct tq_stream {
	nw_connection_t c;
	uintptr_t h;
	dispatch_data_t got;
	dispatch_group_t busy;
};

static dispatch_queue_t queue(void) {
	static dispatch_queue_t q;
	static dispatch_once_t once;
	dispatch_once(&once, ^{ q = dispatch_queue_create("ts.quic", DISPATCH_QUEUE_SERIAL); });
	return q;
}

// 服务端开的流都是控制用的，收到什么都扔掉。
static void discard(nw_connection_t c) {
	nw_connection_receive(c, 1, 4096, ^(dispatch_data_t d, nw_content_context_t ctx, bool complete, nw_error_t err) {
		if (err || (complete && !d)) {
			nw_connection_cancel(c);
			return;
		}
		discard(c);
	});
}

tq_conn *tq_open(const char *host, const char *port, const char *name, const uint8_t *pin, uintptr_t h) {
	tq_conn *t = calloc(1, sizeof *t);
	t->h = h;
	bool pinned = pin != NULL;
	if (pinned) memcpy(t->pin, pin, 32);
	nw_parameters_t p = nw_parameters_create_quic(^(nw_protocol_options_t o) {
		nw_quic_add_tls_application_protocol(o, "h3");
		// 这两项和系统的网页组件一样，其余的本来就一样
		nw_quic_set_idle_timeout(o, 300000);
		nw_quic_set_initial_max_streams_bidirectional(o, 0);
		sec_protocol_options_t s = nw_quic_copy_sec_protocol_options(o);
		sec_protocol_options_set_tls_server_name(s, name);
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
	});
	nw_parameters_set_prefer_no_proxy(p, true);
	nw_endpoint_t e = nw_endpoint_create_host(host, port);
	nw_group_descriptor_t d = nw_group_descriptor_create_multiplex(e);
	t->g = nw_connection_group_create(d, p);
	nw_release(d);
	nw_release(e);
	nw_release(p);
	nw_connection_group_set_queue(t->g, queue());
	nw_connection_group_set_state_changed_handler(t->g, ^(nw_connection_group_state_t s, nw_error_t err) {
		int code = err ? nw_error_get_error_code(err) : 0;
		switch (s) {
		case nw_connection_group_state_ready:
			tqState(t->h, 0, 0);
			break;
		case nw_connection_group_state_waiting: // 刚开始总会报一次没有错误的等待；有错误就是网络不通，系统会一直等，这里直接算失败
			if (code == 0) break;
			// fallthrough
		case nw_connection_group_state_failed:
			tqState(t->h, 1, code);
			break;
		case nw_connection_group_state_cancelled:
			tqState(t->h, 3, 0);
			break;
		default:
			break;
		}
	});
	nw_connection_group_set_new_connection_handler(t->g, ^(nw_connection_t c) {
		nw_connection_set_queue(c, queue());
		nw_connection_start(c);
		discard(c);
	});
	nw_connection_group_start(t->g);
	return t;
}

void tq_close(tq_conn *t) { nw_connection_group_cancel(t->g); }

void tq_free(tq_conn *t) {
	nw_release(t->g);
	free(t);
}

tq_stream *tq_stream_open(tq_conn *t, int uni, uintptr_t h) {
	nw_protocol_options_t o = NULL;
	if (uni) {
		o = nw_quic_create_options();
		nw_quic_set_stream_is_unidirectional(o, true);
	}
	nw_connection_t c = nw_connection_group_extract_connection(t->g, NULL, o);
	if (o) nw_release(o);
	if (!c) return NULL;
	tq_stream *s = calloc(1, sizeof *s);
	s->c = c;
	s->h = h;
	s->busy = dispatch_group_create();
	nw_connection_set_queue(c, queue());
	nw_connection_set_state_changed_handler(c, ^(nw_connection_state_t st, nw_error_t err) {
		if (st == nw_connection_state_failed || st == nw_connection_state_waiting)
			tqStreamGone(s->h, 0);
		else if (st == nw_connection_state_cancelled) // 等所有收发都回来了，之后就可以放心释放
			dispatch_group_notify(s->busy, queue(), ^{ tqStreamGone(s->h, 1); });
	});
	nw_connection_start(c);
	return s;
}

void tq_receive(tq_stream *s, uint32_t most) {
	dispatch_group_enter(s->busy);
	nw_connection_receive(s->c, 1, most, ^(dispatch_data_t d, nw_content_context_t ctx, bool complete, nw_error_t err) {
		if (d) dispatch_retain(d);
		s->got = d;
		bool end = complete && (!ctx || nw_content_context_get_is_final(ctx));
		tqRead(s->h, d ? (int)dispatch_data_get_size(d) : 0, err ? 2 : end ? 1 : 0);
		dispatch_group_leave(s->busy);
	});
}

void tq_take(tq_stream *s, void *p, size_t off, size_t n) {
	dispatch_data_apply(s->got, ^bool(dispatch_data_t r, size_t at, const void *b, size_t len) {
		size_t from = at > off ? at : off, to = at + len < off + n ? at + len : off + n;
		if (from < to) memcpy((char *)p + (from - off), (const char *)b + (from - at), to - from);
		return at + len < off + n;
	});
}

void tq_done(tq_stream *s) {
	if (s->got) dispatch_release(s->got);
	s->got = NULL;
}

void tq_send(tq_stream *s, const void *p, size_t n, int last) {
	dispatch_data_t d = dispatch_data_create(p, n, queue(), DISPATCH_DATA_DESTRUCTOR_DEFAULT);
	dispatch_group_enter(s->busy);
	nw_connection_send(s->c, d, NW_CONNECTION_DEFAULT_STREAM_CONTEXT, last, ^(nw_error_t err) {
		tqSent(s->h, err ? 1 : 0);
		dispatch_group_leave(s->busy);
	});
	dispatch_release(d);
}

void tq_cancel(tq_stream *s, int hard) {
	if (hard) {
		nw_protocol_definition_t def = nw_protocol_copy_quic_definition();
		nw_protocol_metadata_t m = nw_connection_copy_protocol_metadata(s->c, def);
		if (m) {
			nw_quic_set_stream_application_error(m, 0x10c);
			nw_release(m);
		}
		nw_release(def);
		nw_connection_force_cancel(s->c);
	} else {
		nw_connection_cancel(s->c);
	}
}

void tq_stream_free(tq_stream *s) {
	tq_done(s);
	nw_release(s->c);
	dispatch_release(s->busy);
	free(s);
}
