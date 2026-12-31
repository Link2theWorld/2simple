//go:build testca && appletls && darwin

#include "testca_apple.h"
#include <stdio.h>
#include <stdlib.h>

// 见 testca.go。只换信任的机构，其余照系统的规矩核对。
void ts_test_ca(sec_protocol_options_t s, dispatch_queue_t q) {
	const char *path = getenv("TS_TEST_CA");
	FILE *f = path ? fopen(path, "rb") : NULL;
	if (!f) return;
	UInt8 b[8192];
	CFIndex n = (CFIndex)fread(b, 1, sizeof b, f);
	fclose(f);
	CFDataRef d = CFDataCreate(NULL, b, n);
	SecCertificateRef ca = SecCertificateCreateWithData(NULL, d);
	CFRelease(d);
	if (!ca) return;
	CFArrayRef all = CFArrayCreate(NULL, (const void **)&ca, 1, &kCFTypeArrayCallBacks);
	CFRelease(ca);
	sec_protocol_options_set_verify_block(s, ^(sec_protocol_metadata_t m, sec_trust_t st, sec_protocol_verify_complete_t done) {
		SecTrustRef t = sec_trust_copy_ref(st);
		SecTrustSetAnchorCertificates(t, all);
		bool ok = SecTrustEvaluateWithError(t, NULL);
		CFRelease(t);
		done(ok);
	}, q);
}
