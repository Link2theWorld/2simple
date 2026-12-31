#include <Network/Network.h>
#include <Security/Security.h>

#ifdef TS_TEST_CA
void ts_test_ca(sec_protocol_options_t s, dispatch_queue_t q);
#else
#define ts_test_ca(s, q)
#endif
