//go:build e2e

package e2e

import (
	"testing"
	"time"
)

// TestWitnessLostHelpers checks WitnessLostWhileLeading's reading of
// Patroni's log without containers, on the lines of its demotion in d45-auto.
func TestWitnessLostHelpers(t *testing.T) {
	lines := []string{
		`2026-12-20T16:42:26.867000000-05:00 2026-12-20 21:42:26,867 INFO: Lock owner: node-a; I am node-a`,
		`2026-12-20T16:42:30.207157591-05:00 2026-12-20 21:42:30,206 ERROR: Request to server https://site-a.e2e:2379 failed: ReadTimeoutError("HTTPSConnectionPool(host='site-a.e2e', port=2379): Read timed out. (read timeout=3.3330595523196584)")`,
		`2026-12-20T16:42:30.207200000-05:00 2026-12-20 21:42:30,206 INFO: Retrying on https://site-b.e2e:2379`,
		`2026-12-20T16:42:33.544192719-05:00 2026-12-20 21:42:33,543 ERROR: Request to server https://site-b.e2e:2379 failed: ReadTimeoutError("HTTPSConnectionPool(host='site-b.e2e', port=2379): Read timed out. (read timeout=3.3300097073273114)")`,
		`2026-12-20T16:42:36.883780079-05:00 2026-12-20 21:42:36,881 ERROR: Request to server https://site-w.e2e:2379 failed: MaxRetryError("HTTPSConnectionPool(host='site-w.e2e', port=2379): Max retries exceeded with url: /v3/lease/keepalive (Caused by ConnectTimeoutError(<HTTPSConnection(host='site-w.e2e', port=2379)>, 'Connection to site-w.e2e timed out. (connect timeout=3.33)'))")`,
		`2026-12-20T16:42:36.894500000-05:00 2026-12-20 21:42:36,894 ERROR: Error communicating with DCS`,
		`2026-12-20T16:42:36.896291993-05:00 2026-12-20 21:42:36,896 INFO: demoting self because DCS is not accessible and I was a leader`,
		`2026-12-20T16:42:36.897000000-05:00 2026-12-20 21:42:36,897 ERROR: Failed to get list of machines from https://site-b.e2e:2379/v3: ProtocolError('Connection aborted.', BrokenPipeError(32, 'Broken pipe'))`,
		`2026-12-20T16:42:39.679000000-05:00 2026-12-20 21:42:39,679 INFO: demoted self because DCS is not accessible and I was a leader`,
		`2026-12-20T16:42:39.791000000-05:00 2026-12-20 21:42:39,791 INFO: promoted self to leader because I had the session lock`,
		`2026-12-20T16:42:40.000000000-05:00 2026-12-20 21:42:40,000 ERROR: Request to server https://site-a.e2e:2379 failed: ProtocolError('Connection aborted.', BrokenPipeError(32, 'Broken pipe'))`,
		`not a log line`,
	}
	t0, err := time.Parse(time.RFC3339Nano, "2026-12-20T16:42:26.567000000-05:00")
	if err != nil {
		t.Fatal(err)
	}
	want := "+3.640s site-a.e2e read timeout, +6.977s site-b.e2e read timeout, +10.317s site-w.e2e connect timeout, " +
		"+10.328s gives up on the store, +10.329s demotes, +13.112s demoted, +13.224s promotes, +13.433s site-a.e2e ProtocolError"
	if got := storeTries(lines, t0); got != want {
		t.Errorf("storeTries:\n got %s\nwant %s", got, want)
	}
	if got := storeTries(nil, t0); got != "no failed request, demotion or promotion logged" {
		t.Errorf("storeTries(nil) = %q", got)
	}
}
