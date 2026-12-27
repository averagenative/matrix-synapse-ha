package filesync

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// The switchover's final sync is tried again only when ssh could not
// resolve the peer's name for a reason the resolver calls temporary
// (ErrNameTemporary, D55): ssh never connected, so nothing reached the
// peer. Everything else, an authentication failure and a refused push
// included, is not marked, and the error text stays rsync's.
func TestTemporaryNameFailureIsMarked(t *testing.T) {
	const rsyncTail = "\r\nrsync: connection unexpectedly closed (0 bytes received so far) [sender]\n" +
		"rsync error: unexplained error (code 255) at io.c(232) [sender=3.4.1]\n"
	for _, tt := range []struct {
		name   string
		target string
		code   int
		out    string
		want   bool
	}{
		{"musl, no answer in time (CI)", "site-b.e2e:2222", 255, "ssh: Could not resolve hostname site-b.e2e: Try again" + rsyncTail, true},
		{"glibc, temporary failure", "site-b.e2e:2222", 255, "ssh: Could not resolve hostname site-b.e2e: Temporary failure in name resolution" + rsyncTail, true},
		{"ssh prints the name in lower case", "Site-B.e2e:2222", 255, "ssh: Could not resolve hostname site-b.e2e: Try again\n", true},
		{"musl, the name does not exist", "site-b.e2e:2222", 255, "ssh: Could not resolve hostname site-b.e2e: Name does not resolve" + rsyncTail, false},
		{"glibc, the name does not exist", "site-b.e2e:2222", 255, "ssh: Could not resolve hostname site-b.e2e: Name or service not known" + rsyncTail, false},
		{"a non-recoverable resolver failure", "site-b.e2e:2222", 255, "ssh: Could not resolve hostname site-b.e2e: Non-recoverable error" + rsyncTail, false},
		{"another host", "site-b.e2e:2222", 255, "ssh: Could not resolve hostname proxy.example: Try again" + rsyncTail, false},
		{"authentication refused", "site-b.e2e:2222", 255, "root@site-b.e2e: Permission denied (publickey)." + rsyncTail, false},
		{"host key changed", "site-b.e2e:2222", 255, "Host key verification failed." + rsyncTail, false},
		{"connection refused", "site-b.e2e:2222", 255, "ssh: connect to host site-b.e2e port 2222: Connection refused" + rsyncTail, false},
		{"connection timed out", "site-b.e2e:2222", 255, "ssh: connect to host site-b.e2e port 2222: Connection timed out" + rsyncTail, false},
		{"the text without ssh's exit code", "site-b.e2e:2222", 12, "ssh: Could not resolve hostname site-b.e2e: Try again\n", false},
		{"a push rrsync refused", "site-b.e2e:2222", 1, "rrsync error: option --delete-after has been disabled on this server\n", false},
		{"an rsync error", "site-b.e2e:2222", 23, "rsync: [sender] change_dir \"/data/media_store\" failed: No such file or directory (2)\n", false},
		{"the text quoted in another line", "site-b.e2e:2222", 255, "debug: ssh: Could not resolve hostname site-b.e2e: Try again later\n", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, func(o *Options) { o.Target = tt.target })
			e.f.reply = func(call, int) (int, string, error) { return tt.code, tt.out, nil }
			err := e.s.Cycle(context.Background())
			if err == nil {
				t.Fatal("no error")
			}
			if got := errors.Is(err, ErrNameTemporary); got != tt.want {
				t.Errorf("errors.Is(err, ErrNameTemporary) = %v, want %v: %v", got, tt.want, err)
			}
			if !strings.HasPrefix(err.Error(), "config sync: rsync exited with code ") || !strings.Contains(err.Error(), strings.TrimSpace(strings.SplitN(tt.out, "\n", 2)[0])) {
				t.Errorf("the error text is not rsync's: %v", err)
			}
			if n := len(e.f.all()); n != 1 {
				t.Errorf("rsync ran %d times, want once: the syncer itself does not retry", n)
			}
		})
	}

	// The media set is marked the same way.
	e := newEnv(t, func(o *Options) { o.Target = "site-b.e2e:2222" })
	e.f.reply = func(c call, _ int) (int, string, error) {
		if contains(sources(c), "media_store") {
			return 255, "ssh: Could not resolve hostname site-b.e2e: Try again\n", nil
		}
		return 0, "", nil
	}
	if err := e.s.Cycle(context.Background()); !errors.Is(err, ErrNameTemporary) || !strings.HasPrefix(err.Error(), "media sync: ") {
		t.Fatalf("err = %v", err)
	}
}
