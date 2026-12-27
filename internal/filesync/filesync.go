// Package filesync pushes Synapse's files from the leader to the standby.
//
// It runs the local rsync binary over SSH to the peer's sshd sidecar
// container, which mounts the same volume at the same path. Every synced
// path lives under one sync root, so the destination of a file is simply its
// path relative to the root, and the sidecar's forced command (rrsync) can
// confine the key to that root.
//
// A cycle syncs the small configuration set (signing key, homeserver.yaml,
// log config, appservice registrations) before the large media store, so a
// standby always holds what it needs to start Synapse even when the media
// transfer is cut short.
//
// Deletions propagate, which makes two guards essential. A sentinel file in
// the root proves the volume is mounted: without it nothing runs, so an
// unmounted volume cannot empty the standby. And a deletion limit is checked
// with an rsync dry run before the real transfer, so a cycle that would
// delete too much deletes nothing at all (rsync alone would delete up to the
// limit before stopping). The dry run also names the files the transfer
// will delete, and they are logged. For a while after a node that served
// starts taking pushes again, it keeps what they delete (rescue.go, D42).
package filesync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultRoot is the sync root when Options.Root is empty.
	DefaultRoot = "/data"
	// SentinelName is the file that must exist directly under the root on
	// the source for a sync to run.
	SentinelName = ".synha-root"

	rsyncTimeoutSeconds = 60
	// exitVanished is rsync's "some files vanished before transfer", which
	// is normal while syncing a live media store.
	exitVanished = 24
	// exitMaxDelete is rsync's "the --max-delete limit stopped deletions".
	exitMaxDelete = 25
	// maxOutputInError bounds how much rsync output goes into an error.
	maxOutputInError = 1024
)

var (
	// ErrAlreadyRunning is returned when a sync is started while another is
	// in progress. Callers that need the sync to happen (a switchover) must
	// stop the loop first; waiting would hide a stuck transfer.
	ErrAlreadyRunning = errors.New("a sync is already running")
	// ErrMaxDelete means the deletion limit was hit.
	ErrMaxDelete = errors.New("deletion limit exceeded")
	// ErrNoSentinel means the sync root does not carry the sentinel file,
	// so the volume may not be mounted.
	ErrNoSentinel = errors.New("sync root sentinel is missing")
	// ErrNameTemporary marks an rsync failure in which ssh could not
	// resolve the peer's name and the resolver called the failure temporary
	// (EAI_AGAIN): ssh never connected, so nothing reached the peer. The
	// error's text is rsync's, unchanged; errors.Is finds this.
	ErrNameTemporary = errors.New("the peer's name did not resolve, a temporary failure")
)

// exitSSH is the exit code rsync passes on when ssh failed (ssh's 255).
const exitSSH = 255

// tempResolveError is an rsync error that ErrNameTemporary matches.
type tempResolveError struct{ msg string }

func (e tempResolveError) Error() string        { return e.msg }
func (e tempResolveError) Is(target error) bool { return target == ErrNameTemporary }

// nameTemporary reports whether rsync's output shows ssh failing to resolve
// the host for a reason the resolver calls temporary: getaddrinfo's
// EAI_AGAIN, which ssh prints as "ssh: Could not resolve hostname HOST: "
// and gai_strerror's text, "Try again" from musl (the Alpine agent image)
// and "Temporary failure in name resolution" from glibc. musl gives it when
// no server answered within its timeout (5 s by default) or one answered
// SERVFAIL. A name that does not exist ("Name does not resolve", "Name or
// service not known") and every other ssh failure are not temporary.
func nameTemporary(host, out string) bool {
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		rest, ok := strings.CutPrefix(line, "ssh: Could not resolve hostname ")
		if !ok {
			continue
		}
		// ssh prints at most 100 characters of the name.
		name, why, ok := strings.Cut(rest, ": ")
		if !ok || !strings.HasPrefix(strings.ToLower(host), strings.ToLower(name)) {
			continue
		}
		if why == "Try again" || why == "Temporary failure in name resolution" {
			return true
		}
	}
	return false
}

// leaderCheckEvery is how often a running cycle re-checks leadership.
var leaderCheckEvery = time.Second

// RunFunc runs a command in dir. It returns the exit code and combined
// output. The error is non-nil only when the command could not be run or
// was killed; a non-zero exit is reported through exitCode.
type RunFunc func(ctx context.Context, dir string, name string, args ...string) (exitCode int, output string, err error)

// Options configure a Syncer.
type Options struct {
	// Root is the sync root, default "/data". Every other path must be
	// strictly inside it.
	Root string
	// ConfigPaths are files or directories synced first.
	ConfigPaths []string
	// MediaPath is the media store directory, synced second.
	MediaPath string
	// Target is "host:port" of the peer's sshd sidecar.
	Target string
	// KeyFile is the private key; KnownHostsFile pins the peer's host key.
	KeyFile, KnownHostsFile string
	// MaxDelete is the most files one sync may delete; zero allows none.
	MaxDelete int
	Logger    *slog.Logger
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Run executes commands; nil means os/exec.
	Run RunFunc
}

// Status is what the syncer last observed.
type Status struct {
	// Since is when the syncer was created; staleness of a set that has
	// never succeeded is measured from here.
	Since             time.Time
	LastConfigSuccess time.Time
	LastMediaSuccess  time.Time
	// LastError is the most recent unresolved failure: a set's error is
	// cleared when that set next succeeds.
	LastError   string
	LastErrorAt time.Time
	Running     bool
}

// Warning returns "" while both sets have synced within warnAfter, else a
// message naming the last success of each set and the latest error.
func (s Status) Warning(now time.Time, warnAfter time.Duration) string {
	cfgStale := now.Sub(latest(s.LastConfigSuccess, s.Since)) > warnAfter
	medStale := now.Sub(latest(s.LastMediaSuccess, s.Since)) > warnAfter
	if !cfgStale && !medStale {
		return ""
	}
	var b strings.Builder
	b.WriteString("file sync is behind: ")
	b.WriteString("config last synced " + describe(s.LastConfigSuccess))
	b.WriteString(", media last synced " + describe(s.LastMediaSuccess))
	if s.LastError != "" {
		fmt.Fprintf(&b, "; latest error at %s: %s", s.LastErrorAt.UTC().Format(time.RFC3339), s.LastError)
	}
	return b.String()
}

func latest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func describe(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return t.UTC().Format(time.RFC3339)
}

// Syncer pushes files to the peer.
type Syncer struct {
	root      string
	config    []string // relative to root
	media     string   // relative to root
	host      string
	port      string
	key, kh   string
	maxDelete int
	log       *slog.Logger
	now       func() time.Time
	run       RunFunc

	busy sync.Mutex // held for the duration of a sync

	mu        sync.Mutex // guards the fields below
	since     time.Time
	cfgOK     time.Time
	mediaOK   time.Time
	cfgErr    errRecord
	mediaErr  errRecord
	runningNo int
}

type errRecord struct {
	msg string
	at  time.Time
}

// New validates o and returns a Syncer.
func New(o Options) (*Syncer, error) {
	root := o.Root
	if root == "" {
		root = DefaultRoot
	}
	if !filepath.IsAbs(root) {
		return nil, fmt.Errorf("sync root %q is not absolute", root)
	}
	root = filepath.Clean(root)

	s := &Syncer{root: root, maxDelete: o.MaxDelete, log: o.Logger, now: o.Now, run: o.Run}
	if s.log == nil {
		s.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.run == nil {
		s.run = execRun
	}
	if o.MaxDelete < 0 {
		return nil, fmt.Errorf("max delete %d is negative", o.MaxDelete)
	}
	if len(o.ConfigPaths) == 0 {
		return nil, errors.New("no config paths to sync")
	}
	for _, p := range o.ConfigPaths {
		rel, err := relUnder(root, p)
		if err != nil {
			return nil, fmt.Errorf("config path: %w", err)
		}
		s.config = append(s.config, rel)
	}
	if o.MediaPath == "" {
		return nil, errors.New("no media path to sync")
	}
	rel, err := relUnder(root, o.MediaPath)
	if err != nil {
		return nil, fmt.Errorf("media path: %w", err)
	}
	s.media = rel

	host, port, err := net.SplitHostPort(o.Target)
	if err != nil {
		return nil, fmt.Errorf("target %q is not host:port: %w", o.Target, err)
	}
	if n, perr := strconv.Atoi(port); perr != nil || n < 1 || n > 65535 {
		return nil, fmt.Errorf("target %q has an invalid port", o.Target)
	}
	if host == "" || strings.HasPrefix(host, "-") || strings.ContainsAny(host, " \t\n'\"\\@") {
		return nil, fmt.Errorf("target %q has an invalid host", o.Target)
	}
	s.host, s.port = host, port
	// rsync splits the -e command on spaces, so these cannot be quoted.
	for name, v := range map[string]string{"key file": o.KeyFile, "known hosts file": o.KnownHostsFile} {
		if v == "" {
			return nil, fmt.Errorf("%s is not set", name)
		}
		if strings.ContainsAny(v, " \t\n'\"\\") {
			return nil, fmt.Errorf("%s %q must not contain spaces or quotes", name, v)
		}
	}
	s.key, s.kh = o.KeyFile, o.KnownHostsFile
	s.since = s.now()
	return s, nil
}

// relUnder returns p relative to root, requiring it to be strictly inside.
// The check is lexical: the path is cleaned first, so ".." cannot escape.
func relUnder(root, p string) (string, error) {
	if !filepath.IsAbs(p) {
		return "", fmt.Errorf("%q is not absolute", p)
	}
	rel, err := filepath.Rel(root, filepath.Clean(p))
	if err != nil {
		return "", fmt.Errorf("%q is outside the sync root %s", p, root)
	}
	if rel == "." {
		return "", fmt.Errorf("%q is the sync root itself, not a path inside it", p)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%q is outside the sync root %s", p, root)
	}
	// D42: the rescue dir is never pushed (and so never deleted or backed
	// up into by a push). Its only parent in the root is the root itself,
	// refused above.
	if first, _, _ := strings.Cut(rel, string(filepath.Separator)); first == RescueDirName {
		return "", fmt.Errorf("%q is in the rescue dir %s, which is never synced", p, filepath.Join(root, RescueDirName))
	}
	// A colon would make rsync read the source as a remote host.
	if strings.Contains(rel, ":") {
		return "", fmt.Errorf("%q contains a colon", p)
	}
	return rel, nil
}

// SyncConfig syncs the configuration set. It returns ErrAlreadyRunning when
// another sync is in progress.
func (s *Syncer) SyncConfig(ctx context.Context) error {
	if !s.busy.TryLock() {
		return ErrAlreadyRunning
	}
	defer s.busy.Unlock()
	s.setRunning(1)
	defer s.setRunning(-1)
	return s.syncConfig(ctx)
}

// SyncMedia syncs the media store. It returns ErrAlreadyRunning when
// another sync is in progress.
func (s *Syncer) SyncMedia(ctx context.Context) error {
	if !s.busy.TryLock() {
		return ErrAlreadyRunning
	}
	defer s.busy.Unlock()
	s.setRunning(1)
	defer s.setRunning(-1)
	return s.syncMedia(ctx)
}

// Cycle syncs the configuration set, then the media store. A configuration
// failure stops the cycle: the media store is not attempted.
func (s *Syncer) Cycle(ctx context.Context) error {
	if !s.busy.TryLock() {
		return ErrAlreadyRunning
	}
	defer s.busy.Unlock()
	s.setRunning(1)
	defer s.setRunning(-1)
	if err := s.syncConfig(ctx); err != nil {
		return err
	}
	return s.syncMedia(ctx)
}

func (s *Syncer) setRunning(d int) {
	s.mu.Lock()
	s.runningNo += d
	s.mu.Unlock()
}

func (s *Syncer) syncConfig(ctx context.Context) error {
	err := s.checkSources(s.config, false)
	if err == nil {
		err = s.push(ctx, "config", s.config)
	}
	s.record(&s.cfgOK, &s.cfgErr, err)
	if err != nil {
		return fmt.Errorf("config sync: %w", err)
	}
	return nil
}

func (s *Syncer) syncMedia(ctx context.Context) error {
	err := s.checkSources([]string{s.media}, true)
	if err == nil {
		err = s.push(ctx, "media", []string{s.media})
	}
	s.record(&s.mediaOK, &s.mediaErr, err)
	if err != nil {
		return fmt.Errorf("media sync: %w", err)
	}
	return nil
}

func (s *Syncer) record(ok *time.Time, e *errRecord, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		*ok = s.now()
		*e = errRecord{}
		return
	}
	if errors.Is(err, context.Canceled) {
		return // a stop is not a failure
	}
	*e = errRecord{msg: err.Error(), at: s.now()}
}

// checkSources verifies, without touching the peer, that the volume is
// mounted and the sources exist. Doing this before rsync runs is what keeps
// a missing source from being propagated as a deletion.
func (s *Syncer) checkSources(rel []string, wantDir bool) error {
	fi, err := os.Stat(filepath.Join(s.root, SentinelName))
	if err != nil || !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: %s not found; is the volume mounted? (synha init or join creates it)",
			ErrNoSentinel, filepath.Join(s.root, SentinelName))
	}
	for _, r := range rel {
		p := filepath.Join(s.root, r)
		fi, err := os.Stat(p)
		if err != nil {
			return fmt.Errorf("source %s: %w", p, err)
		}
		if wantDir && !fi.IsDir() {
			return fmt.Errorf("source %s is not a directory", p)
		}
	}
	return nil
}

// push runs the deletion-limit dry run, then the real transfer. The files
// the dry run says the transfer deletes on the other node are logged.
func (s *Syncer) push(ctx context.Context, set string, sources []string) error {
	out, err := s.rsync(ctx, sources, true)
	if err != nil {
		return err
	}
	if del := deletions(out); len(del) > 0 {
		shown := del
		if len(shown) > maxDeletionsLogged {
			shown = shown[:maxDeletionsLogged]
		}
		s.log.Info("this push deletes files on the other node", "set", set, "count", len(del),
			"files", strings.Join(shown, " "), "not_shown", len(del)-len(shown))
	}
	_, err = s.rsync(ctx, sources, false)
	return err
}

// maxDeletionsLogged bounds the names one push's deletion log carries.
const maxDeletionsLogged = 50

// deletions returns the names rsync's --info=del lines report deleted
// ("deleting NAME"; a directory's name ends in a slash).
func deletions(out string) []string {
	var del []string
	for _, line := range strings.Split(out, "\n") {
		if name, ok := strings.CutPrefix(strings.TrimRight(line, "\r"), "deleting "); ok && name != "" {
			del = append(del, name)
		}
	}
	return del
}

// rsync runs one transfer and returns its output.
func (s *Syncer) rsync(ctx context.Context, sources []string, dry bool) (string, error) {
	args := s.args(sources, dry)
	code, out, err := s.run(ctx, s.root, "rsync", args...)
	if err != nil {
		if ctx.Err() != nil {
			return out, fmt.Errorf("rsync stopped: %w", ctx.Err())
		}
		return out, fmt.Errorf("run rsync: %w", err)
	}
	switch code {
	case 0:
		return out, nil
	case exitVanished:
		s.log.Debug("rsync: some source files vanished during transfer")
		return out, nil
	case exitMaxDelete:
		if dry {
			return out, fmt.Errorf("more than %d files would be deleted on the standby; nothing was deleted: %w",
				s.maxDelete, ErrMaxDelete)
		}
		return out, fmt.Errorf("stopped deleting at the limit of %d files: %w", s.maxDelete, ErrMaxDelete)
	case exitSSH:
		if nameTemporary(s.host, out) {
			return out, tempResolveError{fmt.Sprintf("rsync exited with code %d: %s", code, tail(out))}
		}
	}
	return out, fmt.Errorf("rsync exited with code %d: %s", code, tail(out))
}

func tail(out string) string {
	out = strings.TrimSpace(out)
	if len(out) > maxOutputInError {
		out = "..." + out[len(out)-maxOutputInError:]
	}
	return out
}

// args builds the rsync command line. Sources are relative to the root
// (the working directory) and --relative recreates them at the same place
// under the sidecar's root.
func (s *Syncer) args(sources []string, dry bool) []string {
	ssh := strings.Join([]string{
		"ssh", "-i", s.key, "-p", s.port,
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + s.kh,
		"-o", "ConnectTimeout=10",
	}, " ")
	a := []string{
		"-a", "-H", "--numeric-ids", "--relative", "--partial",
		"--timeout=" + strconv.Itoa(rsyncTimeoutSeconds),
		"--delete-after", "--max-delete=" + strconv.Itoa(s.maxDelete),
		// D42: anchored at the root of the transfer, so it matches the
		// rescue dir only. The pushed paths never include it (relUnder);
		// this keeps even a push of the whole root from sending it, and so
		// from deleting it or backing up into it on the other node.
		"--exclude=/" + RescueDirName,
		"-e", ssh,
	}
	if dry {
		// The dry run names what the transfer deletes (push logs it).
		a = append(a, "--dry-run", "--info=del")
	}
	a = append(a, "--")
	a = append(a, sources...)
	host := s.host
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return append(a, "root@"+host+":./")
}

// Status returns a snapshot of the syncer's state.
func (s *Syncer) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Status{
		Since:             s.since,
		LastConfigSuccess: s.cfgOK,
		LastMediaSuccess:  s.mediaOK,
		Running:           s.runningNo > 0,
	}
	e := s.cfgErr
	if s.mediaErr.msg != "" && (e.msg == "" || s.mediaErr.at.After(e.at)) {
		e = s.mediaErr
	}
	st.LastError, st.LastErrorAt = e.msg, e.at
	return st
}

// Loop runs a cycle every interval while isLeader reports true, and returns
// when ctx ends. Cycles run one at a time on this goroutine, so they never
// overlap; ticks that fall during a long cycle are dropped. A cycle in
// progress is cancelled when isLeader turns false, so a demoted node stops
// pushing at once rather than overwriting the new leader's files. A zero
// interval means 30 seconds.
func (s *Syncer) Loop(ctx context.Context, interval time.Duration, isLeader func() bool) {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		if isLeader() {
			s.leaderCycle(ctx, isLeader)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Syncer) leaderCycle(ctx context.Context, isLeader func() bool) {
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		t := time.NewTicker(leaderCheckEvery)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				if !isLeader() {
					cancel()
					return
				}
			}
		}
	}()
	err := s.Cycle(cctx)
	close(done)
	<-watched
	cancel()
	switch {
	case err == nil:
		s.log.Debug("sync cycle complete")
	case ctx.Err() != nil || errors.Is(err, context.Canceled):
		s.log.Info("sync cycle stopped", "reason", "cancelled")
	default:
		s.log.Warn("sync cycle failed", "error", err)
	}
}

// execRun is the production RunFunc. Cancelling ctx kills rsync, and ssh
// with it, and does not wait on a stuck child.
func execRun(ctx context.Context, dir, name string, args ...string) (int, string, error) {
	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // the command is fixed by this package or injected by tests
	cmd.Dir = dir
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.CombinedOutput()
	if err == nil {
		return 0, string(out), nil
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) && ctx.Err() == nil {
		return ee.ExitCode(), string(out), nil
	}
	return -1, string(out), err
}
