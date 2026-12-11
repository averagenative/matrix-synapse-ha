package postgres

import "testing"

func TestParseDisk(t *testing.T) {
	for _, c := range []struct {
		name    string
		out     string
		want    Disk
		noSpace bool
		err     bool
	}{
		{"coreutils, ok", "/dev/sdb1  1031992 1031992 0 100% /var/lib/postgresql/data\nprobe: ok\n",
			Disk{SizeBytes: 1031992 * 1024, AvailBytes: 0, Probed: true}, false, false},
		{"busybox, full", "tmpfs                 1048576   1048576         0 100% /var/lib/postgresql/data\n" +
			"probe: failed: dd: error writing '/var/lib/postgresql/data/pg_stat_tmp/synha_disk_probe': No space left on device\n",
			Disk{SizeBytes: 1 << 30, Probed: true,
				WriteErr: "dd: error writing '/var/lib/postgresql/data/pg_stat_tmp/synha_disk_probe': No space left on device"}, true, false},
		{"name with spaces", "my volume 2048 1024 1024 50% /data dir\nprobe: none\n",
			Disk{SizeBytes: 2048 * 1024, AvailBytes: 1024 * 1024}, false, false},
		{"quota", "/dev/x 100 100 0 100% /d\nprobe: failed: dd: Disk quota exceeded\n",
			Disk{SizeBytes: 100 * 1024, Probed: true, WriteErr: "dd: Disk quota exceeded"}, true, false},
		{"other failure", "/dev/x 100 10 90 10% /d\nprobe: failed: dd: can't open: Read-only file system\n",
			Disk{SizeBytes: 100 * 1024, AvailBytes: 90 * 1024, Probed: true, WriteErr: "dd: can't open: Read-only file system"}, false, false},
		{"no probe line", "/dev/x 100 10 90 10% /d\n", Disk{}, false, true},
		{"garbage", "df: /d: No such file or directory\nprobe: none\n", Disk{}, false, true},
		{"empty", "", Disk{}, false, true},
	} {
		got, err := parseDisk(c.out)
		if (err != nil) != c.err {
			t.Errorf("%s: err = %v", c.name, err)
			continue
		}
		if c.err {
			continue
		}
		if got != c.want || got.NoSpace() != c.noSpace {
			t.Errorf("%s: %+v (no space %v), want %+v (%v)", c.name, got, got.NoSpace(), c.want, c.noSpace)
		}
	}
}
