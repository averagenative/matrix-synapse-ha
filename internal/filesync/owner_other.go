//go:build !unix

package filesync

import "os"

func owner(os.FileInfo) (uid, gid int, ok bool) { return 0, 0, false }
