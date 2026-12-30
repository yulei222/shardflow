package sqlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/sqlite"
)

// 占用唯一连接直到租约到期。另一连接池在此期间可以独立回收并接管。
func TestLeaseWhileWaitingForConnection(t *testing.T) {
	for _, tc := range []struct {
		name            string
		renew, takeover bool
	}{
		{"renew/unchanged", true, false}, {"renew/takeover", true, true},
		{"commit/unchanged", false, false}, {"commit/takeover", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "lease.db")
			b := open(t, path)
			db := openDB(t, path+"?_txlock=immediate")
			db.SetMaxOpenConns(1)
			a := sqlite.New(db)
			id, err := a.CreateJob(ctx, "wait", []sf.SliceSpec{{End: 10}}, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			first, err := a.Claim(ctx, now, 10*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			waits := db.Stats().WaitCount
			result := make(chan error, 1)
			go func() {
				if tc.renew {
					result <- a.Renew(ctx, first.Lease, now, time.Minute)
					return
				}
				result <- a.Commit(ctx, first.Lease, now, sf.Checkpoint{Status: sf.Succeeded, Processed: 1})
			}()
			for db.Stats().WaitCount == waits {
				if ctx.Err() != nil {
					t.Fatal("did not observe connection wait")
				}
				runtime.Gosched()
			}
			<-time.After(time.Until(first.ExpiresAt))
			var want error
			if tc.takeover {
				want = sf.ErrLeaseLost
				if n, err := b.Reap(ctx, first.ExpiresAt); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				next, err := b.Claim(ctx, first.ExpiresAt, time.Minute)
				if err != nil || next.ID != first.ID || next.Version != first.Version+1 {
					t.Fatal(next, err)
				}
			}
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			if err := <-result; !errors.Is(err, want) {
				t.Fatalf("delayed write: %v, want %v", err, want)
			}
			// 用原到期时刻再次回收，确认成功的续租确实更新了截止时间。
			if n, err := b.Reap(ctx, first.ExpiresAt); err != nil || n != 0 {
				t.Fatal(n, err)
			}
			j, err := b.Job(ctx, id)
			if err != nil || j.Done() != (!tc.takeover && !tc.renew) || j.Processed != j.Succeeded {
				t.Fatal(j, err)
			}
		})
	}
}
