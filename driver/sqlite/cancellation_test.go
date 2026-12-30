package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"testing"
	"time"

	sf "github.com/yulei222/shardflow"
)

// 使用真实 SQLite 文件，只替换驱动层的回滚操作，模拟连接仍有效但事务未结束。
type rollbackConnector struct {
	base        driver.Driver
	path        string
	failed      chan struct{}
	rollbackErr error
	txDone      <-chan struct{}
}

func (c *rollbackConnector) Driver() driver.Driver { return c.base }
func (c *rollbackConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Open(c.path)
	if err != nil {
		return nil, err
	}
	return &rollbackConn{conn, conn.(driver.SessionResetter), conn.(driver.Validator), c}, nil
}

type rollbackConn struct {
	driver.Conn
	driver.SessionResetter
	driver.Validator
	fault *rollbackConnector
}

func (c *rollbackConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.fault.txDone = ctx.Done()
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &rollbackTx{tx, c.fault}, nil
}

type rollbackTx struct {
	driver.Tx
	fault *rollbackConnector
}

func (tx *rollbackTx) Rollback() error {
	close(tx.fault.failed)
	return tx.fault.rollbackErr
}

var _ driver.Connector = (*rollbackConnector)(nil)
var _ driver.ConnBeginTx = (*rollbackConn)(nil)
var _ driver.Tx = (*rollbackTx)(nil)

func TestCancelRollbackFailure(t *testing.T) {
	ctx, now := t.Context(), time.Now()
	path := filepath.Join(t.TempDir(), "cancel-rollback.db")
	reader, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer checkCleanup(t, reader.Close)
	fault := &rollbackConnector{base: reader.db.Driver(), path: path, failed: make(chan struct{}), rollbackErr: errors.New("rollback fault")}
	db := sql.OpenDB(fault)
	db.SetMaxOpenConns(1)
	defer checkCleanup(t, db.Close)
	writer := New(db)
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	specs := []sf.SliceSpec{{End: 1}}
	err = writer.write(request, "job", func(tx *sql.Tx) error {
		if _, err := insertJob(request, tx, "unfinished", specs, now); err != nil {
			return err
		}
		cancel()
		// 若事务直接绑定请求，等待后台回滚完成，稳定复现连接被污染的时序。
		select {
		case <-fault.txDone:
			<-fault.failed
		default:
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || !errors.Is(err, fault.rollbackErr) {
		t.Errorf("missing cancellation or rollback failure: %v", err)
	}
	for _, r := range []*TaskRepository{writer, reader} {
		if jobs, err := r.Jobs(ctx, 0, 1); err != nil || len(jobs) != 0 {
			t.Errorf("uncommitted jobs=%v err=%v", jobs, err)
		}
	}
	if _, err := writer.CreateJob(ctx, "next", specs, now); err != nil {
		t.Fatal(err)
	}
	if jobs, err := reader.Jobs(ctx, 0, 2); err != nil || len(jobs) != 1 || jobs[0].Name != "next" {
		t.Fatal(jobs, err)
	}
}
