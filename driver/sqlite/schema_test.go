package sqlite_test

import (
	"path/filepath"
	"testing"

	"github.com/yulei222/shardflow/driver/sqlite"
)

func TestSchemaInitialization(t *testing.T) {
	if sqlite.New(nil) != nil {
		t.Fatal("accepted nil connection pool")
	}
	ctx, path := t.Context(), filepath.Join(t.TempDir(), "invalid.db")
	db := openDB(t, path)
	if _, err := db.ExecContext(ctx, "CREATE TABLE jobs(id INTEGER PRIMARY KEY, name TEXT, created_at INTEGER, total INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if r, err := sqlite.Open(ctx, path); err == nil {
		_ = r.Close()
		t.Fatal("accepted missing jobs.processed")
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE name='slices'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("partial schema: slices=%d err=%v", n, err)
	}
}

// 新库只持久化任务状态，避免请求上下文或诊断信息混入表结构。
func TestSchemaColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schema.db")
	open(t, path)
	db := openDB(t, path)
	for table, want := range map[string]string{
		"jobs":   "id,name,created_at,total,processed",
		"slices": "id,job_id,range_start,range_end,page_cursor,item_id,attempt,status,ready_at,expires_at,version,processed,last_error",
	} {
		var got string
		err := db.QueryRowContext(t.Context(), `SELECT group_concat(name, ',') FROM
			(SELECT name FROM pragma_table_info(?) ORDER BY cid)`, table).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("%s columns = %q, want %q, err = %v", table, got, want, err)
		}
	}
}
