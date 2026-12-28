package sqlite_test

import (
	"database/sql"
	"path/filepath"
	"testing"
)

// 新库只持久化任务状态，避免请求上下文或诊断信息混入表结构。
func TestSchemaColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schema.db")
	open(t, path)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for table, want := range map[string]string{
		"jobs":   "id,name,created_at,total",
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
