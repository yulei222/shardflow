// Package sqlite 提供纯 Go 的 SQLite 任务状态仓库。内置建表脚本仅适用于 SQLite。
// 其他数据库需自行提供驱动、表结构并验证 SQL 兼容性。
package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	sf "github.com/yulei222/shardflow"
	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

// TaskRepository 用数据库事务保存任务进度，通过带版本条件的更新协调多个执行者。
type TaskRepository struct {
	db       *sql.DB
	prunable bool
}

// ErrPruneUnsupported 表示连接池由外部传入或表的主键无法保证清理后不复用。
var ErrPruneUnsupported = errors.New("sqlite: pruning requires Open and non-reusable IDs")

var _ sf.HistoryPruner = (*TaskRepository)(nil)
var _ sf.TaskRepository = (*TaskRepository)(nil)

// Open 打开受信任的 SQLite 文件路径或 :memory:，初始化缺失的表和索引。
// 每个连接池只使用一个连接。IMMEDIATE 事务在读取旧游标前取得写权限，避免并发写入改变父记录。
// 调用方应在引擎停止后调用 [TaskRepository.Close]。
func Open(ctx context.Context, path string) (*TaskRepository, error) {
	if path == "" {
		return nil, sf.ErrInvalid
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	db, err := sql.Open("sqlite", path+sep+"_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("open SQLite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	if _, err := db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize schema: %w", err)
	}
	return &TaskRepository{db: db, prunable: true}, nil
}

// New 包装由调用方配置并建好表的连接池。外部连接池不开放历史清理。
func New(db *sql.DB) *TaskRepository { return &TaskRepository{db: db} }

// Close 关闭底层连接池，包括通过 [New] 传入的连接池。关闭前应停止所有使用它的引擎。
func (s *TaskRepository) Close() error {
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("close task repository: %w", err)
	}
	return nil
}
