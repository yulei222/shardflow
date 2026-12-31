package memory_test

import (
	"testing"

	sf "github.com/yulei222/shardflow"
	"github.com/yulei222/shardflow/driver/drivertest"
	"github.com/yulei222/shardflow/driver/memory"
)

func TestTaskRepository(t *testing.T) {
	drivertest.Run(t, func(*testing.T) sf.TaskRepository { return memory.New() })
}

func BenchmarkPage(b *testing.B) {
	drivertest.BenchmarkPage(b, memory.New())
}
