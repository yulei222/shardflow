package shardflow

import "time"

// FailedItem 与父分片的检查点在同一原子操作中写入。
// 永久错误、禁用重试或退避后无法表示租约时间时直接设为 [Failed]。其余设为 [Pending]，到达 ReadyAt 后可独立领取。
// Reason 只应保存 [ErrorCode] 返回的诊断码。
type FailedItem struct {
	ID      string
	Status  Status
	ReadyAt time.Time
	Reason  string
}

// Checkpoint 描述一次租约内的状态变更。Processed 是本次新增的成功条数。
// Cursor 保存下一页的起点，Items 中的记录则继承提交前的游标。LastError 只应保存诊断码。
type Checkpoint struct {
	Status    Status
	Cursor    string
	Attempt   int
	ReadyAt   time.Time
	Processed int64
	LastError string
	Items     []FailedItem
}

// Validate 检查通用字段。仓库另验租约。单条重试禁止派生子项，成功时 Processed 必须为 1，否则为 0。
func (c Checkpoint) Validate() error {
	if c.Attempt < 0 || c.Processed < 0 || (c.Status != Pending && c.Status != Succeeded && c.Status != Failed) {
		return invalid("checkpoint")
	}
	if c.Status == Pending && !ValidUnixNano(c.ReadyAt) {
		return invalid("checkpoint due time")
	}
	seen := make(map[string]bool, len(c.Items))
	for _, item := range c.Items {
		if item.ID == "" || seen[item.ID] || (item.Status != Pending && item.Status != Failed) || (item.Status == Pending && !ValidUnixNano(item.ReadyAt)) {
			return invalid("failed item")
		}
		seen[item.ID] = true
	}
	return nil
}
