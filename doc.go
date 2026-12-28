// Package shardflow 将 ID 区间或时间窗口拆成分片，按页执行并保存检查点。
// 业务处理器可能重复收到尚未提交检查点的一页，应按稳定业务键幂等写入。
// 单条失败项随检查点独立保存，原分片可以继续处理下一页。
// 只有启用了重试且错误可重试时，引擎才会重新调度该记录。
//
// 使用进程内的任务状态仓库启动引擎并提交任务。
//
//	e, err := shardflow.New(memory.New(), shardflow.BatchHandlerFunc(syncPage))
//	if err != nil { return err }
//	if err := e.Start(ctx); err != nil { return err }
//	defer e.Stop(context.Background())
//	id, err := e.SubmitJob(ctx, "orders", shardflow.IDRangeSlicer{Start: 1, End: 1001, Step: 100})
//
// 提交成功后应保持引擎运行，直到 [Job.Done] 返回 true。
// 仅当 Failed 和 RetryFailed 都为零时，所有工作才算成功。
package shardflow
