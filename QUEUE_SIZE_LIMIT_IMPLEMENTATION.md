# QueueSizeLimit 功能实现总结

## 功能描述
为 `JobOptions` 中的 `QueueSizeLimit` 字段实现了队列大小限制功能。当队列中的作业数量达到指定限制时，新的作业入队请求会被拒绝。

## 实现内容

### 1. 错误类型
在 `enqueue.go` 中添加了新的错误类型：
```go
var ErrQueueSizeLimitReached = errors.New("queue size limit reached")
```

### 2. Redis 键函数
在 `redis.go` 中添加了用于存储队列限制的 Redis 键函数：
```go
func redisKeyJobsQueueLimit(namespace, jobName string) string {
    return redisKeyJobs(namespace, jobName) + ":queue_limit"
}
```

### 3. 队列大小检查方法
在 `enqueue.go` 中添加了检查队列大小的方法：
- `checkQueueSizeLimit()` - 检查普通队列大小限制
- `checkScheduledQueueSizeLimit()` - 检查计划作业队列大小限制

### 4. 修改入队方法
更新了以下方法以支持队列大小限制检查：
- `Enqueue()` - 普通作业入队
- `EnqueueIn()` - 计划作业入队
- `EnqueueUniqueByKey()` - 唯一作业入队
- `EnqueueUniqueInByKey()` - 计划唯一作业入队

### 5. 更新 Lua 脚本
修改了 Redis Lua 脚本以支持队列大小检查：
- `redisLuaEnqueueUnique` - 支持普通队列限制检查
- `redisLuaEnqueueUniqueIn` - 支持计划队列限制检查

### 6. Worker Pool 配置
在 `worker_pool.go` 中更新了 `writeConcurrencyControlsToRedis()` 方法，在作业类型配置时同时写入队列大小限制到 Redis。

## 使用方式

```go
// 创建带有队列大小限制的作业
wp := NewWorkerPool(Context{}, 10, namespace, pool)
wp.JobWithOptions("limited_job", JobOptions{
    QueueSizeLimit: 100,  // 限制队列最多100个作业
}, handlerFunc)
```

## 行为说明

1. **限制值为 0 或负数**：不强制执行限制
2. **达到限制时**：返回 `ErrQueueSizeLimitReached` 错误
3. **普通队列**：使用 `LLEN` 检查列表长度
4. **计划队列**：使用自定义 Lua 脚本计算特定作业类型的数量
5. **唯一作业**：在 Lua 脚本中集成限制检查，确保原子性

## 测试
创建了完整的测试套件 `queue_limit_test.go`，包括：
- 普通队列限制测试
- 唯一作业队列限制测试
- 计划作业队列限制测试
- 零限制（无限制）测试