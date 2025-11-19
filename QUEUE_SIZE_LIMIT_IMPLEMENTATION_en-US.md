# QueueSizeLimit Feature Implementation Summary

## Feature Description
Implemented queue size limitation functionality for the `QueueSizeLimit` field in `JobOptions`. When the number of jobs in a queue reaches the specified limit, new job enqueue requests will be rejected.

## Implementation Details

### 1. Error Type
Added a new error type in `enqueue.go`:
```go
var ErrQueueSizeLimitReached = errors.New("queue size limit reached")
```

### 2. Redis Key Function
Added Redis key function for storing queue limits in `redis.go`:
```go
func redisKeyJobsQueueLimit(namespace, jobName string) string {
    return redisKeyJobs(namespace, jobName) + ":queue_limit"
}
```

### 3. Queue Size Check Methods
Added queue size checking methods in `enqueue.go`:
- `checkQueueSizeLimit()` - Check regular queue size limit
- `checkScheduledQueueSizeLimit()` - Check scheduled job queue size limit

### 4. Modified Enqueue Methods
Updated the following methods to support queue size limit checking:
- `Enqueue()` - Regular job enqueuing
- `EnqueueIn()` - Scheduled job enqueuing
- `EnqueueUniqueByKey()` - Unique job enqueuing
- `EnqueueUniqueInByKey()` - Scheduled unique job enqueuing

### 5. Updated Lua Scripts
Modified Redis Lua scripts to support queue size checking:
- `redisLuaEnqueueUnique` - Support regular queue limit checking
- `redisLuaEnqueueUniqueIn` - Support scheduled queue limit checking

### 6. Worker Pool Configuration
Updated the `writeConcurrencyControlsToRedis()` method in `worker_pool.go` to write queue size limits to Redis when configuring job types.

## Usage

```go
// Create a job with queue size limit
wp := NewWorkerPool(Context{}, 10, namespace, pool)
wp.JobWithOptions("limited_job", JobOptions{
    QueueSizeLimit: 100,  // Limit queue to maximum 100 jobs
}, handlerFunc)
```

## Behavior Description

1. **Limit value is 0 or negative**: No limit is enforced
2. **When limit is reached**: Returns `ErrQueueSizeLimitReached` error
3. **Regular queue**: Uses `LLEN` to check list length
4. **Scheduled queue**: Uses custom Lua script to count specific job types
5. **Unique jobs**: Integrates limit checking in Lua scripts to ensure atomicity

## Testing
Created a comprehensive test suite `queue_limit_test.go`, including:
- Regular queue limit tests
- Unique job queue limit tests
- Scheduled job queue limit tests
- Zero limit (unlimited) tests