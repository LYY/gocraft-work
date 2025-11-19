package work

import (
	"testing"

	"github.com/gomodule/redigo/redis"
	"github.com/stretchr/testify/assert"
)

func TestQueueSizeLimit(t *testing.T) {
	pool := newTestPool(":6379")
	ns := "work"

	cleanKeyspace(ns, pool)
	defer cleanKeyspace(ns, pool)

	wp := NewWorkerPool(TestContext{}, 10, ns, pool)

	// Set up a job with queue size limit of 2
	wp.JobWithOptions("limited_job", JobOptions{QueueSizeLimit: 2}, (*TestContext).TestJob)

	wp.Start()
	defer wp.Stop()

	enqueuer := NewEnqueuer(ns, pool)

	// First job should succeed
	job1, err := enqueuer.Enqueue("limited_job", Q{"test": "data1"})
	assert.NoError(t, err)
	assert.NotNil(t, job1)

	// Second job should succeed
	job2, err := enqueuer.Enqueue("limited_job", Q{"test": "data2"})
	assert.NoError(t, err)
	assert.NotNil(t, job2)

	// Third job should fail with queue size limit reached
	job3, err := enqueuer.Enqueue("limited_job", Q{"test": "data3"})
	assert.Error(t, err)
	assert.Equal(t, ErrQueueSizeLimitReached, err)
	assert.Nil(t, job3)

	// Verify queue contains exactly 2 jobs
	conn := pool.Get()
	defer conn.Close()

	queueLen, err := redis.Int(conn.Do("LLEN", redisKeyJobs(ns, "limited_job")))
	assert.NoError(t, err)
	assert.Equal(t, 2, queueLen)
}

func TestQueueSizeLimitUnique(t *testing.T) {
	pool := newTestPool(":6379")
	ns := "work"

	cleanKeyspace(ns, pool)
	defer cleanKeyspace(ns, pool)

	wp := NewWorkerPool(TestContext{}, 10, ns, pool)

	// Set up a job with queue size limit of 1
	wp.JobWithOptions("unique_limited_job", JobOptions{QueueSizeLimit: 1}, (*TestContext).TestJob)

	wp.Start()
	defer wp.Stop()

	enqueuer := NewEnqueuer(ns, pool)

	// First unique job should succeed
	job1, err := enqueuer.EnqueueUnique("unique_limited_job", Q{"test": "data1"})
	assert.NoError(t, err)
	assert.NotNil(t, job1)

	// Second unique job should fail with queue size limit reached
	job2, err := enqueuer.EnqueueUnique("unique_limited_job", Q{"test": "data2"})
	assert.Error(t, err)
	assert.Equal(t, ErrQueueSizeLimitReached, err)
	assert.Nil(t, job2)
}

func TestQueueSizeLimitScheduled(t *testing.T) {
	pool := newTestPool(":6379")
	ns := "work"

	cleanKeyspace(ns, pool)
	defer cleanKeyspace(ns, pool)

	wp := NewWorkerPool(TestContext{}, 10, ns, pool)

	// Set up a job with queue size limit of 2
	wp.JobWithOptions("scheduled_limited_job", JobOptions{QueueSizeLimit: 2}, (*TestContext).TestJob)

	wp.Start()
	defer wp.Stop()

	enqueuer := NewEnqueuer(ns, pool)

	// First scheduled job should succeed
	job1, err := enqueuer.EnqueueIn("scheduled_limited_job", 3600, Q{"test": "data1"})
	assert.NoError(t, err)
	assert.NotNil(t, job1)

	// Second scheduled job should succeed
	job2, err := enqueuer.EnqueueIn("scheduled_limited_job", 3600, Q{"test": "data2"})
	assert.NoError(t, err)
	assert.NotNil(t, job2)

	// Third scheduled job should fail with queue size limit reached
	job3, err := enqueuer.EnqueueIn("scheduled_limited_job", 3600, Q{"test": "data3"})
	assert.Error(t, err)
	assert.Equal(t, ErrQueueSizeLimitReached, err)
	assert.Nil(t, job3)
}

func TestQueueSizeLimitZero(t *testing.T) {
	pool := newTestPool(":6379")
	ns := "work"

	cleanKeyspace(ns, pool)
	defer cleanKeyspace(ns, pool)

	wp := NewWorkerPool(TestContext{}, 10, ns, pool)

	// Set up a job with queue size limit of 0 (no limit)
	wp.JobWithOptions("unlimited_job", JobOptions{QueueSizeLimit: 0}, (*TestContext).TestJob)

	wp.Start()
	defer wp.Stop()

	enqueuer := NewEnqueuer(ns, pool)

	// Multiple jobs should succeed when limit is 0
	for i := 0; i < 10; i++ {
		job, err := enqueuer.Enqueue("unlimited_job", Q{"test": i})
		assert.NoError(t, err)
		assert.NotNil(t, job)
	}
}

func (c *TestContext) TestJob(job *Job) error {
	// Simple test job that does nothing
	return nil
}
