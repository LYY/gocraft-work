package work

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Test the error type
func TestErrQueueSizeLimitReached(t *testing.T) {
	err := ErrQueueSizeLimitReached
	assert.NotNil(t, err)
	assert.Equal(t, "queue size limit reached", err.Error())
}

// Test that the JobOptions struct includes QueueSizeLimit
func TestJobOptionsIncludesQueueSizeLimit(t *testing.T) {
	opts := JobOptions{
		QueueSizeLimit: 100,
		MaxFails:       5,
		Priority:       1,
	}
	
	assert.Equal(t, int64(100), opts.QueueSizeLimit)
}

// Test redisKeyJobsQueueLimit function
func TestRedisKeyJobsQueueLimit(t *testing.T) {
	namespace := "test-ns"
	jobName := "test-job"
	
	expected := "test-ns:jobs:test-job:queue_limit"
	actual := redisKeyJobsQueueLimit(namespace, jobName)
	
	assert.Equal(t, expected, actual)
}