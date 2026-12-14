// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	conf "github.com/elastic/beats/v7/pkg/config"
	core "github.com/elastic/beats/v7/x-pack/libbeat/jobruntime"
)

// These tests run aws-s3 (the V2 implementation) as bounded jobs against
// localstack, with object state in the real Elasticsearch of newEnv. Set
// JOBRUNTIME_AWS_ENDPOINT as well as JOBRUNTIME_ES_URL:
//
//	docker run -d -p 127.0.0.1:14566:4566 -e SERVICES=s3,sqs localstack/localstack:3.8
//	JOBRUNTIME_AWS_ENDPOINT=http://localhost:14566 JOBRUNTIME_ES_URL=... go test ./x-pack/filebeat/jobruntime/

const awsRegion = "us-east-1"

type awsEnv struct {
	*env
	endpoint string
	s3       *s3.Client
	sqs      *sqs.Client
	bucket   string
	queueURL string
}

func newAWSEnv(t *testing.T) *awsEnv {
	t.Helper()
	endpoint := os.Getenv("JOBRUNTIME_AWS_ENDPOINT")
	if endpoint == "" {
		t.Skip("JOBRUNTIME_AWS_ENDPOINT not set")
	}
	e := newEnv(t)
	cfg := aws.Config{
		Region:       awsRegion,
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		BaseEndpoint: aws.String(endpoint),
	}
	a := &awsEnv{
		env:      e,
		endpoint: endpoint,
		s3:       s3.NewFromConfig(cfg, func(o *s3.Options) { o.UsePathStyle = true }),
		sqs:      sqs.NewFromConfig(cfg),
		bucket:   "proto-" + strconv.FormatInt(time.Now().UnixNano(), 36),
	}
	ctx := context.Background()
	_, err := a.s3.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(a.bucket)})
	require.NoError(t, err)
	q, err := a.sqs.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(a.bucket)})
	require.NoError(t, err)
	a.queueURL = *q.QueueUrl
	t.Cleanup(func() {
		_, _ = a.sqs.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: q.QueueUrl})
	})
	return a
}

// putObject uploads a text object with lines "<key>-<i>" and returns them.
func (a *awsEnv) putObject(t *testing.T, key string, lines int) []string {
	t.Helper()
	want := make([]string, lines)
	for i := range lines {
		want[i] = fmt.Sprintf("%s-%d", key, i)
	}
	_, err := a.s3.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:      aws.String(a.bucket),
		Key:         aws.String(key),
		Body:        strings.NewReader(strings.Join(want, "\n") + "\n"),
		ContentType: aws.String("text/plain"),
	})
	require.NoError(t, err)
	return want
}

// notify sends the S3 ObjectCreated notification for key to the queue, as
// a bucket notification would.
func (a *awsEnv) notify(t *testing.T, key string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"Records": []any{map[string]any{
		"eventSource": "aws:s3",
		"awsRegion":   awsRegion,
		"eventName":   "ObjectCreated:Put",
		"s3": map[string]any{
			"bucket": map[string]any{"name": a.bucket, "arn": "arn:aws:s3:::" + a.bucket},
			"object": map[string]any{"key": key},
		},
	}}})
	_, err := a.sqs.SendMessage(context.Background(), &sqs.SendMessageInput{QueueUrl: aws.String(a.queueURL), MessageBody: aws.String(string(body))})
	require.NoError(t, err)
}

// queueDepth is visible + in-flight messages.
func (a *awsEnv) queueDepth(t *testing.T) int {
	t.Helper()
	out, err := a.sqs.GetQueueAttributes(context.Background(), &sqs.GetQueueAttributesInput{
		QueueUrl: aws.String(a.queueURL),
		AttributeNames: []sqstypes.QueueAttributeName{
			sqstypes.QueueAttributeNameApproximateNumberOfMessages,
			sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
		},
	})
	require.NoError(t, err)
	n := 0
	for _, v := range out.Attributes {
		i, _ := strconv.Atoi(v)
		n += i
	}
	return n
}

func (a *awsEnv) sqsJob(id string, extra map[string]any) core.Job {
	m := map[string]any{
		"type":               "aws-s3",
		"queue_url":          a.queueURL,
		"region":             awsRegion,
		"endpoint":           a.endpoint,
		"path_style":         true,
		"access_key_id":      "test",
		"secret_access_key":  "test",
		"number_of_workers":  2,
		"sqs.wait_time":      "1s",
		"visibility_timeout": "300s",
	}
	return a.awsJob(id, m, extra)
}

func (a *awsEnv) pollJob(id string, extra map[string]any) core.Job {
	m := map[string]any{
		"type":                 "aws-s3",
		"bucket_arn":           "arn:aws:s3:::" + a.bucket,
		"region":               awsRegion,
		"endpoint":             a.endpoint,
		"access_key_id":        "test",
		"secret_access_key":    "test",
		"number_of_workers":    2,
		"bucket_list_interval": "1m",
	}
	return a.awsJob(id, m, extra)
}

func (a *awsEnv) awsJob(id string, m, extra map[string]any) core.Job {
	m["processors"] = []any{
		map[string]any{"add_fields": map[string]any{"target": "data_stream", "fields": map[string]any{
			"type": "logs", "dataset": "proto.s3", "namespace": "default",
		}}},
	}
	for k, v := range extra {
		m[k] = v
	}
	return core.Job{ID: id, AssignmentID: id + "-" + strconv.FormatInt(time.Now().UnixNano(), 36), Config: conf.MustNewConfigFrom(m), Store: a.store, DrainTimeout: 30 * time.Second}
}

func assertEach(t *testing.T, got, want []string, exactlyOnce bool) {
	t.Helper()
	seen := map[string]int{}
	for _, m := range got {
		seen[m]++
	}
	for _, w := range want {
		if exactlyOnce {
			assert.Equalf(t, 1, seen[w], "%s", w)
		} else {
			assert.GreaterOrEqualf(t, seen[w], 1, "%s", w)
		}
	}
	if exactlyOnce {
		assert.Len(t, got, len(want), "no extra or duplicate messages")
	}
}

func logReport(t *testing.T, i int, rep core.Report) {
	t.Logf("run %d: outcome=%s reason=%q published=%d acked=%d drained=%v persisted=%v cancelled=%v writes=%d phase=%s origin=%s duration=%s err=%v",
		i, rep.Outcome, rep.Reason, rep.Published, rep.Acked, rep.Drained, rep.Persisted, rep.Cancelled, rep.CursorWrites, rep.Progress.Phase, rep.Progress.Origin, rep.Duration.Round(time.Millisecond), rep.Err)
}

// An SQS run takes messages until the queue is idle, deletes every message
// whose events were accepted before it returns, and reports exhausted.
func TestS3SQSRunDrainsQueue(t *testing.T) {
	a := newAWSEnv(t)
	var want []string
	for i := range 10 {
		key := fmt.Sprintf("obj-%02d.log", i)
		want = append(want, a.putObject(t, key, 3)...)
		a.notify(t, key)
	}

	j := a.sqsJob(uniqueID(t), nil)
	j.Budget = 30 * time.Second
	rep := a.rt.Run(context.Background(), j)
	logReport(t, 1, rep)
	require.NoError(t, rep.Err)
	assert.True(t, rep.Complete())
	assert.Equal(t, core.OutcomeExhausted, rep.Outcome)
	assert.Equal(t, "queue empty", rep.Reason)
	assertEach(t, a.sink.messages(), want, true)
	// Deleted before the run returned, not just ACKed.
	assert.Equal(t, 0, a.queueDepth(t), "every message deleted")

	rep = a.rt.Run(context.Background(), j)
	logReport(t, 2, rep)
	require.True(t, rep.Complete())
	assert.Zero(t, rep.Published)
	assert.Equal(t, core.OutcomeExhausted, rep.Outcome)
}

// A budget stops receiving at a receive boundary; every message taken is
// finished in the same run, so a backlog is split across runs exactly
// once. A budget spent before the run starts still takes one batch, so
// every run makes progress.
func TestS3SQSBudgetSplitsBacklog(t *testing.T) {
	a := newAWSEnv(t)
	var want []string
	for i := range 12 {
		key := fmt.Sprintf("obj-%02d.log", i)
		want = append(want, a.putObject(t, key, 2)...)
		a.notify(t, key)
	}

	id := uniqueID(t)
	runs, more := 0, 0
	for runs < 40 {
		runs++
		j := a.sqsJob(id, map[string]any{"number_of_workers": 1})
		j.Budget = time.Millisecond
		rep := a.rt.Run(context.Background(), j)
		logReport(t, runs, rep)
		require.NoError(t, rep.Err)
		require.True(t, rep.Complete())
		if rep.Outcome == core.OutcomeExhausted {
			break
		}
		more++
		assert.Equal(t, "budget spent", rep.Reason)
	}
	assert.Equal(t, 12, more, "one message per run")
	assertEach(t, a.sink.messages(), want, true)
	assert.Equal(t, 0, a.queueDepth(t))
}

// Stopping a run while it reads an object does not delete the message and
// makes it visible again at once, although visibility_timeout is 300s: the
// next run takes it over and nothing is lost.
func TestS3SQSStopReturnsMessage(t *testing.T) {
	a := newAWSEnv(t)
	want := a.putObject(t, "big.log", 100000)
	a.notify(t, "big.log")
	a.sink.delay = 150 * time.Millisecond // about 10k events/s: the object takes ~10s

	id := uniqueID(t)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(time.Second, cancel)
	rep := a.rt.Run(ctx, a.sqsJob(id, nil))
	logReport(t, 1, rep)
	assert.True(t, rep.Cancelled)
	assert.Less(t, len(a.sink.messages()), len(want), "stopped mid-object")

	a.sink.delay = 0
	start := time.Now()
	var got bool
	for i := 2; i < 10 && !got; i++ {
		j := a.sqsJob(id, nil)
		j.Budget = 30 * time.Second
		rep = a.rt.Run(context.Background(), j)
		logReport(t, i, rep)
		require.NoError(t, rep.Err)
		got = rep.Published > 0
	}
	require.True(t, got, "the message came back")
	assert.Less(t, time.Since(start), time.Minute, "well before the visibility timeout")
	assertEach(t, a.sink.messages(), want, false)
	assert.Equal(t, 0, a.queueDepth(t))
}

// Polling: a budget stops the listing at an object boundary; object state
// is in Elasticsearch, so later runs read only what is new.
func TestS3PollingBudgetAndState(t *testing.T) {
	a := newAWSEnv(t)
	var want []string
	for i := range 10 {
		want = append(want, a.putObject(t, fmt.Sprintf("obj-%02d.log", i), 2)...)
	}

	id := uniqueID(t)
	runs, more := 0, 0
	for runs < 40 {
		runs++
		j := a.pollJob(id, map[string]any{"number_of_workers": 1})
		j.Budget = time.Millisecond
		rep := a.rt.Run(context.Background(), j)
		logReport(t, runs, rep)
		require.NoError(t, rep.Err)
		require.True(t, rep.Complete())
		if rep.Outcome == core.OutcomeExhausted {
			break
		}
		more++
		assert.Equal(t, "budget spent", rep.Reason)
	}
	assert.GreaterOrEqual(t, more, 5, "the budget split the bucket")
	assertEach(t, a.sink.messages(), want, true)

	// Nothing new: nothing read.
	rep := a.rt.Run(context.Background(), a.pollJob(id, nil))
	logReport(t, runs+1, rep)
	require.True(t, rep.Complete())
	assert.Zero(t, rep.Published)
	assert.Equal(t, core.OutcomeExhausted, rep.Outcome)
	assert.Equal(t, core.OriginCheckpoint, rep.Progress.Origin)

	// New objects: only they are read.
	for i := 10; i < 13; i++ {
		want = append(want, a.putObject(t, fmt.Sprintf("obj-%02d.log", i), 2)...)
	}
	rep = a.rt.Run(context.Background(), a.pollJob(id, nil))
	logReport(t, runs+2, rep)
	require.True(t, rep.Complete())
	assert.EqualValues(t, 6, rep.Published)
	assertEach(t, a.sink.messages(), want, true)
}

// Polling: stopping a run while it reads an object does not record the
// object as failed; the next run reads it again.
func TestS3PollingStopDoesNotLoseObject(t *testing.T) {
	a := newAWSEnv(t)
	want := a.putObject(t, "big.log", 100000)
	a.sink.delay = 150 * time.Millisecond

	id := uniqueID(t)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(time.Second, cancel)
	rep := a.rt.Run(ctx, a.pollJob(id, nil))
	logReport(t, 1, rep)
	assert.True(t, rep.Cancelled)
	assert.Less(t, len(a.sink.messages()), len(want), "stopped mid-object")

	a.sink.delay = 0
	j := a.pollJob(id, nil)
	j.Budget = 60 * time.Second
	rep = a.rt.Run(context.Background(), j)
	logReport(t, 2, rep)
	require.True(t, rep.Complete())
	assert.EqualValues(t, len(want), rep.Published, "the whole object again")
	assertEach(t, a.sink.messages(), want, false)
}

// Polling: the case fencing is for. A run of an older assignment starts,
// reads the stored states and is slow to deliver. The job moves on: a run of
// the newer assignment reads the same states, delivers the same objects and
// records them. When the old run's deliveries are finally ACKed, its state
// writes are refused, it reports Fenced, and the newer assignment's states
// are as it left them.
func TestS3PollingOverlappingStaleRunIsFenced(t *testing.T) {
	for _, mode := range []struct {
		name  string
		extra map[string]any
		// tailBug: lexicographical mode stores the smallest in-flight key
		// as the tail before it is delivered, and lists with StartAfter =
		// tail, which S3 treats as exclusive. A run that reads the store
		// while another has an object in flight, or after a crash, skips
		// that object. This is upstream behaviour, unrelated to fencing.
		tailBug bool
	}{
		{"default", nil, false},
		{"lexicographical", map[string]any{"lexicographical_ordering": true}, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			a := newAWSEnv(t)
			id := uniqueID(t)
			fence := time.Now().UnixMilli()
			job := func(f int64) core.Job {
				j := a.pollJob(id, mode.extra)
				j.Store.Fence = f
				return j
			}
			var want []string
			for i := range 3 {
				want = append(want, a.putObject(t, fmt.Sprintf("obj-%02d.log", i), 2)...)
			}

			// The old assignment's run: its deliveries take 2s.
			stale := job(fence)
			stale.Decorate = withSinkDelay(2 * time.Second)
			staleRep := make(chan core.Report, 1)
			go func() { staleRep <- a.rt.Run(context.Background(), stale) }()
			time.Sleep(500 * time.Millisecond) // it has read the states and is delivering

			// The new assignment's run reads the same (empty) states.
			rep := a.rt.Run(context.Background(), job(fence+1))
			logReport(t, 1, rep)
			require.NoError(t, rep.Err)
			require.True(t, rep.Complete())
			if mode.tailBug {
				t.Logf("lexicographical: the new run read %d of 6 lines; it skipped the old run's in-flight tail object", rep.Published)
			} else {
				assert.Equal(t, core.OriginInitial, rep.Progress.Origin, "the old run had recorded nothing yet")
				assert.EqualValues(t, 6, rep.Published)
			}

			old := <-staleRep
			logReport(t, 2, old)
			assert.EqualValues(t, 6, old.Acked, "the old run delivered too: at-least-once")
			assert.True(t, old.Fenced, "the old run's state writes were refused")
			assert.False(t, old.Complete())
			require.ErrorIs(t, old.Err, core.ErrFenced)

			// The newer assignment's states were not touched: nothing to read.
			rep = a.rt.Run(context.Background(), job(fence+2))
			logReport(t, 3, rep)
			require.NoError(t, rep.Err)
			require.True(t, rep.Complete())
			assert.False(t, rep.Fenced)
			assert.Zero(t, rep.Published)
			assertEach(t, a.sink.messages(), want, false)
		})
	}
}

// Polling: fencing is per key. A run of an older assignment that starts after
// the newer one cannot change the states the newer one wrote, but it can
// record objects the newer one has not seen. Those states are written only
// after the old run's events were ACKed, so they are true: the newer
// assignment skips objects that were delivered, and nothing is lost.
func TestS3PollingLateStaleRunRecordsOnlyNewObjects(t *testing.T) {
	a := newAWSEnv(t)
	id := uniqueID(t)
	fence := time.Now().UnixMilli()
	run := func(f int64) core.Report {
		j := a.pollJob(id, nil)
		j.Store.Fence = f
		return a.rt.Run(context.Background(), j)
	}
	var want []string
	for i := range 3 {
		want = append(want, a.putObject(t, fmt.Sprintf("obj-%02d.log", i), 2)...)
	}
	rep := run(fence)
	require.NoError(t, rep.Err)
	require.EqualValues(t, 6, rep.Published)

	for i := 3; i < 5; i++ {
		want = append(want, a.putObject(t, fmt.Sprintf("obj-%02d.log", i), 2)...)
	}
	rep = run(fence - 1)
	logReport(t, 2, rep)
	require.NoError(t, rep.Err, "no key it wrote was the newer run's")
	assert.EqualValues(t, 4, rep.Published, "it read only the new objects")

	rep = run(fence + 1)
	logReport(t, 3, rep)
	require.NoError(t, rep.Err)
	assert.Zero(t, rep.Published, "the new objects were delivered and recorded")
	assertEach(t, a.sink.messages(), want, true)
}
