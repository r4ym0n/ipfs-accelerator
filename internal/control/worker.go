package control

import (
	"context"
	"fmt"
	"log"
	"time"
)

type RetryConfig struct {
	Fast       []time.Duration
	Delay      time.Duration
	Max        int
	QueueDelay time.Duration
}

func DefaultRetryConfig() RetryConfig {
	return RetryConfig{
		Fast:  []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second},
		Delay: 15 * time.Second,
		Max:   2,
	}
}

func traceBool(trace map[string]any, key string) bool {
	v, _ := trace[key].(bool)
	return v
}

func processSafely(ctx context.Context, proc *Processor, cand Candidate) (ok bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return proc.Process(ctx, cand)
}

// Worker consumes admitted candidates and owns retry scheduling. Requeued
// retries are ordinary queue entries, so bounded capacity remains enforced.
func Worker(ctx context.Context, q chan Candidate, store *Store, transport Transport,
	processorConfig ProcessorConfig, retryConfig RetryConfig) {
	if retryConfig.Delay == 0 {
		retryConfig = DefaultRetryConfig()
	}
	proc := NewProcessor(store, transport, processorConfig)
	retryLater := func(cand Candidate) {
		if cand.ReceivedNS != 0 {
			cand.QueuedNS = time.Now().UnixNano()
		}
		select {
		case q <- cand:
			_ = store.Incr("retries_scheduled", 1)
		default:
			_ = store.Incr("retry_dropped", 1)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case cand := <-q:
			started := time.Now()
			ok, err := processSafely(ctx, proc, cand)
			outcome := "_failed"
			if ok && err == nil {
				outcome = "_ok"
			}
			_ = store.Incr("preheat_"+cand.Chain+"_"+cand.Source+outcome, 1)
			if err != nil {
				_ = store.Incr("worker_errors", 1)
				log.Printf("worker error chain=%s token=%s error=%v", cand.Chain, cand.Token, err)
				_ = store.ImageDone("err:"+cand.Key, "failed", "", 0, truncate(err.Error(), 120), "")
				_ = store.TokenDone(cand, "err:"+cand.Key, "failed", "", "", "", "", nil)
				continue
			}
			if ok {
				recordLatency(cand, proc.Trace)
				continue
			}
			nextAttempt := cand.Attempt + 1
			delay, retry := RetryDelay(retryConfig.Fast, retryConfig.Delay, retryConfig.Max,
				nextAttempt, traceBool(proc.Trace, "retryable"))
			if !retry {
				_ = store.Incr("gave_up", 1)
				continue
			}
			retryCand := cand
			retryCand.Attempt = nextAttempt
			time.AfterFunc(delay, func() { retryLater(retryCand) })
			log.Printf("image failed chain=%s token=%s elapsed_ms=%d next_retry=%s",
				cand.Chain, cand.Token, time.Since(started).Milliseconds(), delay)
		}
	}
}
