// Package worker runs the background pipeline: batch ingestion, periodic
// merge cycles and snapshot capture are coordinated here.
package worker

import (
	"context"
	"sync"
	"time"

	"indexmesh/internal/ingest"
	"indexmesh/internal/merger"
	"indexmesh/internal/metric"
	"indexmesh/internal/snapshot"
)

// Scheduler owns the background loops.
type Scheduler struct {
	pipeline   *ingest.Pipeline
	merger     *merger.Merger
	snapshot   *snapshot.Snapshotter
	metric     *metric.Registry
	latency    *metric.Histogram
	mergeEvery int

	mu     sync.Mutex
	queue  []ingest.Batch
	done   chan struct{}
	merges int
	batches int
	draining bool
	lastFP  uint64
}

// NewScheduler creates a scheduler.
func NewScheduler(pipeline *ingest.Pipeline, merger *merger.Merger, snap *snapshot.Snapshotter, reg *metric.Registry, mergeEvery int) *Scheduler {
	if mergeEvery < 1 {
		mergeEvery = 3
	}
	return &Scheduler{
		pipeline: pipeline, merger: merger, snapshot: snap, metric: reg,
		latency: &metric.Histogram{}, mergeEvery: mergeEvery, done: make(chan struct{}),
	}
}

// Submit queues a batch for ingestion.
func (s *Scheduler) Submit(batch ingest.Batch) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queue = append(s.queue, batch)
}

// Drain asks Run to exit once the queue is empty.
func (s *Scheduler) Drain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.draining = true
}

// Run processes queued batches until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			close(s.done)
			return
		default:
		}
		batch, ok := s.next()
		if !ok {
			s.mu.Lock()
			draining := s.draining
			s.mu.Unlock()
			if draining {
				close(s.done)
				return
			}
			select {
			case <-ctx.Done():
				close(s.done)
				return
			case <-time.After(10 * time.Millisecond):
			}
			continue
		}
		if batch.Size() == 0 {
			continue
		}
		start := time.Now()
		gen := s.pipeline.Generation()
		fp, err := s.pipeline.Submit(ctx, gen, batch.Docs)
		if err != nil {
			s.metric.Inc("ingest_errors")
			continue
		}
		s.lastFP = fp
		s.metric.Add("ingested_docs", int64(batch.Size()))
		s.latency.Observe(time.Since(start).Milliseconds())
		s.metric.Inc("ingested_batches")
		s.batches++
		if s.batches%s.mergeEvery == 0 {
			if _, err := s.merger.Merge(ctx); err == nil {
				s.merges++
				s.metric.Inc("merge_runs")
			}
		}
	}
}

// Done returns a channel closed when Run exits.
func (s *Scheduler) Done() <-chan struct{} {
	return s.done
}

// Stats reports scheduler counters.
func (s *Scheduler) Stats() (int, int) {
	return s.batches, s.merges
}

// LatencyAvg returns the mean batch ingestion latency in milliseconds.
func (s *Scheduler) LatencyAvg() int64 {
	return s.latency.Average()
}

// LastFingerprint returns the content fingerprint of the most recent batch.
func (s *Scheduler) LastFingerprint() uint64 {
	return s.lastFP
}

func (s *Scheduler) next() (ingest.Batch, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.queue) == 0 {
		return ingest.Batch{}, false
	}
	batch := s.queue[0]
	s.queue = s.queue[1:]
	return batch, true
}
