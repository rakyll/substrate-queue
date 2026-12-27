package gateway

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/rakyll/substrate-queue/internal/sched"
)

// statsCollector exports the scheduler's per-queue state at scrape time.
type statsCollector struct{ sched *sched.Scheduler }

var (
	queueLabel = []string{"queue"}

	depthDesc    = prometheus.NewDesc("atequeue_queue_depth", "Requests queued.", queueLabel, nil)
	runnableDesc = prometheus.NewDesc("atequeue_actors_runnable", "Actors with queued requests waiting for a worker.", queueLabel, nil)
	runningDesc  = prometheus.NewDesc("atequeue_actors_running", "Actors holding a worker, from resume to release.", queueLabel, nil)
	workersDesc  = prometheus.NewDesc("atequeue_workers", "The queue's own workers, by state.", []string{"queue", "state"}, nil)
	blockedDesc  = prometheus.NewDesc("atequeue_capacity_blocked", "1 while resumes are held back because the Substrate worker pool is exhausted.", queueLabel, nil)

	counterDescs = []struct {
		desc *prometheus.Desc
		get  func(sched.QueueStats) uint64
	}{
		{prometheus.NewDesc("atequeue_resumes_total", "Actors resumed.", queueLabel, nil), func(s sched.QueueStats) uint64 { return s.Resumes }},
		{prometheus.NewDesc("atequeue_resume_failures_total", "Resumes that failed for good, failing the actor's queued requests.", queueLabel, nil), func(s sched.QueueStats) uint64 { return s.ResumeFailures }},
		{prometheus.NewDesc("atequeue_capacity_blocks_total", "Resumes that found no free worker pod.", queueLabel, nil), func(s sched.QueueStats) uint64 { return s.CapacityBlocks }},
		{prometheus.NewDesc("atequeue_releases_total", "Actors suspended or paused after service.", queueLabel, nil), func(s sched.QueueStats) uint64 { return s.Releases }},
		{prometheus.NewDesc("atequeue_release_failures_total", "Release attempts that failed; the worker keeps the actor and retries.", queueLabel, nil), func(s sched.QueueStats) uint64 { return s.ReleaseFailures }},
		{prometheus.NewDesc("atequeue_yields_total", "Actors released with requests still queued, to let better-ranked work run.", queueLabel, nil), func(s sched.QueueStats) uint64 { return s.Yields }},
		{prometheus.NewDesc("atequeue_borrows_total", "Activations of the queue's actors on another queue's worker.", queueLabel, nil), func(s sched.QueueStats) uint64 { return s.Borrows }},
	}
)

func (c statsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- depthDesc
	ch <- runnableDesc
	ch <- runningDesc
	ch <- workersDesc
	ch <- blockedDesc
	for _, d := range counterDescs {
		ch <- d.desc
	}
}

func (c statsCollector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(d *prometheus.Desc, v int, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, float64(v), labels...)
	}
	for _, st := range c.sched.Stats() {
		gauge(depthDesc, st.Depth, st.Name)
		gauge(runnableDesc, st.Runnable, st.Name)
		gauge(runningDesc, st.Running, st.Name)
		busy := st.Workers - st.WorkersIdle - st.WorkersLingering - st.WorkersLent
		gauge(workersDesc, st.WorkersIdle, st.Name, "idle")
		gauge(workersDesc, st.WorkersLingering, st.Name, "lingering")
		gauge(workersDesc, st.WorkersLent, st.Name, "lent")
		gauge(workersDesc, busy, st.Name, "busy")
		blocked := 0
		if st.CapacityBlocked {
			blocked = 1
		}
		gauge(blockedDesc, blocked, st.Name)
		for _, d := range counterDescs {
			ch <- prometheus.MustNewConstMetric(d.desc, prometheus.CounterValue, float64(d.get(st)), st.Name)
		}
	}
}
