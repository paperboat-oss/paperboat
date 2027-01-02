package main

import (
	"time"

	edgetelemetry "github.com/paperboat-oss/paperboat/edge/internal/telemetry"
	"github.com/paperboat-oss/paperboat/shared/buildinfo"
	"github.com/paperboat-oss/paperboat/shared/nodemetrics"
)

// nodeMetrics reports this edge's version, CPU, memory and bytes carried with each heartbeat.
func nodeMetrics() func(time.Time) *nodemetrics.Report {
	sampler := nodemetrics.NewSampler()
	return func(at time.Time) *nodemetrics.Report {
		cpu, rss := sampler.Sample(at)
		in, out := edgetelemetry.TrafficTotals()
		return &nodemetrics.Report{Version: buildinfo.Version, CPUPercent: cpu, RSSBytes: rss, BytesIn: in, BytesOut: out}
	}
}
