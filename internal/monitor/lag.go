package monitor

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"soa-smart-warehouse/internal/events"
)

var (
	lagDesc           = prometheus.NewDesc("consumer_lag", "Difference between Kafka log end and the consumer group's next offset.", []string{"topic", "group", "partition"}, nil)
	scrapeSuccessDesc = prometheus.NewDesc("consumer_lag_scrape_success", "Whether Kafka supplied all offsets needed to measure consumer lag.", nil, nil)
)

type offsetAdmin interface {
	FetchOffsets(context.Context, string) (kadm.OffsetResponses, error)
	ListEndOffsets(context.Context, ...string) (kadm.ListedOffsets, error)
	ListStartOffsets(context.Context, ...string) (kadm.ListedOffsets, error)
}

type lagCollector struct {
	admin offsetAdmin
}

func (c lagCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- lagDesc
	ch <- scrapeSuccessDesc
}

func (c lagCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	lags, ok := sampleLag(ctx, c.admin)
	if !ok {
		ch <- prometheus.MustNewConstMetric(scrapeSuccessDesc, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(scrapeSuccessDesc, prometheus.GaugeValue, 1)
	for partition, lag := range lags {
		ch <- prometheus.MustNewConstMetric(lagDesc, prometheus.GaugeValue, float64(lag), events.Topic, events.Group, strconv.Itoa(int(partition)))
	}
}

func sampleLag(ctx context.Context, admin offsetAdmin) (map[int32]int64, bool) {
	commits, err := admin.FetchOffsets(ctx, events.Group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return nil, false
	}
	ends, err := admin.ListEndOffsets(ctx, events.Topic)
	if err != nil || len(ends[events.Topic]) == 0 {
		return nil, false
	}

	lags := make(map[int32]int64, len(ends[events.Topic]))
	var starts kadm.ListedOffsets
	for partition, end := range ends[events.Topic] {
		commit, committed := commits.Lookup(events.Topic, partition)
		if end.Err != nil || end.Offset < 0 || commit.Err != nil {
			return nil, false
		}
		// The consumer starts at the oldest available offset when a partition has no commit.
		next := commit.At
		if !committed || next < 0 {
			if starts == nil {
				starts, err = admin.ListStartOffsets(ctx, events.Topic)
				if err != nil {
					return nil, false
				}
			}
			start, ok := starts.Lookup(events.Topic, partition)
			if !ok || start.Err != nil || start.Offset < 0 {
				return nil, false
			}
			next = start.Offset
		}
		lags[partition] = max(0, end.Offset-next)
	}
	return lags, true
}
