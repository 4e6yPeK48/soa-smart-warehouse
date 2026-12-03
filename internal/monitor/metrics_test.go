package monitor

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"soa-smart-warehouse/internal/events"
)

type offsetFixture struct {
	end     kadm.ListedOffsets
	start   kadm.ListedOffsets
	commits kadm.OffsetResponses
	err     error
}

func (f offsetFixture) ListEndOffsets(_ context.Context, topics ...string) (kadm.ListedOffsets, error) {
	if len(topics) != 1 || topics[0] != events.Topic {
		return nil, fmt.Errorf("unexpected topics %q", topics)
	}
	return f.end, nil
}

func (f offsetFixture) ListStartOffsets(_ context.Context, topics ...string) (kadm.ListedOffsets, error) {
	if len(topics) != 1 || topics[0] != events.Topic {
		return nil, fmt.Errorf("unexpected topics %q", topics)
	}
	return f.start, nil
}

func (f offsetFixture) FetchOffsets(_ context.Context, group string) (kadm.OffsetResponses, error) {
	if group != events.Group {
		return nil, fmt.Errorf("unexpected group %q", group)
	}
	return f.commits, f.err
}

func TestLagMetricsUseCommitsAndLogStart(t *testing.T) {
	fixture := offsetFixture{
		end: kadm.ListedOffsets{events.Topic: {
			0: {Topic: events.Topic, Partition: 0, Offset: 9},
			1: {Topic: events.Topic, Partition: 1, Offset: 18},
			2: {Topic: events.Topic, Partition: 2, Offset: 1},
		}},
		start: kadm.ListedOffsets{events.Topic: {
			1: {Topic: events.Topic, Partition: 1, Offset: 10},
		}},
		commits: kadm.OffsetResponses{events.Topic: {
			0: {Offset: kadm.Offset{Topic: events.Topic, Partition: 0, At: 7}},
			2: {Offset: kadm.Offset{Topic: events.Topic, Partition: 2, At: 2}},
		}},
	}
	body := scrape(t, lagHandler(fixture))
	requireSample(t, body, "consumer_lag_scrape_success 1")
	for partition, lag := range []int{2, 8, 0} {
		requireSample(t, body, fmt.Sprintf(`consumer_lag{group="warehouse-state-consumer",partition="%d",topic="warehouse-events"} %d`, partition, lag))
	}
}

func TestLagMetricsForNewGroup(t *testing.T) {
	fixture := offsetFixture{
		end:   kadm.ListedOffsets{events.Topic: {0: {Topic: events.Topic, Offset: 20}}},
		start: kadm.ListedOffsets{events.Topic: {0: {Topic: events.Topic, Offset: 13}}},
		err:   kerr.GroupIDNotFound,
	}
	body := scrape(t, lagHandler(fixture))
	requireSample(t, body, "consumer_lag_scrape_success 1")
	requireSample(t, body, `consumer_lag{group="warehouse-state-consumer",partition="0",topic="warehouse-events"} 7`)
}

func TestLagMetricsReportOffsetErrorWithoutFalseZero(t *testing.T) {
	fixture := offsetFixture{
		end: kadm.ListedOffsets{events.Topic: {
			0: {Topic: events.Topic, Offset: 9},
			1: {Topic: events.Topic, Partition: 1, Err: kerr.LeaderNotAvailable},
		}},
		commits: kadm.OffsetResponses{events.Topic: {
			0: {Offset: kadm.Offset{Topic: events.Topic, At: 7}},
		}},
	}
	body := scrape(t, lagHandler(fixture))
	requireSample(t, body, "consumer_lag_scrape_success 0")
	if strings.Contains(body, "consumer_lag{") {
		t.Fatalf("incomplete sample exposed lag:\n%s", body)
	}
}

func TestProcessingMetricsCountOnlyAppliedEvents(t *testing.T) {
	metrics := newMetrics(offsetFixture{err: kerr.GroupAuthorizationFailed})
	metrics.Observe(events.ProductReceived, "applied", 100*time.Millisecond)
	metrics.Observe(events.ProductReceived, "duplicate", 50*time.Millisecond)
	metrics.Observe(events.OrderCreated, "dead-letter", 50*time.Millisecond)
	metrics.WriteError()
	body := scrape(t, metrics.Handler())

	for _, eventType := range events.Types {
		count := 0
		if eventType == events.ProductReceived {
			count = 1
		}
		requireSample(t, body, fmt.Sprintf(`events_processed_total{event_type="%s"} %d`, eventType, count))
	}
	requireSample(t, body, "event_processing_duration_seconds_count 3")
	requireSample(t, body, "cassandra_write_errors_total 1")
	requireSample(t, body, "consumer_lag_scrape_success 0")
}

func scrape(t *testing.T, handler http.Handler) string {
	t.Helper()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status %d: %s", response.Code, response.Body)
	}
	return response.Body.String()
}

func requireSample(t *testing.T, body, sample string) {
	t.Helper()
	if !strings.Contains("\n"+body, "\n"+sample+"\n") {
		t.Errorf("missing sample %q in:\n%s", sample, body)
	}
}
