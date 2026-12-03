package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/apidocs"
	"soa-smart-warehouse/internal/consumer"
	"soa-smart-warehouse/internal/cqlstore"
	"soa-smart-warehouse/internal/events"
	"soa-smart-warehouse/internal/monitor"
	"soa-smart-warehouse/internal/wms"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && ctx.Err() == nil {
		slog.Error("warehouse service failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("expected mode: init-kafka, init-cassandra, wms, consumer, lag-exporter or healthcheck")
	}
	brokers := strings.Split(env("KAFKA_BROKERS", "kafka:9092"), ",")
	hosts := strings.Split(env("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3"), ",")
	registry := env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")

	switch args[0] {
	case "init-kafka":
		ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		return initKafka(ctx, brokers, registry)
	case "init-cassandra":
		ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
		defer cancel()
		return cqlstore.Migrate(ctx, hosts)
	case "healthcheck":
		if len(args) != 2 {
			return errors.New("healthcheck requires an HTTP URL")
		}
		return checkHTTP(ctx, args[1])
	case "lag-exporter":
		client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			return err
		}
		defer client.Close()
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", monitor.LagHandler(kadm.NewClient(client)))
		return serve(ctx, ":8083", mux)
	case "wms", "consumer":
		setupCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
		schemas, err := events.Load(setupCtx, registry)
		cancel()
		if err != nil {
			return fmt.Errorf("load event schemas: %w", err)
		}
		kafka, err := kgo.NewClient(
			kgo.SeedBrokers(brokers...),
			kgo.RecordPartitioner(consumer.Partitioner),
			kgo.RequiredAcks(kgo.AllISRAcks()),
			kgo.RecordDeliveryTimeout(10*time.Second),
		)
		if err != nil {
			return err
		}
		defer kafka.Close()
		publish := func(ctx context.Context, record *kgo.Record) (*kgo.Record, error) {
			return kafka.ProduceSync(ctx, record).First()
		}
		if args[0] == "wms" {
			mux := wms.New(schemas, publish)
			apidocs.Register(mux)
			return serve(ctx, ":8080", mux)
		}
		return runConsumer(ctx, brokers, hosts, schemas, kafka, publish)
	default:
		return fmt.Errorf("unknown mode %q", args[0])
	}
}

func initKafka(ctx context.Context, brokers []string, registry string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	minISR, retained, maxBytes := "1", "-1", "131072"
	topics := []struct {
		name       string
		partitions int32
		config     map[string]*string
	}{
		{events.Topic, events.Partitions, map[string]*string{
			"min.insync.replicas": &minISR, "retention.ms": &retained, "max.message.bytes": &maxBytes,
		}},
		{events.DLQTopic, 1, map[string]*string{"min.insync.replicas": &minISR}},
	}
	for _, topic := range topics {
		if _, err := admin.CreateTopic(ctx, topic.partitions, 1, topic.config, topic.name); err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create %s: %w", topic.name, err)
		}
	}
	details, err := admin.ListTopics(ctx, events.Topic, events.DLQTopic)
	if err != nil {
		return err
	}
	for _, topic := range topics {
		if detail := details[topic.name]; detail.Err != nil || len(detail.Partitions) != int(topic.partitions) {
			return fmt.Errorf("topic %s requires %d partitions, got %d: %v", topic.name, topic.partitions, len(detail.Partitions), detail.Err)
		}
	}
	return events.Register(ctx, registry)
}

type publishFunc func(context.Context, *kgo.Record) (*kgo.Record, error)

func runConsumer(ctx context.Context, brokers, hosts []string, schemas *events.Schemas, kafka *kgo.Client, publish publishFunc) error {
	setup, cancel := context.WithTimeout(ctx, 30*time.Second)
	store, err := cqlstore.Dial(setup, hosts, false)
	cancel()
	if err != nil {
		return fmt.Errorf("connect Cassandra: %w", err)
	}
	defer store.Session.Close()

	publishDLQ := func(ctx context.Context, record *kgo.Record) error {
		_, err := publish(ctx, record)
		return err
	}
	metrics := monitor.New(kadm.NewClient(kafka))
	processor := consumer.New(store, schemas, publishDLQ, metrics.WriteError)
	processor.Observe = metrics.Observe
	workerCtx, stop := context.WithCancel(ctx)
	defer stop()
	worker := make(chan error, 1)
	go func() {
		worker <- consumer.Run(workerCtx, brokers, func(ctx context.Context, record *kgo.Record) error {
			_, err := processor.Process(ctx, record)
			return err
		})
		stop()
	}()
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		probe, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := kafka.Ping(probe); err != nil {
			http.Error(w, "Kafka unavailable", http.StatusServiceUnavailable)
			return
		}
		if err := store.Ping(probe); err != nil {
			http.Error(w, "Cassandra quorum unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	serverErr := serve(workerCtx, ":8082", mux)
	stop()
	return errors.Join(serverErr, <-worker)
}

func serve(ctx context.Context, address string, handler http.Handler) error {
	server := &http.Server{Addr: address, Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 20 * time.Second}
	stopped := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := server.Shutdown(shutdown); err != nil {
				_ = server.Close()
			}
		case <-stopped:
		}
	}()
	defer close(stopped)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func checkHTTP(ctx context.Context, url string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck HTTP %d", response.StatusCode)
	}
	return nil
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
