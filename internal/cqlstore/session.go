package cqlstore

import (
	"context"
	"embed"
	"fmt"
	"strings"

	"github.com/apache/cassandra-gocql-driver/v2"
)

//go:embed migrations/*.cql
var migrations embed.FS

type Store struct {
	Session *gocql.Session
}

func Dial(ctx context.Context, hosts []string, localOnly bool) (*Store, error) {
	cluster := gocql.NewCluster(hosts...)
	cluster.Keyspace = "warehouse"
	cluster.Consistency = gocql.Quorum
	if localOnly {
		// The host-side tests reach a published Docker port; peer addresses are internal to Docker.
		cluster.DisableInitialHostLookup = true
		cluster.Events.DisableNodeStatusEvents = true
		cluster.Events.DisableTopologyEvents = true
	} else {
		cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(gocql.RoundRobinHostPolicy())
	}
	session, err := connect(ctx, cluster)
	if err != nil {
		return nil, fmt.Errorf("connect to warehouse keyspace: %w", err)
	}
	return &Store{Session: session}, nil
}

func Migrate(ctx context.Context, hosts []string) error {
	session, err := connect(ctx, gocql.NewCluster(hosts...))
	if err != nil {
		return fmt.Errorf("connect for Cassandra migrations: %w", err)
	}
	defer session.Close()

	files, err := migrations.ReadDir("migrations")
	if err != nil {
		return err
	}
	for _, file := range files {
		body, err := migrations.ReadFile("migrations/" + file.Name())
		if err != nil {
			return err
		}
		for i, statement := range strings.Split(string(body), ";") {
			statement = strings.TrimSpace(statement)
			if statement == "" {
				continue
			}
			if err := session.Query(statement).ExecContext(ctx); err != nil {
				return fmt.Errorf("migration %s statement %d: %w", file.Name(), i+1, err)
			}
		}
		if err := session.AwaitSchemaAgreement(ctx); err != nil {
			return fmt.Errorf("schema agreement after %s: %w", file.Name(), err)
		}
	}
	return nil
}

func connect(ctx context.Context, cluster *gocql.ClusterConfig) (*gocql.Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type result struct {
		session *gocql.Session
		err     error
	}
	ready := make(chan result)
	go func() {
		// CreateSession has no context, so close any late connection after cancellation.
		session, err := cluster.CreateSession()
		select {
		case ready <- result{session: session, err: err}:
		case <-ctx.Done():
			if session != nil {
				session.Close()
			}
		}
	}()
	select {
	case outcome := <-ready:
		return outcome.session, outcome.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
