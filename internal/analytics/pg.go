package analytics

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/jackc/pgx/v5"
)

//go:embed schema.sql
var Schema string

// Entry is one access-log row.
type Entry struct {
	Key       string
	Op        string
	Bytes     int64
	LatencyMS float64
	Node      string
	Status    string
}

// KeyCount is an aggregate over the access log.
type KeyCount struct {
	Key   string
	Hits  int64
	Bytes int64
}

// ApplySchema creates the access_log table.
func ApplySchema(ctx context.Context, conn *pgx.Conn) error {
	_, err := conn.Exec(ctx, Schema)
	return err
}

// Record inserts one access.
func Record(ctx context.Context, conn *pgx.Conn, e Entry) error {
	_, err := conn.Exec(ctx, `
		INSERT INTO access_log (key, op, bytes, latency_ms, node, status)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		e.Key, e.Op, e.Bytes, e.LatencyMS, e.Node, e.Status)
	return err
}

// TopKeys returns the busiest keys.
func TopKeys(ctx context.Context, conn *pgx.Conn, limit int) ([]KeyCount, error) {
	if limit <= 0 {
		limit = 10
	}
	rows, err := conn.Query(ctx, `
		SELECT key, COUNT(*) AS hits, COALESCE(SUM(bytes), 0) AS bytes
		FROM access_log
		GROUP BY key
		ORDER BY hits DESC, key ASC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []KeyCount
	for rows.Next() {
		var row KeyCount
		if err := rows.Scan(&row.Key, &row.Hits, &row.Bytes); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("top keys: %w", err)
	}
	return out, nil
}
