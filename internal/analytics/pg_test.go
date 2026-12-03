package analytics

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestSchemaMentionsAccessLog(t *testing.T) {
	if !strings.Contains(Schema, "access_log") || !strings.Contains(Schema, "latency_ms") {
		t.Fatal("schema is missing the access log table")
	}
}

func TestTopKeys(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if err := ApplySchema(ctx, conn); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `DELETE FROM access_log`); err != nil {
		t.Fatal(err)
	}
	samples := []Entry{
		{Key: "a", Op: "GET", Bytes: 10, LatencyMS: 1, Node: "chunk-0", Status: "ok"},
		{Key: "a", Op: "GET", Bytes: 10, LatencyMS: 1, Node: "chunk-1", Status: "ok"},
		{Key: "b", Op: "PUT", Bytes: 4, LatencyMS: 2, Node: "chunk-2", Status: "ok"},
	}
	for _, sample := range samples {
		if err := Record(ctx, conn, sample); err != nil {
			t.Fatal(err)
		}
	}
	top, err := TopKeys(ctx, conn, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(top) != 2 || top[0].Key != "a" || top[0].Hits != 2 || top[0].Bytes != 20 {
		t.Fatalf("top %+v", top)
	}
}
