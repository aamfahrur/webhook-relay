package store_test

import (
	"os"
	"testing"

	"github.com/aamfahrur/webhook-relay/internal/testdb"
)

// Databases from before migrations were tracked have only the first schema.
func TestMigrateUpgradesUntrackedDatabase(t *testing.T) {
	st, db := testdb.New(t)
	ctx := t.Context()
	initial, err := os.ReadFile("migrations/001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		`DROP TABLE events, endpoints, schema_migrations`,
		string(initial),
		`INSERT INTO endpoints (id, name, target_url) VALUES ('ep_1', 'old', 'http://example.com');
		 INSERT INTO events (id, endpoint_id, headers, raw_query, body, status, attempts)
		 VALUES ('evt_1', 'ep_1', '{}', '', 'x', 'failed', 1)`,
	} {
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Replay(ctx, "evt_1"); err != nil {
		t.Fatal(err)
	}
	if j := claim(t, st); j.EventID != "evt_1" || j.Try != 1 {
		t.Errorf("job = %+v, want evt_1 on its first try", j)
	}
}
