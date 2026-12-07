package assistant

import (
	"os"
	"strings"
	"testing"
)

func TestGitHubWatchMigrationMatchesSQLite(t *testing.T) {
	migration, err := os.ReadFile("../../migrations/008_github_watches.sql")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sqliteSchema, strings.TrimSpace(string(migration))) {
		t.Fatal("watched repository schemas diverged")
	}
}
