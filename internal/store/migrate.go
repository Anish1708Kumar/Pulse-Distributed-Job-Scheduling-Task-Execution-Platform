package store

import (
	"database/sql"
	"fmt"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	_ "github.com/golang-migrate/migrate/v4/source/file"
)

// RunMigrations applies all pending migrations from the specified migrations directory
// against the target PostgreSQL database URL.
func RunMigrations(databaseURL string, migrationsDir string) error {
	sourceURL := fmt.Sprintf("file://%s", migrationsDir)
	
	m, err := migrate.New(sourceURL, databaseURL)
	if err != nil {
		return fmt.Errorf("creating migrate instance: %w", err)
	}
	defer m.Close()

	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("applying migrations up: %w", err)
	}

	return nil
}

// EnsurePgcrypto checks and enables pgcrypto extension if needed.
func EnsurePgcrypto(db *sql.DB) error {
	_, err := db.Exec(`CREATE EXTENSION IF NOT EXISTS "pgcrypto";`)
	return err
}
