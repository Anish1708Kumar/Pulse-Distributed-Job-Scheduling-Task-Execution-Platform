package store

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

// RunMigrations applies all pending migrations from the specified migrations directory
// against the target PostgreSQL database URL.
func RunMigrations(databaseURL string, migrationsDir string) error {
	source, err := iofs.New(os.DirFS(migrationsDir), ".")
	if err != nil {
		return fmt.Errorf("opening migrations directory: %w", err)
	}

	migrationURL, err := url.Parse(databaseURL)
	if err != nil {
		return fmt.Errorf("parsing migration database URL: %w", err)
	}
	switch migrationURL.Scheme {
	case "postgres", "postgresql":
		migrationURL.Scheme = "pgx5"
	}

	m, err := migrate.NewWithSourceInstance("iofs", source, migrationURL.String())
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
