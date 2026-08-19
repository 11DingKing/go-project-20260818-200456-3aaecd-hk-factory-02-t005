// Package eqms holds repository-root assets such as the embedded SQL migration
// files. Keeping the embed at the root lets the canonical migrations/ directory
// be the single source of truth for schema changes.
package eqms

import "embed"

// MigrationFiles embeds the SQL migration files committed under migrations/.
// The persistence layer reads from this so the running binary is self-contained
// and does not depend on a migrations directory existing on disk at runtime.
//
//go:embed migrations/*.sql
var MigrationFiles embed.FS
