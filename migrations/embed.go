// Package migrations embeds the SQL files so the single binary can migrate
// a fresh database without a separate tool.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
