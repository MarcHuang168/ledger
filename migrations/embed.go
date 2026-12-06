// Package migrations embeds the SQL schema files so the server binary can
// apply them at startup without needing the files on disk.
package migrations

import "embed"

// FS holds every *.sql file in this directory. Files are applied in name order.
//
//go:embed *.sql
var FS embed.FS
