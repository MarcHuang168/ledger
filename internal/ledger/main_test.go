package ledger_test

import (
	"os"
	"testing"

	"github.com/MarcHuang168/ledger/internal/testdb"
)

// The package's tests share one PostgreSQL container; testdb.Main removes it
// when they are done.
func TestMain(m *testing.M) {
	os.Exit(testdb.Main(m))
}
