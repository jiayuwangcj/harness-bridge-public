package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/migrate"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"os"
	"path/filepath"
	"strings"
)

func main() {
	source := flag.String("source", "", "Stopped, private SQLite control database")
	dsn := flag.String("dsn-file", "", "Private destination DSN file")
	report := flag.String("report", "", "Private report file")
	apply := flag.Bool("apply", false, "Apply migration to an empty destination")
	flag.Parse()
	stage := "arguments"
	fail := func() { fmt.Fprintln(os.Stderr, "control_migration_failed_no_source_changes phase="+stage); os.Exit(1) }
	if !*apply || !filepath.IsAbs(*source) || !filepath.IsAbs(*report) {
		fail()
	}
	info, e := os.Stat(*source)
	if e != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		fail()
	}
	stage = "dsn_file"
	raw, e := privatefile.Read(*dsn)
	if e != nil {
		fail()
	}
	ctx := context.Background()
	stage = "source_open"
	// Immutable is safe only for a clean, stopped/checkpointed source. SQLite
	// otherwise tries to create WAL shared-memory files on a read-only mount.
	if wal, err := os.Stat(*source + "-wal"); err == nil && wal.Size() > 0 {
		stage = "source_uncheckpointed_wal"
		fail()
	} else if err != nil && !os.IsNotExist(err) {
		fail()
	}
	src, e := sql.Open("sqlite", "file:"+*source+"?mode=ro&immutable=1")
	if e != nil {
		fail()
	}
	defer src.Close()
	src.SetMaxOpenConns(1)
	stage = "destination_connect"
	dest, e := drivers.PostgreSQL(ctx, strings.TrimSpace(string(raw)))
	if e != nil {
		fail()
	}
	defer dest.Close()
	stage = "destination_schema"
	if _, e = sqlstore.New(ctx, dest); e != nil {
		fail()
	}
	stage = "copy"
	out, e := migrate.DirectToHub(ctx, src, dest)
	if e != nil {
		for _, known := range []error{p.ErrUnsupported, p.ErrConflict, p.ErrUnavailable} {
			if errors.Is(e, known) {
				stage += "_" + known.Error()
				break
			}
		}
		fail()
	}
	stage = "report"
	encoded, _ := json.Marshal(out)
	if privatefile.Write(*report, encoded) != nil {
		fail()
	}
	fmt.Println(string(encoded))
}
