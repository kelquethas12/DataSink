package service

import (
	"VladimirMinion/internal/uncase"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/ClickHouse/clickhouse-go/v2"
	"log"
	"sort"
	"strings"
	"time"
)

type ClickHouse struct {
	Ctx  context.Context
	Conn clickhouse.Conn
}

func NewCH(ctx context.Context, addr, db, user, pass string) (*ClickHouse, error) {
	hostport, proto := detectCH(addr)

	opts := &clickhouse.Options{
		Addr:        []string{hostport},
		Protocol:    proto,
		Auth:        clickhouse.Auth{Database: db, Username: user, Password: pass},
		DialTimeout: 5 * time.Second,
		ReadTimeout: 30 * time.Second,
	}

	conn, err := clickhouse.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("clickhouse open: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("clickhouse ping: %w", err)
	}

	var ver, who, curdb, host string
	var up uint32

	helloCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if qerr := conn.QueryRow(
		helloCtx,
		"SELECT version(), currentUser(), currentDatabase(), hostName(), uptime()",
	).Scan(&ver, &who, &curdb, &host, &up); qerr != nil {
		log.Printf("CH HELLO query failed: %v (addr=%s proto=%v)", qerr, hostport, proto)
	} else {
		log.Printf("CH HELLO version=%s user=%s db=%s host=%s uptime=%d addr=%s proto=%v",
			ver, who, curdb, host, up, hostport, proto)
	}

	return &ClickHouse{Ctx: ctx, Conn: conn}, nil
}

func detectCH(a string) (hostport string, proto clickhouse.Protocol) {
	s := strings.TrimSpace(a)
	if strings.HasPrefix(s, "http://") {
		return strings.TrimPrefix(s, "http://"), clickhouse.HTTP
	}
	if strings.HasPrefix(s, "https://") {
		return strings.TrimPrefix(s, "https://"), clickhouse.HTTP
	}
	if strings.HasSuffix(s, ":8123") {
		return s, clickhouse.HTTP
	}
	return s, clickhouse.Native
}

func (c *ClickHouse) InsertRow(fullTable string, row map[string]any) error {
	if err := c.ensureTable(fullTable); err != nil {
		return err
	}
	if err := c.ensureColumns(fullTable, row); err != nil {
		return err
	}

	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(row); err != nil {
		return err
	}

	q := fmt.Sprintf(`INSERT INTO %s FORMAT JSONEachRow`, quoteIdent(fullTable))

	println(q)
	return c.Conn.AsyncInsert(
		c.Ctx, q, true, &buf,
		clickhouse.WithSettings(clickhouse.Settings{
			"async_insert":                     0,
			"wait_for_async_insert":            1,
			"input_format_skip_unknown_fields": 0,
			"input_format_null_as_default":     0,
		}),
	)
}

func (c *ClickHouse) InsertBatch(fullTable string, rows []map[string]any) error {
	if err := c.ensureTable(fullTable); err != nil {
		return err
	}
	allCols := map[string]any{}
	for _, r := range rows {
		for k, v := range r {
			allCols[k] = v
		}
	}
	if err := c.ensureColumns(fullTable, allCols); err != nil {
		return err
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, r := range rows {
		_ = enc.Encode(r)
	}

	q := fmt.Sprintf(`INSERT INTO %s FORMAT JSONEachRow`, quoteIdent(fullTable))

	return c.Conn.AsyncInsert(
		c.Ctx, q, true, &buf,
		clickhouse.WithSettings(clickhouse.Settings{
			"async_insert":                     0,
			"wait_for_async_insert":            1,
			"input_format_skip_unknown_fields": 0,
			"input_format_null_as_default":     0,
		}),
	)
}

func (c *ClickHouse) ensureTable(fullTable string) error {
	db, _ := splitDBTable(fullTable)
	if db != "" {
		if err := c.Conn.Exec(c.Ctx, "CREATE DATABASE IF NOT EXISTS "+quoteIdent(db)); err != nil {
			return err
		}
	}
	create := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			_ts DateTime64(3) DEFAULT now()
		) ENGINE=MergeTree
		ORDER BY _ts`, quoteIdent(fullTable))
	return c.Conn.Exec(c.Ctx, create)
}

func (c *ClickHouse) ensureColumns(fullTable string, row map[string]any) error {
	db, tbl := splitDBTable(fullTable)

	rows, err := c.Conn.Query(c.Ctx, `
		SELECT name, type FROM system.columns
		WHERE table = ? AND database = if(? = '', currentDatabase(), ?)`,
		tbl, db, db)
	if err != nil {
		return err
	}
	defer rows.Close()

	exists := map[string]string{}
	for rows.Next() {
		var name, typ string
		if err := rows.Scan(&name, &typ); err != nil {
			return err
		}
		exists[name] = typ
	}
	fmt.Printf("CH columns existing %s: %+v\n", fullTable, exists)

	for col, val := range row {
		if _, ok := exists[col]; ok {
			continue
		}
		chType := uncase.ToCHType(val)
		fmt.Printf("CH add column %s.%s %s (from Go type %T)\n", fullTable, col, chType, val)

		alter := fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s",
			quoteIdent(fullTable), quoteIdent(col), chType)
		if err := c.Conn.Exec(c.Ctx, alter); err != nil {
			return err
		}
	}
	return nil
}

func quoteIdent(full string) string {
	parts := strings.Split(full, ".")
	for i, p := range parts {
		parts[i] = "`" + strings.ReplaceAll(p, "`", "``") + "`"
	}
	return strings.Join(parts, ".")
}

func splitDBTable(full string) (string, string) {
	ps := strings.SplitN(full, ".", 2)
	if len(ps) == 2 {
		return ps[0], ps[1]
	}
	return "", full
}

func (c *ClickHouse) InsertRowSQL(fullTable string, row map[string]any) error {
	if err := c.ensureTable(fullTable); err != nil {
		return err
	}
	if err := c.ensureColumns(fullTable, row); err != nil {
		return err
	}

	keys := make([]string, 0, len(row))
	for k := range row {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	ph := make([]string, len(keys))
	args := make([]any, 0, len(keys))
	for i, k := range keys {
		ph[i] = "?"
		args = append(args, row[k])
	}

	cols := make([]string, len(keys))
	for i, k := range keys {
		cols[i] = quoteIdent(k)
	}

	q := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
		quoteIdent(fullTable),
		strings.Join(cols, ", "),
		strings.Join(ph, ", "),
	)

	return c.Conn.Exec(c.Ctx, q, args...)
}
