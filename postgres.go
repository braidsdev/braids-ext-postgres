package main

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler manages a lazy connection pool to a PostgreSQL database.
type Handler struct {
	mu   sync.Mutex
	pool *pgxpool.Pool
}

// NewHandler creates a new postgres handler.
func NewHandler() *Handler {
	return &Handler{}
}

// getPool lazily initialises the connection pool from config.
func (h *Handler) getPool(connStr string) (*pgxpool.Pool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.pool != nil {
		return h.pool, nil
	}

	pool, err := pgxpool.New(context.Background(), connStr)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	h.pool = pool
	return h.pool, nil
}

// Fetch executes the SQL query defined for the requested resource and returns rows.
func (h *Handler) Fetch(req Request) ([]map[string]any, error) {
	connStr := req.Config["connection_string"]
	if connStr == "" {
		return nil, fmt.Errorf("missing config: connection_string")
	}

	pool, err := h.getPool(connStr)
	if err != nil {
		return nil, err
	}

	if req.ConnDef == nil {
		return nil, fmt.Errorf("missing conn_def")
	}
	res, ok := req.ConnDef.Resources[req.Resource]
	if !ok {
		return nil, fmt.Errorf("unknown resource: %s", req.Resource)
	}
	if res.Query == "" {
		return nil, fmt.Errorf("resource %s has no query", req.Resource)
	}

	// Build positional args from path params (sorted by key for deterministic ordering).
	var args []any
	if len(req.PathParams) > 0 {
		keys := make([]string, 0, len(req.PathParams))
		for k := range req.PathParams {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			args = append(args, req.PathParams[k])
		}
	}

	rows, err := pool.Query(context.Background(), res.Query, args...)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer rows.Close()

	cols := rows.FieldDescriptions()
	var records []map[string]any

	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		row := make(map[string]any, len(cols))
		for i, col := range cols {
			row[col.Name] = vals[i]
		}
		records = append(records, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows: %w", err)
	}

	if records == nil {
		records = []map[string]any{}
	}
	return records, nil
}

// Close shuts down the connection pool.
func (h *Handler) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pool != nil {
		h.pool.Close()
	}
}
