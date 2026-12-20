// query_bench_test.go benchmarks all QueryBuilder execution paths against
// file-backed SQLite to measure real disk I/O costs. Covers direct writes,
// queued writes, async/batch submission, and all read variants. Prepared
// statement and context variants isolate the overhead of each feature.

package qwr

import (
	"database/sql"
	"testing"
)

func BenchmarkQuery(b *testing.B) {
	tests := []struct {
		name     string
		seedRows int
		run      func(b *testing.B, manager *Manager)
	}{
		{
			name: "write",
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").Write()
				}
			},
		},
		{
			name: "write prepared",
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").Prepared().Write()
				}
			},
		},
		{
			name: "write with context",
			run: func(b *testing.B, manager *Manager) {
				ctx := b.Context()
				for b.Loop() {
					manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").WithContext(ctx).Write()
				}
			},
		},
		{
			name: "exec",
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").Exec()
				}
			},
		},
		{
			name: "exec prepared",
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").Prepared().Exec()
				}
			},
		},
		{
			name: "exec with context",
			run: func(b *testing.B, manager *Manager) {
				ctx := b.Context()
				for b.Loop() {
					manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").WithContext(ctx).Exec()
				}
			},
		},
		{
			name: "async",
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").Async()
				}
			},
		},
		{
			name: "batch",
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").Batch()
				}
			},
		},
		{
			name:     "read",
			seedRows: 100,
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					rows, err := manager.Query("SELECT id, name FROM bench").Read()
					if err != nil {
						b.Fatal(err)
					}
					rows.Close()
				}
			},
		},
		{
			name:     "read prepared",
			seedRows: 100,
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					rows, err := manager.Query("SELECT id, name FROM bench").Prepared().Read()
					if err != nil {
						b.Fatal(err)
					}
					rows.Close()
				}
			},
		},
		{
			name:     "read with context",
			seedRows: 100,
			run: func(b *testing.B, manager *Manager) {
				ctx := b.Context()
				for b.Loop() {
					rows, err := manager.Query("SELECT id, name FROM bench").WithContext(ctx).Read()
					if err != nil {
						b.Fatal(err)
					}
					rows.Close()
				}
			},
		},
		{
			name:     "read close",
			seedRows: 100,
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					manager.Query("SELECT id, name FROM bench").ReadClose(func(rows *sql.Rows) error {
						for rows.Next() {
							var id int
							var name string
							rows.Scan(&id, &name)
						}
						return nil
					})
				}
			},
		},
		{
			name:     "read row",
			seedRows: 10,
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					row, err := manager.Query("SELECT name FROM bench WHERE id = ?", 1).ReadRow()
					if err != nil {
						b.Fatal(err)
					}
					var name string
					row.Scan(&name)
				}
			},
		},
		{
			name:     "read row prepared",
			seedRows: 10,
			run: func(b *testing.B, manager *Manager) {
				for b.Loop() {
					row, err := manager.Query("SELECT name FROM bench WHERE id = ?", 1).Prepared().ReadRow()
					if err != nil {
						b.Fatal(err)
					}
					var name string
					row.Scan(&name)
				}
			},
		},
	}

	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			manager := benchManager(b, nil, nil)
			defer manager.Close()
			setupBenchTable(b, manager)
			if tt.seedRows > 0 {
				seedBenchRows(b, manager, tt.seedRows)
			}
			tt.run(b, manager)
		})
	}
}

func seedBenchRows(b *testing.B, manager *Manager, n int) {
	b.Helper()
	for i := range n {
		_, err := manager.Query("INSERT INTO bench (name) VALUES (?)", i).Write()
		if err != nil {
			b.Fatalf("failed to seed row %d: %v", i, err)
		}
	}
}
