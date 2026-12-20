// profile_bench_test.go compares read/write performance across Light,
// Balanced, and Heavy profile pairs. Uses file-backed SQLite so that
// differences in page_size, cache_size, and mmap_size produce
// observable effects on real disk I/O rather than being masked by
// in-memory operation.

package qwr

import (
	"database/sql"
	"testing"

	"github.com/jpl-au/qwr/profile"
)

func BenchmarkProfiles(b *testing.B) {
	profiles := []struct {
		name   string
		reader *profile.Profile
		writer *profile.Profile
	}{
		{"Light", profile.ReadLight(), profile.WriteLight()},
		{"Balanced", profile.ReadBalanced(), profile.WriteBalanced()},
		{"Heavy", profile.ReadHeavy(), profile.WriteHeavy()},
	}

	for _, p := range profiles {
		b.Run(p.name, func(b *testing.B) {
			manager := benchManager(b, p.reader, p.writer)
			setupBenchTable(b, manager)

			b.Run("Write", func(b *testing.B) {
				for b.Loop() {
					if _, err := manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").Write(); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("Exec", func(b *testing.B) {
				for b.Loop() {
					if _, err := manager.Query("INSERT INTO bench (name) VALUES (?)", "alice").Exec(); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("Transaction", func(b *testing.B) {
				for b.Loop() {
					_, err := manager.Transaction().
						Add("INSERT INTO bench (name) VALUES (?)", "alice").
						Add("INSERT INTO bench (name) VALUES (?)", "bob").
						Write()
					if err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("TransactionFunc", func(b *testing.B) {
				for b.Loop() {
					_, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
						if _, err := tx.Exec("INSERT INTO bench (name) VALUES (?)", "alice"); err != nil {
							return nil, err
						}
						if _, err := tx.Exec("INSERT INTO bench (name) VALUES (?)", "bob"); err != nil {
							return nil, err
						}
						return nil, nil
					}).Write()
					if err != nil {
						b.Fatal(err)
					}
				}
			})

			// Seed rows so read benchmarks operate on a non-trivial dataset.
			for i := range 500 {
				if _, err := manager.Query("INSERT INTO bench (name) VALUES (?)", i).Write(); err != nil {
					b.Fatal(err)
				}
			}

			b.Run("ReadRow", func(b *testing.B) {
				for b.Loop() {
					row, err := manager.Query("SELECT name FROM bench WHERE id = ?", 1).ReadRow()
					if err != nil {
						b.Fatal(err)
					}
					var name string
					if err := row.Scan(&name); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("Read", func(b *testing.B) {
				for b.Loop() {
					rows, err := manager.Query("SELECT id, name FROM bench LIMIT 100").Read()
					if err != nil {
						b.Fatal(err)
					}
					if err := rows.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})

			b.Run("ReadClose", func(b *testing.B) {
				for b.Loop() {
					err := manager.Query("SELECT id, name FROM bench LIMIT 100").ReadClose(func(rows *sql.Rows) error {
						for rows.Next() {
							var id int
							var name string
							if err := rows.Scan(&id, &name); err != nil {
								return err
							}
						}
						return rows.Err()
					})
					if err != nil {
						b.Fatal(err)
					}
				}
			})

			// MixedWorkload simulates a common pattern: read-then-write
			// within a single transaction, as used by task positioning
			// and document versioning in llmd.
			b.Run("MixedWorkload", func(b *testing.B) {
				ctx := b.Context()
				for b.Loop() {
					_, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
						var maxID int
						if err := tx.QueryRow("SELECT COALESCE(MAX(id), 0) FROM bench").Scan(&maxID); err != nil {
							return nil, err
						}
						if _, err := tx.Exec("INSERT INTO bench (name) VALUES (?)", "mixed"); err != nil {
							return nil, err
						}
						return nil, nil
					}).WithContext(ctx).Write()
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
