package qwr_test

import (
	"database/sql"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/jpl-au/qwr"
	"github.com/jpl-au/qwr/profile"
)

func Example() {
	dir, err := os.MkdirTemp("", "qwr-example-*")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("remove temp dir: %v", err)
		}
	}()

	manager, err := qwr.New(filepath.Join(dir, "app.db")).
		Reader(profile.ReadBalanced()).
		Writer(profile.WriteBalanced()).
		Open()
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := manager.Close(); err != nil {
			log.Printf("close manager: %v", err)
		}
	}()

	if _, err := manager.Query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").Exec(); err != nil {
		log.Fatal(err)
	}
	if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", "Alice").Exec(); err != nil {
		log.Fatal(err)
	}

	err = manager.Query("SELECT name FROM users ORDER BY id").ReadClose(func(rows *sql.Rows) error {
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			fmt.Println(name)
		}
		return rows.Err()
	})
	if err != nil {
		log.Fatal(err)
	}

	// Output:
	// Alice
}

func ExampleManager_Transaction() {
	dir, err := os.MkdirTemp("", "qwr-example-*")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("remove temp dir: %v", err)
		}
	}()

	manager, err := qwr.New(filepath.Join(dir, "app.db")).Open()
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := manager.Close(); err != nil {
			log.Printf("close manager: %v", err)
		}
	}()

	if _, err := manager.Query("CREATE TABLE accounts (name TEXT PRIMARY KEY, balance INTEGER)").Exec(); err != nil {
		log.Fatal(err)
	}

	_, err = manager.Transaction().
		Add("INSERT INTO accounts (name, balance) VALUES (?, ?)", "Alice", 100).
		Add("INSERT INTO accounts (name, balance) VALUES (?, ?)", "Bob", 50).
		Add("UPDATE accounts SET balance = balance - ? WHERE name = ?", 25, "Alice").
		Add("UPDATE accounts SET balance = balance + ? WHERE name = ?", 25, "Bob").
		Exec()
	if err != nil {
		log.Fatal(err)
	}

	row, err := manager.Query("SELECT balance FROM accounts WHERE name = ?", "Bob").ReadRow()
	if err != nil {
		log.Fatal(err)
	}
	var balance int
	if err := row.Scan(&balance); err != nil {
		log.Fatal(err)
	}
	fmt.Println(balance)

	// Output:
	// 75
}

func ExampleManager_TransactionFunc() {
	dir, err := os.MkdirTemp("", "qwr-example-*")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("remove temp dir: %v", err)
		}
	}()

	manager, err := qwr.New(filepath.Join(dir, "app.db")).Open()
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := manager.Close(); err != nil {
			log.Printf("close manager: %v", err)
		}
	}()

	if _, err := manager.Query("CREATE TABLE items (position INTEGER NOT NULL)").Exec(); err != nil {
		log.Fatal(err)
	}

	result, err := manager.TransactionFunc(func(tx *sql.Tx) (any, error) {
		var maxPos int
		if err := tx.QueryRow("SELECT COALESCE(MAX(position), 0) FROM items").Scan(&maxPos); err != nil {
			return nil, err
		}
		next := maxPos + 1
		if _, err := tx.Exec("INSERT INTO items (position) VALUES (?)", next); err != nil {
			return nil, err
		}
		return next, nil
	}).Exec()
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(result.Value.(int))

	// Output:
	// 1
}

func ExampleQueryBuilder_ReadClose() {
	dir, err := os.MkdirTemp("", "qwr-example-*")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("remove temp dir: %v", err)
		}
	}()

	manager, err := qwr.New(filepath.Join(dir, "app.db")).Open()
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := manager.Close(); err != nil {
			log.Printf("close manager: %v", err)
		}
	}()

	if _, err := manager.Query("CREATE TABLE users (name TEXT)").Exec(); err != nil {
		log.Fatal(err)
	}
	for _, name := range []string{"Alice", "Bob"} {
		if _, err := manager.Query("INSERT INTO users (name) VALUES (?)", name).Exec(); err != nil {
			log.Fatal(err)
		}
	}

	err = manager.Query("SELECT name FROM users ORDER BY name").ReadClose(func(rows *sql.Rows) error {
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			fmt.Println(name)
		}
		return rows.Err()
	})
	if err != nil {
		log.Fatal(err)
	}

	// Output:
	// Alice
	// Bob
}

func ExampleQueryBuilder_Submit() {
	dir, err := os.MkdirTemp("", "qwr-example-*")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("remove temp dir: %v", err)
		}
	}()

	manager, err := qwr.New(filepath.Join(dir, "app.db")).Open()
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := manager.Close(); err != nil {
			log.Printf("close manager: %v", err)
		}
	}()

	if _, err := manager.Query("CREATE TABLE notes (body TEXT)").Exec(); err != nil {
		log.Fatal(err)
	}

	handle := manager.Query("INSERT INTO notes (body) VALUES (?)", "queued").Submit()
	result, err := handle.Wait()
	if err != nil {
		log.Fatal(err)
	}

	affected, err := result.SQLResult.RowsAffected()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(affected)

	// Output:
	// 1
}

func Example_readOnly() {
	dir, err := os.MkdirTemp("", "qwr-example-*")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("remove temp dir: %v", err)
		}
	}()

	path := filepath.Join(dir, "foreign.db")

	// Create a database outside qwr to simulate another program's file.
	foreign, err := sql.Open("sqlite", path)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := foreign.Exec("CREATE TABLE config (key TEXT, value TEXT); INSERT INTO config VALUES ('env', 'prod')"); err != nil {
		log.Fatal(err)
	}
	if err := foreign.Close(); err != nil {
		log.Fatal(err)
	}

	// Open read-only without modifying the file's journal mode or PRAGMAs.
	manager, err := qwr.New(path).
		Param("mode", "ro").
		EnableWriter(false).
		Reader(profile.ReadOnly()).
		Open()
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := manager.Close(); err != nil {
			log.Printf("close manager: %v", err)
		}
	}()

	row, err := manager.Query("SELECT value FROM config WHERE key = ?", "env").ReadRow()
	if err != nil {
		log.Fatal(err)
	}
	var value string
	if err := row.Scan(&value); err != nil {
		log.Fatal(err)
	}
	fmt.Println(value)

	// Output:
	// prod
}
