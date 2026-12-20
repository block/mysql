// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

import (
	"context"
	"database/sql/driver"
	"testing"
)

// TestColumnCollationIsTheServersCollation checks ColumnCollation against the
// collation IDs MySQL sends, on both the text and the binary protocol. With
// character_set_results NULL the server sends each string column's own
// collation; with it set, the results collation for every non-binary string.
// Numbers and binary strings report binary (63) either way.
func TestColumnCollationIsTheServersCollation(t *testing.T) {
	runTestsParallel(t, dsn, func(dbt *DBTest, tbl string) {
		ctx := context.Background()
		dbt.mustExec("CREATE TABLE " + tbl + " (" +
			"mb4 VARCHAR(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, " +
			"l1 VARCHAR(8) CHARACTER SET latin1 COLLATE latin1_swedish_ci, " +
			"asc_ci CHAR(2) CHARACTER SET ascii COLLATE ascii_general_ci, " +
			"vb VARBINARY(8), i INT)")
		query := "SELECT mb4, l1, asc_ci, vb, i FROM " + tbl

		conn, err := dbt.db.Conn(ctx)
		if err != nil {
			dbt.Fatalf("Conn: %v", err)
		}
		defer conn.Close()

		var results uint16
		if err := conn.QueryRowContext(ctx, "SELECT ID FROM information_schema.COLLATIONS WHERE COLLATION_NAME = @@collation_connection").Scan(&results); err != nil {
			dbt.Fatalf("results collation: %v", err)
		}
		if results == binaryCollationID {
			dbt.Fatalf("connection's results collation is binary; the test needs a text one")
		}

		// The protocol is named in each error.
		check := func(setting string, want []uint16) {
			if err := conn.Raw(func(dc any) error {
				verify := func(protocol string, rows driver.Rows) {
					defer rows.Close()
					collator, ok := rows.(interface{ ColumnCollation(int) uint16 })
					if !ok {
						dbt.Fatalf("%s rows %T have no ColumnCollation", protocol, rows)
					}
					for i, w := range want {
						if got := collator.ColumnCollation(i); got != w {
							dbt.Errorf("%s, %s column %d: ColumnCollation %d, want %d", setting, protocol, i, got, w)
						}
					}
				}
				text, err := dc.(driver.QueryerContext).QueryContext(ctx, query, nil)
				if err != nil {
					return err
				}
				verify("text", text)

				stmt, err := dc.(driver.ConnPrepareContext).PrepareContext(ctx, query)
				if err != nil {
					return err
				}
				defer stmt.Close()
				binary, err := stmt.(driver.StmtQueryContext).QueryContext(ctx, nil)
				if err != nil {
					return err
				}
				verify("binary", binary)
				return nil
			}); err != nil {
				dbt.Fatalf("Raw: %v", err)
			}
		}

		check("character_set_results set", []uint16{results, results, results, binaryCollationID, binaryCollationID})

		if _, err := conn.ExecContext(ctx, "SET character_set_results = NULL"); err != nil {
			dbt.Fatalf("SET character_set_results: %v", err)
		}
		// utf8mb4_bin is 46, latin1_swedish_ci 8, ascii_general_ci 11.
		check("character_set_results NULL", []uint16{46, 8, 11, binaryCollationID, binaryCollationID})
	})
}
