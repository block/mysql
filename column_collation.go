// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2026 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

// ColumnCollation reports the collation ID of column index exactly as the
// server sent it in the column definition packet (the field the protocol
// calls character_set). It is 63 (binary) for a number, a temporal value, a
// binary string or a NULL literal. For a non-binary string it is the
// collation of the connection's character_set_results, as the handshake or
// SET NAMES chose it, when that is set, and the column's own collation when
// character_set_results is NULL. Under this driver's default collation a
// latin1 VARCHAR therefore reports 45 (utf8mb4_general_ci), as does a utf8mb4
// one, and its ColumnLength is in utf8mb4 bytes.
//
// It exists for callers that forward column definitions to their own MySQL
// clients, such as a proxy. A client reads a string column's width in
// characters as ColumnLength over the maximum bytes per character of this
// collation's character set, so forwarding the length with a different
// collation misreports the width.
//
// No database/sql interface reports a collation. Reach it with an interface
// assertion on the driver.Rows a driver-level call returns, for example
// QueryResultContext:
//
//	if c, ok := rows.(interface{ ColumnCollation(int) uint16 }); ok {
//		collation = c.ColumnCollation(i)
//	}
func (rows *mysqlRows) ColumnCollation(index int) uint16 {
	return rows.rs.columns[index].charSet
}
