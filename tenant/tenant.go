/*
 * SPDX-FileCopyrightText: © 2017-2025 Istari Digital, Inc.
 * SPDX-License-Identifier: Apache-2.0
 */

// Package tenant is a thin, convenience facade for online tenant clearing on a
// shared Badger database whose keys are laid out as
//
//	tenantID (8 bytes, big-endian) || businessKey (non-empty)
//
// The implementation lives in package badger (DB.DropTenant) and in the
// journal-backed github.com/dgraph-io/badger/v4/tenantclear package.
package tenant

import (
	"github.com/dgraph-io/badger/v4"
)

// Key builds a tenant key: 8-byte big-endian tenant id followed by the
// non-empty business key.
func Key(tenantID uint64, businessKey []byte) []byte {
	return badger.MakeTenantKey(tenantID, businessKey)
}

// Prefix returns the 8-byte tenant prefix for tenantID.
func Prefix(tenantID uint64) []byte {
	return badger.TenantIDPrefix(tenantID)
}

// Clear atomically and online clears all data of tenantID. It is an alias for
// db.DropTenant.
func Clear(db *badger.DB, tenantID uint64) error {
	if db == nil {
		return badger.ErrDBClosed
	}
	return db.DropTenant(tenantID)
}

// Drop is an alias for Clear / db.DropTenant.
func Drop(db *badger.DB, tenantID uint64) error {
	return Clear(db, tenantID)
}

// ClearTenant is an explicit alias matching the tenant-clear vocabulary.
func ClearTenant(db *badger.DB, tenantID uint64) error {
	return Clear(db, tenantID)
}

// DropTenant is an explicit alias matching Badger's Drop* vocabulary.
func DropTenant(db *badger.DB, tenantID uint64) error {
	return Clear(db, tenantID)
}

// ClearPrefix atomically clears all keys with the given raw prefix.
func ClearPrefix(db *badger.DB, prefix []byte) error {
	if db == nil {
		return badger.ErrDBClosed
	}
	return db.DropTenantPrefix(prefix)
}
