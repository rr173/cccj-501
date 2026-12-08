// Package snapdb provides named, read-only snapshots over an embedded Badger
// key/value database.
//
// # Model
//
// A snapshot is a committed view of the database at one point in time:
//
//   - Every write whose commit finished before CreateSnapshot returns is
//     included.
//   - A transaction that commits while CreateSnapshot is running is either
//     fully visible or fully invisible; its changes can never be split.
//   - Later overwrites and deletes do not change an existing snapshot.
//   - Opening the same snapshot name any number of times always yields the
//     same historical contents.
//
// Snapshots are identified by an arbitrary non-empty name. Creating an
// existing name fails with ErrSnapshotExists; opening or deleting a missing
// name fails with ErrSnapshotNotFound.
//
// # Storage model
//
// Snapshots do not hold long-lived Badger read transactions, so ordinary
// compaction keeps reclaiming overwritten history. Instead, the first time a
// key is modified after a snapshot exists, its pre-modification value (or a
// deletion marker) is copied once into a reserved key namespace owned by that
// snapshot. Snapshot reads merge that private namespace with still-live
// versions committed at or before the snapshot timestamp.
//
// All snapshot metadata and preserved values live inside the same Badger
// database and the same write transactions as user data, so crash recovery is
// Badger's standard WAL replay: a committed snapshot is recovered intact and
// an uncommitted name change or key write never takes effect.
//
// User keys beginning with 0x00 are reserved and rejected on write.
//
// # Example
//
//	db, err := snapdb.Open("data", snapdb.Config{ValueThreshold: 1 << 20})
//	if err != nil { log.Fatal(err) }
//	defer db.Close()
//
//	_ = db.Update(func(txn *snapdb.Txn) error {
//	    return txn.Set([]byte("greeting"), []byte("hello"))
//	})
//
//	if _, err := db.CreateSnapshot("monday"); err != nil {
//	    log.Fatal(err)
//	}
//
//	view, err := db.OpenSnapshot("monday")
//	if err != nil { log.Fatal(err) }
//	defer view.Discard()
//	v, err := view.Get([]byte("greeting")) // "hello", forever
//
//	it := view.NewIterator(snapdb.IteratorConfig{Prefix: []byte("greet")})
//	defer it.Close()
//	for ; it.Valid(); it.Next() {
//	    _ = it.Key()
//	    _ = it.Value()
//	}
//
//	if err := db.DeleteSnapshot("monday"); err != nil {
//	    log.Fatal(err)
//	}
package snapdb
