package persist

import (
	stderrors "errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/pkg/errors"
	bolt "go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
	"go.uber.org/zap"

	"go.gmountie.dev/gmountie/pkg/utils/log"
)

// openMeta opens meta.db. A damaged one is deleted and made anew (wiped = true;
// the caller deletes the chunks): it is only a cache, and bbolt panics on a bad
// page, so every later mount would crash too. The check runs on every open, as
// neither a clean close nor the file size proves that the pages are sound.
func openMeta(root string) (db *bolt.DB, wiped bool, err error) {
	path := filepath.Join(root, "meta.db")
	db, wiped, err = tryOpenMeta(path)
	if err == nil || !isDamage(err) {
		return db, wiped, err
	}
	log.Log.Warn("the cache index is damaged; starting with an empty cache",
		zap.String("path", path), zap.Error(err))
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return nil, false, errors.Wrap(err, "remove damaged meta.db")
	}
	db, _, err = tryOpenMeta(path)
	return db, true, err
}

// damageError is a meta.db whose content makes no sense.
type damageError struct{ cause any }

func (e damageError) Error() string { return fmt.Sprintf("damaged meta.db: %v", e.cause) }

// isDamage tells a file that is damaged from one that cannot be opened (no
// permission, disk full, in use).
func isDamage(err error) bool {
	var errno syscall.Errno
	return !stderrors.As(err, &errno) && !stderrors.Is(err, bolterrors.ErrTimeout)
}

// tryOpenMeta opens the index and reads all of it. A panic or a
// memory fault on the way is reported as damage. The database is then left
// open: closing it could wait for a lock the panic left held.
func tryOpenMeta(path string) (db *bolt.DB, wiped bool, err error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if r := recover(); r != nil {
			db, wiped, err = nil, false, damageError{r}
		}
	}()
	db, err = bolt.Open(path, 0o600, &bolt.Options{Timeout: time.Second, NoSync: true})
	if err != nil {
		return nil, false, errors.Wrap(err, "open meta.db")
	}
	if err := verifyMeta(db, path); err != nil {
		_ = db.Close()
		return nil, false, err
	}
	wiped, err = ensureSchema(db)
	if err != nil {
		_ = db.Close()
		return nil, false, err
	}
	return db, wiped, nil
}

// verifyMeta reads every entry, here where a fault can be caught, and then lets
// bbolt check its page bookkeeping.
func verifyMeta(db *bolt.DB, path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return errors.Wrap(err, "stat meta.db")
	}
	return db.View(func(tx *bolt.Tx) error {
		if tx.Size() > fi.Size() {
			return damageError{"file is cut short"}
		}
		var sum byte
		if err := tx.ForEach(func(_ []byte, b *bolt.Bucket) error {
			return b.ForEach(func(k, v []byte) error {
				for _, c := range k {
					sum ^= c
				}
				for _, c := range v {
					sum ^= c
				}
				return nil
			})
		}); err != nil {
			return damageError{err}
		}
		_ = sum
		var first error
		for err := range tx.Check() { // to the end: it blocks on unread errors
			if first == nil {
				first = damageError{err}
			}
		}
		return first
	})
}
