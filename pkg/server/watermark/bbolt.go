package watermark

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"path/filepath"
	"time"

	"github.com/pkg/errors"
	bolt "go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

var (
	bucketWM     = []byte("wm")
	bucketGrants = []byte("grants") // volume → JSON []Grant (table order)
)

type bboltStore struct {
	db *bolt.DB
}

// OpenBBolt opens (or creates) a bbolt-backed WatermarkStore at path.
// The database is opened WITHOUT NoSync so that every db.Update commits
// durably (msync+fsync) before returning — this is the persist-before-ack
// invariant required by Advance and RevokeGen.
func OpenBBolt(path string) (Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: time.Second})
	if errors.Is(err, bolterrors.ErrTimeout) {
		return nil, errors.Errorf("another gmountie server uses the state folder %s. Stop that one, or give this one "+
			"a folder of its own with the environment variable XDG_STATE_HOME", filepath.Dir(path))
	}
	if err != nil {
		return nil, errors.Wrap(err, "open watermark bbolt")
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		if _, e := tx.CreateBucketIfNotExists(bucketWM); e != nil {
			return e
		}
		_, e := tx.CreateBucketIfNotExists(bucketGrants)
		return e
	}); err != nil {
		_ = db.Close()
		return nil, errors.Wrap(err, "create wm bucket")
	}
	return &bboltStore{db: db}, nil
}

func keyBytes(k Key) []byte {
	// identity\x00volume\x00epoch — NUL separators are safe because none of the
	// three components can contain a NUL byte. epoch="" keeps the legacy
	// (pre-epoch) record distinct from any real epoch via the trailing separator.
	b := make([]byte, len(k.Identity)+1+len(k.Volume)+1+len(k.Epoch))
	n := copy(b, k.Identity)
	b[n] = 0x00
	n++
	n += copy(b[n:], k.Volume)
	b[n] = 0x00
	n++
	copy(b[n:], k.Epoch)
	return b
}

// getRecord reads the Record for k inside an existing transaction.
// Returns a zero Record if the key is absent.
func getRecord(tx *bolt.Tx, k Key) (Record, error) {
	v := tx.Bucket(bucketWM).Get(keyBytes(k))
	if v == nil {
		return Record{}, nil
	}
	var r Record
	if err := json.Unmarshal(v, &r); err != nil {
		return Record{}, errors.Wrap(err, "unmarshal watermark record")
	}
	return r, nil
}

// putRecord encodes and stores r for k inside an existing transaction.
func putRecord(tx *bolt.Tx, k Key, r Record) error {
	v, err := json.Marshal(r)
	if err != nil {
		return errors.Wrap(err, "marshal watermark record")
	}
	return tx.Bucket(bucketWM).Put(keyBytes(k), v)
}

// Get returns the Record for k. Missing key returns a zero Record and nil error.
func (s *bboltStore) Get(k Key) (Record, error) {
	var r Record
	err := s.db.View(func(tx *bolt.Tx) error {
		var e error
		r, e = getRecord(tx, k)
		return e
	})
	return r, errors.Wrap(err, "Get watermark")
}

// Advance raises the watermark to max(current, watermark). The update is
// committed durably (bolt's default sync-on-commit, no NoSync) before return.
func (s *bboltStore) Advance(k Key, watermark uint64) error {
	return errors.Wrap(s.db.Update(func(tx *bolt.Tx) error {
		r, err := getRecord(tx, k)
		if err != nil {
			return err
		}
		if watermark <= r.Watermark {
			return nil // monotone: lower value ignored
		}
		r.Watermark = watermark
		return putRecord(tx, k, r)
	}), "Advance watermark")
}

// RevokeGen adds gen to the revoked-generation set (idempotent — no duplicates).
// The update is committed durably before return.
func (s *bboltStore) RevokeGen(k Key, gen uint64) error {
	return errors.Wrap(s.db.Update(func(tx *bolt.Tx) error {
		r, err := getRecord(tx, k)
		if err != nil {
			return err
		}
		for _, g := range r.RevokedGens {
			if g == gen {
				return nil // already present — idempotent
			}
		}
		r.RevokedGens = append(r.RevokedGens, gen)
		return putRecord(tx, k, r)
	}), "RevokeGen watermark")
}

// NextGen atomically increments GenHi for k and returns the new value.
// The update is committed durably before return.  gen=0 is never returned
// (the first call for a key returns a random base + 1, see randomGenBase).
func (s *bboltStore) NextGen(k Key) (uint64, error) {
	var next uint64
	err := s.db.Update(func(tx *bolt.Tx) error {
		r, err := getRecord(tx, k)
		if err != nil {
			return err
		}
		if r.GenHi == 0 {
			// First gen of this key: start from a random base, so gens are
			// unique across servers, not just within one. A WAL identity
			// (same client cache dir) that meets a second server would
			// otherwise collide on gen 1, and that server's Apply — which
			// only accepts gens it holds for the identity — would take
			// the first server's pending ops as its own.
			base, err := randomGenBase()
			if err != nil {
				return err
			}
			r.GenHi = base
		}
		r.GenHi++
		next = r.GenHi
		return putRecord(tx, k, r)
	})
	if err != nil {
		return 0, errors.Wrap(err, "NextGen watermark")
	}
	return next, nil
}

// SaveGrants durably replaces volume's persisted grant list.
func (s *bboltStore) SaveGrants(volume string, grants []Grant) error {
	return errors.Wrap(s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketGrants)
		if len(grants) == 0 {
			return b.Delete([]byte(volume))
		}
		v, err := json.Marshal(grants)
		if err != nil {
			return errors.Wrap(err, "marshal grants")
		}
		return b.Put([]byte(volume), v)
	}), "SaveGrants")
}

// LoadGrants returns all persisted grants (per volume, in table order).
func (s *bboltStore) LoadGrants() ([]Grant, error) {
	var out []Grant
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketGrants).ForEach(func(_, v []byte) error {
			var gs []Grant
			if err := json.Unmarshal(v, &gs); err != nil {
				return errors.Wrap(err, "unmarshal grants")
			}
			out = append(out, gs...)
			return nil
		})
	})
	return out, errors.Wrap(err, "LoadGrants")
}

// Close closes the underlying bbolt database.
func (s *bboltStore) Close() error {
	return errors.Wrap(s.db.Close(), "close watermark bbolt")
}

// randomGenBase returns a random starting point for a key's gens: below 2^62,
// so gens stay exact through JSON (watermark records) and never wrap.
func randomGenBase() (uint64, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0, errors.Wrap(err, "random gen base")
	}
	return binary.BigEndian.Uint64(b[:]) >> 2, nil
}
