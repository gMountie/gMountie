package wal

import (
	"encoding/json"
	"unicode/utf8"
)

// File names are bytes, not UTF-8 text (#263), but encoding/json replaces an
// invalid UTF-8 sequence in a string with U+FFFD: a deferred op on such a name
// would be stored, and replayed, under a different name. Op's JSON keeps the
// plain string form for valid names (the log format is unchanged for them) and
// adds a raw-bytes copy (base64) for each name that isn't valid UTF-8, which
// decoding prefers.

// opJSON is Op without its methods, so marshalling it does not recurse.
type opJSON Op

type opWire struct {
	opJSON
	PathB      []byte `json:",omitempty"`
	NewPathB   []byte `json:",omitempty"`
	XattrNameB []byte `json:",omitempty"`
}

func rawIfInvalid(s string) []byte {
	if utf8.ValidString(s) {
		return nil
	}
	return []byte(s)
}

// MarshalJSON stores names that aren't valid UTF-8 byte-exact.
func (op Op) MarshalJSON() ([]byte, error) {
	return json.Marshal(opWire{
		opJSON:     opJSON(op),
		PathB:      rawIfInvalid(op.Path),
		NewPathB:   rawIfInvalid(op.NewPath),
		XattrNameB: rawIfInvalid(op.XattrName),
	})
}

// UnmarshalJSON restores byte-exact names stored by MarshalJSON.
func (op *Op) UnmarshalJSON(b []byte) error {
	var w opWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*op = Op(w.opJSON)
	if w.PathB != nil {
		op.Path = string(w.PathB)
	}
	if w.NewPathB != nil {
		op.NewPath = string(w.NewPathB)
	}
	if w.XattrNameB != nil {
		op.XattrName = string(w.XattrNameB)
	}
	return nil
}
