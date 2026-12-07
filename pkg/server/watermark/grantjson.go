package watermark

import (
	"encoding/json"
	"unicode/utf8"
)

// A grant's Root is a directory path: bytes, not UTF-8 text (#263).
// encoding/json would replace an invalid UTF-8 sequence with U+FFFD, so a
// grant restored after a restart would cover a different (or no) subtree.
// Valid roots keep the plain JSON form; an invalid one is also stored as raw
// bytes (base64), which decoding prefers.

type grantJSON Grant

type grantWire struct {
	grantJSON
	RootB []byte `json:",omitempty"`
}

// MarshalJSON stores a Root that isn't valid UTF-8 byte-exact.
func (g Grant) MarshalJSON() ([]byte, error) {
	w := grantWire{grantJSON: grantJSON(g)}
	if !utf8.ValidString(g.Root) {
		w.RootB = []byte(g.Root)
	}
	return json.Marshal(w)
}

// UnmarshalJSON restores a byte-exact Root stored by MarshalJSON.
func (g *Grant) UnmarshalJSON(b []byte) error {
	var w grantWire
	if err := json.Unmarshal(b, &w); err != nil {
		return err
	}
	*g = Grant(w.grantJSON)
	if w.RootB != nil {
		g.Root = string(w.RootB)
	}
	return nil
}
