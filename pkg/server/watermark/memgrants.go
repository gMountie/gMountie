package watermark

import "sync"

// MemGrants is an in-memory implementation of the Store grant methods
// (SaveGrants/LoadGrants), for embedding in Store implementations that keep
// the grant table elsewhere or not at all (tests, fakes). The zero value is
// ready to use.
type MemGrants struct {
	mu     sync.Mutex
	order  []string
	tables map[string][]Grant
}

// SaveGrants replaces volume's grant list (empty removes it).
func (m *MemGrants) SaveGrants(volume string, grants []Grant) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tables == nil {
		m.tables = map[string][]Grant{}
	}
	if _, ok := m.tables[volume]; !ok && len(grants) > 0 {
		m.order = append(m.order, volume)
	}
	if len(grants) == 0 {
		delete(m.tables, volume)
		return nil
	}
	m.tables[volume] = append([]Grant(nil), grants...)
	return nil
}

// LoadGrants returns all grants (per volume, in table order).
func (m *MemGrants) LoadGrants() ([]Grant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Grant
	for _, v := range m.order {
		out = append(out, m.tables[v]...)
	}
	return out, nil
}
