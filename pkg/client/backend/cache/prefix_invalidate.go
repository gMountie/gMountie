package cache

import "strings"

// subtreePred reports whether a path-keyed cache key is `path` itself or a
// descendant (`path + "/..."`). It deliberately excludes siblings that merely
// share a string prefix — "a" must not match "ab", only "a" and "a/...". Used
// for subtree invalidation on a directory rename / recursive delete.
func subtreePred(path string) func(key string) bool {
	slash := path + "/"
	return func(k string) bool {
		return k == path || strings.HasPrefix(k, slash)
	}
}

// invalidatePrefix removes every cached chunk under path and its descendants,
// across BOTH tiers. Data keys are chunkKey(p, idx) == p + "\x00" + idx, so the
// path's own chunks match the "\x00" boundary and descendants match the "/"
// boundary — neither matches a sibling like "ab". Generations are bumped first
// (see invalidatePath) so in-flight reads/persists under the subtree are
// dropped. The data store's per-key remover is a no-op, so the disk tier is
// cleared explicitly here: previously a rename over a cached path left the
// replaced file's chunks on disk, served after memory eviction.
func (c *dataCache) invalidatePrefix(path string) {
	c.bumpGenPrefix(path)
	ownChunks := path + "\x00"
	descendants := path + "/"
	c.st.removeMatching(func(k string) bool {
		return strings.HasPrefix(k, ownChunks) || strings.HasPrefix(k, descendants)
	})
	if c.persistCleaner != nil {
		c.persistCleaner(path)
	}
	if c.persistPrefixCleaner != nil {
		c.persistPrefixCleaner(descendants)
	}
}

// invalidatePrefix drops the xattr-name lists for path and its descendants
// (memory-only cache — no disk tier).
func (c *xattrCache) invalidatePrefix(path string) {
	c.st.removeMatching(subtreePred(path))
}

// invalidatePrefix drops cached getxattr values for path and its descendants.
func (c *getXAttrCache) invalidatePrefix(path string) {
	pred := subtreePred(path)
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.m {
		if pred(k) {
			delete(c.m, k)
		}
	}
}

// invalidatePrefix drops cached Access decisions for path and its descendants.
func (c *accessCache) invalidatePrefix(path string) {
	pred := subtreePred(path)
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.m {
		if pred(k) {
			delete(c.m, k)
		}
	}
}
