package bmf

import (
	"bufio"
	"io"
	"regexp"
	"strings"
)

// Hosted CI runners are shared VMs on mixed hardware: the same job lands on
// different CPU generations and vendors from run to run, and throughput moves
// with them (a 1.5-3x spread on the metadata micro-benchmarks alone). Naming
// the Bencher testbed after the CPU model keeps every trend line on one kind
// of machine, so a step in a line is the code, not the host.

// CPUModel returns the "model name" of the first CPU in a /proc/cpuinfo
// listing, or "" when there is none (e.g. some arm64 kernels).
func CPUModel(cpuinfo io.Reader) string {
	sc := bufio.NewScanner(cpuinfo)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if ok && strings.TrimSpace(k) == "model name" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

var (
	// Marketing noise that varies with no difference in the silicon: (R)/(TM)
	// marks, the word CPU, the "@ 2.10GHz" nominal clock, the core-count
	// suffix AMD puts in the name, and "Processor".
	cpuNoise  = regexp.MustCompile(`(?i)\((r|tm)\)|\bcpu\b|@\s*[\d.]+\s*ghz|\b\d+-core\b|\bprocessor\b`)
	nonAlnum  = regexp.MustCompile(`[^a-z0-9]+`)
	maxSlugLn = 48
)

// CPUTestbedSlug turns a CPU model name into a testbed-name-safe slug:
// "INTEL(R) XEON(R) PLATINUM 8573C" -> "intel-xeon-platinum-8573c". An empty
// or all-noise model yields "unknown-cpu".
func CPUTestbedSlug(model string) string {
	s := cpuNoise.ReplaceAllString(model, " ")
	s = nonAlnum.ReplaceAllString(strings.ToLower(s), "-")
	s = strings.Trim(s, "-")
	if len(s) > maxSlugLn {
		s = strings.TrimRight(s[:maxSlugLn], "-")
	}
	if s == "" {
		return "unknown-cpu"
	}
	return s
}
