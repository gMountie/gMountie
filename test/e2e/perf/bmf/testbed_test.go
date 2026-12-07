package bmf

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/suite"
)

type TestbedSuite struct{ suite.Suite }

func TestTestbedSuite(t *testing.T) { suite.Run(t, new(TestbedSuite)) }

// The three CPUs the hosted perf runs actually landed on (2026-12), plus the
// noise forms other runners print.
func (s *TestbedSuite) TestCPUTestbedSlug() {
	for model, want := range map[string]string{
		"INTEL(R) XEON(R) PLATINUM 8573C":               "intel-xeon-platinum-8573c",
		"Intel(R) Xeon(R) 6975P-C":                      "intel-xeon-6975p-c",
		"AMD EPYC 9V74 80-Core Processor":               "amd-epyc-9v74",
		"Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz": "intel-xeon-platinum-8370c",
		"AMD EPYC 7763 64-Core Processor":               "amd-epyc-7763",
		"Intel(R) Core(TM) i7-1185G7 @ 3.00GHz":         "intel-core-i7-1185g7",
		"":                                              "unknown-cpu",
		"  (R) CPU  ":                                   "unknown-cpu",
		strings.Repeat("Very Long Model Name ", 10):     "very-long-model-name-very-long-model-name-very-l",
	} {
		s.Equal(want, CPUTestbedSlug(model), "model %q", model)
	}
}

func (s *TestbedSuite) TestCPUModel() {
	info := "processor\t: 0\nvendor_id\t: GenuineIntel\nmodel name\t: INTEL(R) XEON(R) PLATINUM 8573C\n\nprocessor\t: 1\nmodel name\t: other\n"
	s.Equal("INTEL(R) XEON(R) PLATINUM 8573C", CPUModel(strings.NewReader(info)), "the first CPU's model")
	s.Empty(CPUModel(strings.NewReader("processor\t: 0\nBogoMIPS\t: 50.00\n")), "no model name (some arm64 kernels)")
}
