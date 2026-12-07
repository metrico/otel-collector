package jfrparser

import (
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"testing"

	pprof "github.com/google/pprof/profile"
	upstream "github.com/grafana/jfr-parser/pprof"
	profile_types "github.com/metrico/otel-collector/receiver/pyroscopereceiver/types"
	"github.com/stretchr/testify/require"
)

func readRecording(t *testing.T, name string) []byte {
	t.Helper()
	compressed, err := os.Open(filepath.Join("testdata", name))
	require.NoError(t, err)
	defer compressed.Close()
	reader, err := gzip.NewReader(compressed)
	require.NoError(t, err)
	defer reader.Close()
	recording, err := io.ReadAll(reader)
	require.NoError(t, err)
	return recording
}

// async-profiler 4.3+ includes a jdk.types.ChunkHeader constant-pool entry.
// Older jfr-parser versions misread it and reject otherwise valid recordings.
func TestParseAsyncProfiler4(t *testing.T) {
	recording := readRecording(t, "async-profiler-4.5.jfr.gz")

	profiles, err := NewJfrPprofParser().Parse(bytes.NewBuffer(recording), profile_types.Metadata{SampleRateHertz: 1000})
	require.NoError(t, err)
	require.Len(t, profiles, 1)
	profile := profiles[0]
	require.Equal(t, "process_cpu", profile.Type.Type)
	require.Equal(t, []string{"cpu"}, profile.Type.SampleType)
	require.Equal(t, []string{"nanoseconds"}, profile.Type.SampleUnit)
	require.NoError(t, profile.Profile.CheckValid())
	require.NotEmpty(t, profile.Profile.Sample)

	var total int64
	var foundBusyMain bool
	for _, sample := range profile.Profile.Sample {
		require.Len(t, sample.Value, 1)
		require.Positive(t, sample.Value[0])
		total += sample.Value[0]
		for _, location := range sample.Location {
			for _, line := range location.Line {
				if line.Function.Name == "Busy.main" {
					foundBusyMain = true
				}
			}
		}
	}
	// Independently counted with the JDK jfr tool: 258 execution samples at 1 ms each.
	// This total only holds for the checked-in recording; see testdata/README.md before replacing it.
	require.Equal(t, int64(258_000_000), total)
	require.True(t, foundBusyMain, "the recorded Java workload must survive JFR-to-pprof conversion")
	require.Equal(t, []profile_types.SampleType{{
		Key: "cpu:nanoseconds", Sum: total, Count: int32(len(profile.Profile.Sample)),
	}}, profile.ValueAggregation)

	decoded, err := pprof.ParseData(profile.Payload.Bytes())
	require.NoError(t, err)
	require.NoError(t, decoded.CheckValid())
	require.Len(t, decoded.Sample, len(profile.Profile.Sample))
}

// The totals of every sample type must match those of grafana/jfr-parser's own pprof
// converter, which Pyroscope uses for the same recordings.
func TestParseMatchesUpstreamTotals(t *testing.T) {
	const sampleRateHertz = 100
	tests := []struct {
		name      string
		recording func(t *testing.T) []byte
		want      map[string]int64 // pinned totals by "<profile type>/<sample type>", so an upstream change also shows up
	}{
		{
			// async-profiler 3+ wall-clock mode: profiler.WallClockSample events, where one event
			// can stand for several samples. RUNNABLE wall samples also count as CPU.
			name: "wall-clock samples",
			recording: func(t *testing.T) []byte {
				return readRecording(t, "wall_tick_sample.jfr.gz")
			},
			want: map[string]int64{
				"wall/wall":       25_790_000_000, // 2579 samples in 352 events, at 10 ms each
				"process_cpu/cpu": 1_290_000_000,  // 129 RUNNABLE events of one sample each
			},
		},
		{
			// A JFR file can hold several chunks, so the receiver's CPU recording followed by its
			// allocation recording makes one recording with CPU samples before allocation and
			// live-object events. Their counts must not pick up the CPU period.
			name: "cpu then allocation samples",
			recording: func(t *testing.T) []byte {
				cpu, err := os.ReadFile("../testdata/cortex-dev-01__kafka-0__cpu__0.jfr")
				require.NoError(t, err)
				memory, err := os.ReadFile("../testdata/memory_alloc_live_example.jfr")
				require.NoError(t, err)
				return append(cpu, memory...)
			},
			want: map[string]int64{
				"process_cpu/cpu":                  4_780_000_000,
				"memory/alloc_in_new_tlab_objects": 977,
				"memory/alloc_in_new_tlab_bytes":   512_229_376,
				"memory/live":                      976,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recording := tt.recording(t)

			profiles, err := NewJfrPprofParser().Parse(bytes.NewBuffer(recording), profile_types.Metadata{SampleRateHertz: sampleRateHertz})
			require.NoError(t, err)
			got := map[string]int64{}
			for _, p := range profiles {
				require.NoError(t, p.Profile.CheckValid())
				for i, st := range p.Profile.SampleType {
					var sum int64
					for _, s := range p.Profile.Sample {
						sum += s.Value[i]
					}
					got[p.Type.Type+"/"+st.Type] += sum
					require.Contains(t, p.ValueAggregation, profile_types.SampleType{
						Key: st.Type + ":" + st.Unit, Sum: sum, Count: int32(len(p.Profile.Sample)),
					})
				}
			}

			res, err := upstream.ParseJFR(recording, &upstream.ParseInput{SampleRate: sampleRateHertz}, nil)
			require.NoError(t, err)
			wantUpstream := map[string]int64{}
			for _, p := range res.Profiles {
				for i, st := range p.Profile.SampleType {
					for _, s := range p.Profile.Sample {
						wantUpstream[p.Metric+"/"+p.Profile.StringTable[st.Type]] += s.Value[i]
					}
				}
			}

			require.Equal(t, tt.want, got)
			require.Equal(t, wantUpstream, got)
		})
	}
}
