// This test runs in a temporary copy of Prometheus v3.16.0's promqltest package. The
// upstream parser, storage, expected assertions and derived queries all run.
// Only the fixtures and reference responses cross into the Hourwing replay.
package promqltest

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

const referenceRevision = "e2e28adeee2c5883d000fc82aca6008cfbf7e96d"
const referenceArchiveSHA = "2709a3bd43f9d15e0cecfc33ab473d011e2a69ab29265b91398cc1b8561403c0"

type captureEngine struct {
	promql.QueryEngine
	checks []map[string]any
}

type captureQuery struct {
	promql.Query
	record map[string]any
}

func (q *captureQuery) Exec(ctx context.Context) *promql.Result {
	result := q.Query.Exec(ctx)
	if result.Err != nil {
		q.record["errorType"] = "execution"
		q.record["error"] = result.Err.Error()
		return result
	}
	warnings, infos := result.Warnings.AsStrings(q.String(), 10, 10)
	q.record["warnings"], q.record["infos"] = warnings, infos
	q.record["resultType"] = result.Value.Type()
	// Exec results are owned by the upstream engine until Query.Close().
	value, err := json.Marshal(result.Value)
	if err != nil {
		panic(err)
	}
	if string(value) == "null" && (result.Value.Type() == "vector" || result.Value.Type() == "matrix") {
		value = []byte("[]")
	}
	q.record["result"] = json.RawMessage(value)
	return result
}

func (engine *captureEngine) record(q promql.Query, err error, request map[string]any) (promql.Query, error) {
	engine.checks = append(engine.checks, request)
	if err != nil {
		request["errorType"] = "bad_data"
		request["error"] = fmt.Sprintf("invalid parameter %q: %s", "query", err)
		return nil, err
	}
	return &captureQuery{q, request}, nil
}

func (engine *captureEngine) NewInstantQuery(ctx context.Context, s storage.Queryable, opts promql.QueryOpts, expr string, at time.Time) (promql.Query, error) {
	q, err := engine.QueryEngine.NewInstantQuery(ctx, s, opts, expr, at)
	return engine.record(q, err, map[string]any{"expr": expr, "at": at.UnixMilli()})
}

func (engine *captureEngine) NewRangeQuery(ctx context.Context, s storage.Queryable, opts promql.QueryOpts, expr string, start, end time.Time, step time.Duration) (promql.Query, error) {
	q, err := engine.QueryEngine.NewRangeQuery(ctx, s, opts, expr, start, end, step)
	return engine.record(q, err, map[string]any{"expr": expr, "start": start.UnixMilli(), "end": end.UnixMilli(), "step": step.Milliseconds()})
}

type fixtureSeries struct {
	metric  labels.Labels
	samples []sampleST
}

type captureAppender map[string]*fixtureSeries

func (series captureAppender) Append(_ storage.SeriesRef, metric labels.Labels, st, ts int64, v float64, h *histogram.Histogram, fh *histogram.FloatHistogram, _ storage.AppendV2Options) (storage.SeriesRef, error) {
	key := metric.String()
	if series[key] == nil {
		series[key] = &fixtureSeries{metric: metric}
	}
	if h != nil {
		fh = h.ToFloat(nil)
	}
	series[key].samples = append(series[key].samples, sampleST{Sample: promql.Sample{T: ts, F: v, H: fh}, ST: st})
	return 0, nil
}

func (captureAppender) Commit() error   { return nil }
func (captureAppender) Rollback() error { return nil }

// The generated proto3 marshaler elides both signs of zero. Append the
// fixed64 value field explicitly for -0, which PromQL can observe (1/x).
func signedZeroField(value float64) []byte {
	if value == 0 && math.Signbit(value) {
		return []byte{9, 0, 0, 0, 0, 0, 0, 0, 128}
	}
	return nil
}

func (series captureAppender) packet() (map[string]any, error) {
	var keys []string
	floats, histograms, custom, startTimestamps := 0, 0, 0, 0
	for key, row := range series {
		keys = append(keys, key)
		for _, s := range row.samples {
			if s.ST != 0 {
				startTimestamps++
			}
			if s.H == nil {
				floats++
			} else {
				histograms++
				if s.H.UsesCustomBuckets() {
					custom++
				}
			}
		}
	}
	// Custom boundaries are a nonstandard extension of the v1 message. v2
	// defines them explicitly and also preserves nonzero start timestamps.
	useV2 := startTimestamps != 0 || custom != 0
	sort.Strings(keys)
	var v1 prompb.WriteRequest
	var v2 writev2.Request
	symbols := writev2.NewSymbolTable()
	// One sample per entry keeps mixed float/histogram sequences ordered on
	// the wire, including their start timestamps for Remote Write 2.0.
	for _, key := range keys {
		row := series[key]
		for _, s := range row.samples {
			if useV2 {
				ts := writev2.TimeSeries{LabelsRefs: symbols.SymbolizeLabels(row.metric, nil)}
				if s.H == nil {
					ts.Samples = []writev2.Sample{{Timestamp: s.T, Value: s.F, StartTimestamp: s.ST, XXX_unrecognized: signedZeroField(s.F)}}
				} else {
					ts.Histograms = []writev2.Histogram{writev2.FromFloatHistogram(s.ST, s.T, s.H)}
				}
				v2.Timeseries = append(v2.Timeseries, ts)
			} else {
				ts := prompb.TimeSeries{Labels: prompb.FromLabels(row.metric, nil)}
				if s.H == nil {
					ts.Samples = []prompb.Sample{{Timestamp: s.T, Value: s.F, XXX_unrecognized: signedZeroField(s.F)}}
				} else {
					ts.Histograms = []prompb.Histogram{prompb.FromFloatHistogram(s.T, s.H)}
				}
				v1.Timeseries = append(v1.Timeseries, ts)
			}
		}
	}
	var data []byte
	var err error
	if useV2 {
		v2.Symbols = symbols.Symbols()
		data, err = v2.Marshal()
	} else {
		data, err = v1.Marshal()
	}
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"op": "load", "v2": useV2, "floats": floats, "histograms": histograms,
		"custom_histograms": custom, "start_timestamps": startTimestamps, "body": snappy.Encode(nil, data),
	}, nil
}

func TestHourwingCustomHistogramPacket(t *testing.T) {
	sample := &histogram.FloatHistogram{
		Schema: histogram.CustomBucketsSchema, CustomValues: []float64{0.3, 1},
		Count: 4, Sum: 1, PositiveSpans: []histogram.Span{{Length: 3}},
		PositiveBuckets: []float64{2, 1, 1},
	}
	series := captureAppender{}
	metric := labels.FromStrings("__name__", "latency")
	_, err := series.Append(0, metric, 0, 42, 0, nil, sample, storage.AppendV2Options{})
	require.NoError(t, err)
	_, err = series.Append(0, metric, 0, 43, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	packet, err := series.packet()
	require.NoError(t, err)
	require.Equal(t, true, packet["v2"])
	require.Equal(t, 1, packet["custom_histograms"])
	require.Equal(t, 0, packet["start_timestamps"])
	body, err := snappy.Decode(nil, packet["body"].([]byte))
	require.NoError(t, err)
	var decoded writev2.Request
	require.NoError(t, decoded.Unmarshal(body))
	require.Len(t, decoded.Timeseries, 2)
	got := decoded.Timeseries[0].Histograms[0]
	require.Equal(t, histogram.CustomBucketsSchema, got.Schema)
	require.Equal(t, sample.CustomValues, got.CustomValues)
	require.Equal(t, int64(42), got.Timestamp)
	require.Equal(t, float64(1), decoded.Timeseries[1].Samples[0].Value)
}

type featureProbe struct {
	name   string
	parser parser.Parser
	engine *captureEngine
}

func newFeatureProbes(t *testing.T) []featureProbe {
	var probes []featureProbe
	for _, name := range []string{
		"promql-experimental-functions", "promql-binop-fill-modifiers", "promql-unquoted-utf8-names",
		"promql-delayed-name-removal", "use-start-timestamps",
	} {
		opts := TestParserOpts
		switch name {
		case "promql-experimental-functions":
			opts.EnableExperimentalFunctions = false
		case "promql-binop-fill-modifiers":
			opts.EnableBinopFillModifiers = false
		case "promql-unquoted-utf8-names":
			opts.EnableUnquotedUTF8Names = false
		default:
			engine := NewTestEngineWithOpts(t, promql.EngineOpts{
				MaxSamples:               DefaultMaxSamplesPerQuery,
				Timeout:                  100 * time.Second,
				NoStepSubqueryIntervalFn: func(int64) int64 { return durationMilliseconds(time.Minute) },
				EnableAtModifier:         true,
				EnableNegativeOffset:     true,
				EnableDelayedNameRemoval: name != "promql-delayed-name-removal",
				UseStartTimestamps:       name != "use-start-timestamps",
				Parser:                   parser.NewParser(opts),
			})
			probes = append(probes, featureProbe{name: name, engine: &captureEngine{QueryEngine: engine}})
			continue
		}
		probes = append(probes, featureProbe{name: name, parser: parser.NewParser(opts)})
	}
	return probes
}

func comparisonValue(value any, ordered bool) any {
	if value == nil {
		return nil
	}
	var normalized any
	if err := json.Unmarshal(value.(json.RawMessage), &normalized); err != nil {
		panic(err)
	}
	if vector, ok := normalized.([]any); ok && !ordered {
		sort.Slice(vector, func(i, j int) bool {
			a, _ := json.Marshal(vector[i])
			b, _ := json.Marshal(vector[j])
			return string(a) < string(b)
		})
	}
	return normalized
}

func featureChanges(probe featureProbe, suite *test, check map[string]any, ordered bool) bool {
	expr := check["expr"].(string)
	if probe.parser != nil {
		_, err := probe.parser.ParseExpr(expr)
		return err != nil
	}
	engine := probe.engine
	var q promql.Query
	var err error
	if at, instant := check["at"].(int64); instant {
		q, err = engine.NewInstantQuery(suite.context, suite.storage, nil, expr, time.UnixMilli(at))
	} else {
		q, err = engine.NewRangeQuery(suite.context, suite.storage, nil, expr,
			time.UnixMilli(check["start"].(int64)), time.UnixMilli(check["end"].(int64)),
			time.Duration(check["step"].(int64))*time.Millisecond)
	}
	if err == nil {
		q.Exec(suite.context)
		q.Close()
	}
	other := engine.checks[0]
	engine.checks = nil
	for _, field := range []string{"errorType", "error", "resultType"} {
		if other[field] != check[field] {
			return true
		}
	}
	for _, field := range []string{"warnings", "infos"} {
		if original, ok := check[field].([]string); ok {
			actual := other[field].([]string)
			sort.Strings(original)
			sort.Strings(actual)
			if !reflect.DeepEqual(original, actual) {
				return true
			}
		}
	}
	ordered = ordered || check["resultType"] != parser.ValueTypeVector
	return !reflect.DeepEqual(comparisonValue(check["result"], ordered), comparisonValue(other["result"], ordered))
}

func TestExportHourwingCorpus(t *testing.T) {
	file, err := os.OpenFile(os.Getenv("HOURWING_CORPUS"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	require.NoError(t, err)
	defer file.Close()
	gzipOut := gzip.NewWriter(file)
	out := bufio.NewWriter(gzipOut)
	emit := json.NewEncoder(out).Encode
	files, err := fs.Glob(testsFs, "*/*.test")
	require.NoError(t, err)
	engine := &captureEngine{QueryEngine: NewTestEngine(t, false, 0, DefaultMaxSamplesPerQuery)}
	features := make(map[string]map[string][]int)
	var probes []featureProbe
	featuresPath := os.Getenv("HOURWING_FEATURES")
	if featuresPath != "" {
		probes = newFeatureProbes(t)
	}
	sources, cases, checks := 0, 0, 0
	for _, name := range files {
		t.Run(name, func(t *testing.T) {
			content, err := fs.ReadFile(testsFs, name)
			require.NoError(t, err)
			suite, err := newTest(t, string(content), true, func(tb testing.TB) storage.Storage { return NewBuiltinTestStorage(tb) })
			require.NoError(t, err)
			defer func() { require.NoError(t, suite.storage.Close()); suite.cancelCtx() }()
			require.NoError(t, emit(map[string]any{"op": "reset", "file": name}))
			hasStartTimestamps := false
			for _, command := range suite.cmds {
				require.NoError(t, suite.exec(command, engine))
				switch cmd := command.(type) {
				case *clearCmd:
					require.NoError(t, emit(map[string]any{"op": "reset", "file": name}))
					hasStartTimestamps = false
				case *loadCmd:
					data := captureAppender{}
					require.NoError(t, cmd.append(data))
					packet, err := data.packet()
					require.NoError(t, err)
					require.NoError(t, emit(packet))
					hasStartTimestamps = hasStartTimestamps || packet["start_timestamps"].(int) != 0
				case *evalCmd:
					require.NotEmpty(t, engine.checks)
					for _, probe := range probes {
						if probe.name == "use-start-timestamps" && !hasStartTimestamps {
							continue
						}
						for _, check := range engine.checks {
							if featureChanges(probe, suite, check, cmd.isOrdered()) {
								if features[probe.name] == nil {
									features[probe.name] = make(map[string][]int)
								}
								features[probe.name][name] = append(features[probe.name][name], cmd.line)
								break
							}
						}
					}
					require.NoError(t, emit(map[string]any{"op": "case", "file": name, "line": cmd.line, "expr": cmd.expr, "ordered": cmd.isOrdered(), "checks": engine.checks}))
					cases++
					checks += len(engine.checks)
					engine.checks = nil
				default:
					t.Fatalf("unexpected upstream command %T", cmd)
				}
			}
			sources++
		})
	}
	// Check the manifest even if a future edit accidentally filters input files.
	require.Equal(t, 22, sources)
	require.Equal(t, 2434, cases)
	require.Equal(t, 23312, checks)
	require.NoError(t, emit(map[string]any{"op": "manifest", "version": "3.16.0", "revision": referenceRevision,
		"archive_sha256": referenceArchiveSHA, "fixture_format": 2, "files": files, "cases": cases, "checks": checks}))
	require.NoError(t, out.Flush())
	require.NoError(t, gzipOut.Close())
	if featuresPath != "" {
		data, err := json.MarshalIndent(map[string]any{
			"revision": referenceRevision, "archive_sha256": referenceArchiveSHA,
			"cases": cases, "checks": checks, "features": features,
		}, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(featuresPath, append(data, '\n'), 0600))
	}
}
