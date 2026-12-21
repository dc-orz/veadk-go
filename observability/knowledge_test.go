// Copyright (c) 2025 Beijing Volcano Engine Technology Co., Ltd. and/or its affiliates.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package observability

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestVikingProbeTakeover(t *testing.T) {
	for _, mode := range []string{"supported", "unsampled", "nil", "unchanged", "unrelated", "panic", "disabled", "provider_changed", "meter_changed", "no_reader", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("OTEL_SDK_DISABLED", "false")
			originalTP, originalMP := otel.GetTracerProvider(), otel.GetMeterProvider()
			originalInstalled := exportingTracerProvider.Load()
			sampler := sdktrace.AlwaysSample()
			if mode == "unsampled" {
				sampler = sdktrace.NeverSample()
			}
			tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sampler))
			rec := tracetest.NewSpanRecorder()
			otel.SetTracerProvider(tp)
			setGlobalTracerProvider(tracetest.NewInMemoryExporter(), rec)
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			otel.SetMeterProvider(mp)
			t.Cleanup(func() {
				SetVikingKnowledgeProbe(false, nil)
				otel.SetTracerProvider(originalTP)
				otel.SetMeterProvider(originalMP)
				exportingTracerProvider.Store(originalInstalled)
				require.NoError(t, tp.Shutdown(context.Background()))
				require.NoError(t, mp.Shutdown(context.Background()))
			})
			if mode == "no_reader" {
				other := sdkmetric.NewMeterProvider()
				otel.SetMeterProvider(other)
				defer func() { require.NoError(t, other.Shutdown(context.Background())) }()
			}
			if mode == "shutdown" {
				require.NoError(t, tp.Shutdown(t.Context()))
			}
			type probeKey struct{}
			SetVikingKnowledgeProbe(true, func(ctx context.Context) context.Context {
				switch mode {
				case "nil":
					return nil
				case "unchanged":
					return ctx
				case "unrelated":
					return context.WithValue(context.Background(), probeKey{}, true)
				case "panic":
					panic("probe")
				case "disabled":
					t.Setenv("OTEL_SDK_DISABLED", "true")
				case "provider_changed":
					otel.SetTracerProvider(noop.NewTracerProvider())
				case "meter_changed":
					otel.SetMeterProvider(originalMP)
				}
				return context.WithValue(ctx, probeKey{}, true)
			})
			ctx := t.Context()
			call, finish := StartVikingKnowledgeSearch(ctx, "collection", "query", 3)
			finish(nil, false, func(int) []map[string]any { return nil })
			assert.Nil(t, ctx.Value(probeKey{}))
			var rm metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(ctx, &rm))
			var count uint64
			for _, scope := range rm.ScopeMetrics {
				for _, m := range scope.Metrics {
					if m.Name == "knowledge.client.operation.duration" {
						for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
							count += point.Count
						}
					}
				}
			}
			if mode == "supported" || mode == "unsampled" {
				assert.Equal(t, true, call.Value(probeKey{}))
				assert.True(t, trace.SpanContextFromContext(call).IsValid())
				assert.Equal(t, uint64(1), count)
			} else {
				assert.Same(t, ctx, call)
				assert.Zero(t, count)
			}
			if mode == "supported" {
				assert.Len(t, rec.Ended(), 1)
			} else {
				assert.Empty(t, rec.Ended())
			}
		})
	}
}
