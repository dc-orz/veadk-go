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

package knowledgebase

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/volcengine/veadk-go/v2/knowledgebase/ktypes"
	"github.com/volcengine/veadk-go/v2/observability"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/adk/v2/agent"
)

type retrievalRedactor struct {
	tracetest.SpanRecorder
	before map[string]any
	hasADK bool
}

func (p *retrievalRedactor) OnStart(ctx context.Context, span sdktrace.ReadWriteSpan) {
	if span.Name() == "retrieval" {
		_, p.hasADK = ctx.(agent.Context)
		p.before = searchAttrs(span)
		span.SetAttributes(attribute.String(observability.AttrGenAIUserID, "anon"), attribute.String(observability.AttrUserID, "anon"))
	}
}

func TestVikingClientOnStartRedaction(t *testing.T) {
	for _, tc := range []struct {
		name, limit, original string
		adk                   bool
	}{
		{"unlimited", "-1", "original-user", false},
		{"limited", "8", "original", false},
		{"adk", "8", "user-1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			redactor := &retrievalRedactor{}
			s := collectSearchWithProcessor(t, sdktrace.AlwaysSample(), tc.limit, redactor)
			client := offlineVikingClient(t, emptySearch)
			ctx := context.WithValue(t.Context(), observability.ContextKeyUserID, "original-user")
			if tc.adk {
				ctx = currentKnowledgeCaller(t)
			}
			ctx, finish := observability.StartKnowledgeRetrieval(ctx, ktypes.VikingBackend, "query", 1)
			_, err := client.SearchKnowledgeWithContext(ctx, "query", 1, false, 0, nil)
			var hits []ktypes.KnowledgeEntry
			finish(&hits, &err)
			require.NoError(t, err)
			require.Equal(t, tc.adk, redactor.hasADK)
			spans := s.Ended()
			require.Len(t, spans, 2)
			require.Equal(t, "knowledge_search_knowledge", spans[0].Name())
			require.True(t, spans[1].SpanContext().Equal(spans[0].Parent()))
			for _, key := range []string{observability.AttrGenAIUserID, observability.AttrUserID} {
				assert.Equal(t, tc.original, redactor.before[key], key)
				assert.Equal(t, "anon", searchAttrs(spans[1])[key], "parent %s", key)
				assert.Equal(t, "anon", searchAttrs(spans[0])[key], "client %s", key)
			}
		})
	}
}

// Pause inside the client processor after the real SDK has returned its
// attribute slice. The parent's duration measurement releases the reader.
type pausedRetrieval struct {
	sdktrace.ReadWriteSpan
	t         *testing.T
	reading   chan struct{}
	finishing chan struct{}
}

func (p *pausedRetrieval) Attributes() []attribute.KeyValue {
	attrs := p.ReadWriteSpan.Attributes()
	close(p.reading)
	select {
	case <-p.finishing:
	case <-time.After(5 * time.Second):
		p.t.Error("parent did not enter finish during the client read")
	}
	return attrs
}

func TestVikingClientDuringRetrievalFinish(t *testing.T) {
	for _, mode := range []string{"end", "at_capacity"} {
		t.Run(mode, func(t *testing.T) {
			p := &pausedRetrieval{t: t, reading: make(chan struct{}), finishing: make(chan struct{})}
			s := collectSearch(t, sdktrace.AlwaysSample(), sdkmetric.WithExemplarFilter(func(ctx context.Context) bool {
				if trace.SpanContextFromContext(ctx).Equal(p.SpanContext()) {
					close(p.finishing)
				}
				return false
			}))
			t.Setenv("OBSERVABILITY_OPENTELEMETRY_TRACE_CONTENT", "false")
			ctx, finish := observability.StartKnowledgeRetrieval(currentKnowledgeCaller(t), ktypes.VikingBackend, "query", 1)
			p.ReadWriteSpan = trace.SpanFromContext(ctx).(sdktrace.ReadWriteSpan)
			p.SetAttributes(attribute.String(observability.AttrGenAIUserID, "anon"))
			if mode == "at_capacity" {
				// The library's result-count write must update an existing key at the limit.
				p.SetAttributes(attribute.Int("veadk.retrieval.result_count", -1))
				for i := len(p.ReadWriteSpan.Attributes()); i < 128; i++ {
					p.SetAttributes(attribute.Int("pad."+strconv.Itoa(i), i))
				}
				require.Len(t, p.ReadWriteSpan.Attributes(), 128)
			} else {
				// Leave room for the count so End can reuse the same backing array.
				p.SetAttributes(attribute.String("pad", "a"), attribute.String("pad", "b"))
				attrs := p.ReadWriteSpan.Attributes()
				require.Greater(t, cap(attrs), len(attrs))
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				_, endClient := observability.StartVikingKnowledgeSearch(trace.ContextWithSpan(ctx, p), "collection", "query", 1)
				endClient(nil, false, nil)
			}()
			select {
			case <-p.reading:
			case <-time.After(5 * time.Second):
				t.Fatal("client did not enter parent attribute read")
			}
			var hits []ktypes.KnowledgeEntry
			var err error
			finish(&hits, &err)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("client did not finish")
			}
			spans := s.Ended()
			require.Len(t, spans, 2)
			for _, span := range spans {
				if span.Name() == "retrieval" {
					assert.Equal(t, int64(0), searchAttrs(span)["veadk.retrieval.result_count"])
				} else {
					assert.True(t, p.SpanContext().Equal(span.Parent()))
					assert.Equal(t, "anon", searchAttrs(span)[observability.AttrUserID])
				}
			}
		})
	}
}

type endProcessor struct {
	tracetest.SpanRecorder
	onEnd func(sdktrace.ReadOnlySpan)
}

func (p *endProcessor) OnEnd(span sdktrace.ReadOnlySpan) { p.onEnd(span) }

type observedRetrieval struct {
	sdktrace.ReadWriteSpan
	reads int
}

func (p *observedRetrieval) Attributes() []attribute.KeyValue {
	p.reads++
	return p.ReadWriteSpan.Attributes()
}

func TestVikingRetrievalEndReentry(t *testing.T) {
	processor := &endProcessor{}
	s := collectSearchWithProcessor(t, sdktrace.AlwaysSample(), "8", processor)
	t.Setenv("OBSERVABILITY_OPENTELEMETRY_TRACE_CONTENT", "false")
	ctx, finish := observability.StartKnowledgeRetrieval(currentKnowledgeCaller(t), ktypes.VikingBackend, "outer", 1)
	parent := &observedRetrieval{ReadWriteSpan: trace.SpanFromContext(ctx).(sdktrace.ReadWriteSpan)}
	parent.SetAttributes(attribute.String(observability.AttrGenAIUserID, "anon"), attribute.String(observability.AttrGenAISystem, "updated"))
	ctx = trace.ContextWithSpan(ctx, parent)
	processor.onEnd = func(span sdktrace.ReadOnlySpan) {
		if !span.SpanContext().Equal(parent.SpanContext()) {
			return
		}
		// A synchronous processor can start new operations before End returns.
		_, endClient := observability.StartVikingKnowledgeSearch(ctx, "collection", "query", 1)
		endClient(nil, false, nil)
		_, endNested := observability.StartKnowledgeRetrieval(ctx, ktypes.VikingBackend, "nested", 1)
		var hits []ktypes.KnowledgeEntry
		var err error
		endNested(&hits, &err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var hits []ktypes.KnowledgeEntry
		err := errors.New("retrieval failed")
		finish(&hits, &err)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("retrieval End blocked its own processor")
	}
	require.Zero(t, parent.reads, "OnEnd must not revisit the SDK's live attribute slice")
	spans := s.Ended()
	require.Len(t, spans, 3)
	assert.True(t, parent.SpanContext().Equal(spans[0].Parent()))
	assert.True(t, parent.SpanContext().Equal(spans[1].Parent()))
	assert.Equal(t, "anon", searchAttrs(spans[0])[observability.AttrUserID])
	assert.Equal(t, "updated", searchAttrs(spans[1])[observability.AttrGenAISystem])
	assert.Contains(t, searchAttrs(spans[2]), observability.AttrErrorType)
}
