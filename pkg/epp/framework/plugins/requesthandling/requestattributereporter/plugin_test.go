/*
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package requestattributereporter

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/structpb"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
)

func TestPluginCreation(t *testing.T) {
	tests := []struct {
		name    string
		config  Config
		wantErr bool
		wantNS  string
	}{
		{
			name: "valid config with default namespace",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "test-attribute",
						},
						Expression: "usage.prompt_tokens",
					},
				},
			},
			wantErr: false,
			wantNS:  defaultNamespace,
		},
		{
			name: "valid config with custom namespace",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name:      "test-attribute",
							Namespace: "custom-ns",
						},
						Expression: "usage.prompt_tokens",
					},
				},
			},
			wantErr: false,
			wantNS:  "custom-ns",
		},
		{
			name: "invalid config - missing name",
			config: Config{
				Attributes: []Attribute{
					{
						Key:        AttributeKey{},
						Expression: "usage.prompt_tokens",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid config - missing expression",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "test-attribute",
						},
					},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid config - invalid expression CEL syntax",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "test-attribute",
						},
						Expression: "usage.prompt_tokens + -",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid config - invalid condition CEL syntax",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "test-attribute",
						},
						Expression: "usage.prompt_tokens",
						Condition:  "usage.prompt_tokens > ",
					},
				},
			},
			wantErr: true,
		},
		{
			name: "invalid config - empty attributes",
			config: Config{
				Attributes: []Attribute{},
			},
			wantErr: true,
		},
		{
			name: "invalid config - multiple attributes",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "test-attribute",
						},
						Expression: "usage.prompt_tokens",
					},
					{
						Key: AttributeKey{
							Name: "test-attribute-2",
						},
						Expression: "usage.prompt_tokens",
					},
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plugin, err := New(context.Background(), tt.config)

			if tt.wantErr {
				if err == nil {
					t.Errorf("New() error = nil, wantErr %v", tt.wantErr)
				}
				return
			}

			// If !tt.wantErr
			if err != nil {
				t.Errorf("New() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if plugin == nil {
				t.Fatalf("New() returned nil plugin without error")
				return
			}

			attributeKey := plugin.config.Attributes[0].Key
			if attributeKey.Namespace != tt.wantNS {
				t.Errorf("Expected namespace %s, got %s", tt.wantNS, attributeKey.Namespace)
			}
		})
	}
}

func TestFactoryWithoutParameters(t *testing.T) {
	tests := []struct {
		name    string
		decoder *json.Decoder
	}{
		{
			name:    "nil_decoder",
			decoder: nil,
		},
		{
			name:    "strict_decoder_nil",
			decoder: plugin.StrictDecoder(nil),
		},
		{
			name:    "empty_json_object",
			decoder: plugin.StrictDecoder(json.RawMessage("{}")),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := RequestAttributeReporterPluginFactory("reporter", tt.decoder, plugin.NewEppHandle(t.Context(), nil))
			if err == nil {
				t.Fatal("expected an error for missing parameters")
			}
		})
	}
}

func TestValueReporting(t *testing.T) {
	const ratio = "usage.completion_tokens / usage.prompt_tokens"
	valueConfig := func(expression string) Config {
		return Config{Attributes: []Attribute{{Key: AttributeKey{Name: "value"}, Expression: expression}}}
	}
	reported := func(value float64) *structpb.Struct {
		return &structpb.Struct{Fields: map[string]*structpb.Value{
			defaultNamespace: structpb.NewStructValue(&structpb.Struct{Fields: map[string]*structpb.Value{
				"value": structpb.NewNumberValue(value),
			}}),
		}}
	}
	usage := func(prompt, completion int) *fwkrh.Response {
		return &fwkrh.Response{Usage: fwkrequest.Usage{PromptTokens: prompt, CompletionTokens: completion}}
	}

	tests := []struct {
		name       string
		config     Config
		response   *fwkrh.Response
		wantResult *structpb.Struct
	}{
		{
			name: "request usage expression",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "prompt_tokens",
						},
						Expression: "usage.prompt_tokens",
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{
					PromptTokens: 15,
				},
			},
			wantResult: &structpb.Struct{
				Fields: map[string]*structpb.Value{
					defaultNamespace: {
						Kind: &structpb.Value_StructValue{
							StructValue: &structpb.Struct{
								Fields: map[string]*structpb.Value{
									"prompt_tokens": {Kind: &structpb.Value_NumberValue{NumberValue: 15}},
								},
							},
						},
					},
				},
			},
		},
		{
			name: "request usage expression and condition with zero value",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "prompt_tokens",
						},
						Expression: "usage.prompt_tokens",
						Condition:  "has(usage.prompt_tokens)",
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{
					PromptTokens: 0,
				},
			},
			wantResult: nil, // Expect early return for zero value
		},
		{
			name: "condition not met",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "prompt_tokens",
						},
						Expression: "usage.prompt_tokens",
						Condition:  "usage.completion_tokens > 0",
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{
					PromptTokens: 10,
				},
				DynamicMetadata: &structpb.Struct{
					Fields: map[string]*structpb.Value{
						"pre-existing": {Kind: &structpb.Value_StringValue{StringValue: "data"}},
					},
				},
			},
			wantResult: &structpb.Struct{
				Fields: map[string]*structpb.Value{
					"pre-existing": {Kind: &structpb.Value_StringValue{StringValue: "data"}},
				},
			}, // Expect no changes to DynamicMetadata
		},
		{
			name: "condition evaluates to non-boolean",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "prompt_tokens",
						},
						Expression: "usage.prompt_tokens",
						Condition:  "usage.prompt_tokens", // This is an int, not bool
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{
					PromptTokens: 10,
				},
			},
			wantResult: nil, // Expect no result, error logged
		},
		{
			name: "expression evaluates to non-numeric",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "prompt_tokens",
						},
						Expression: "'not a number'",
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{
					PromptTokens: 10,
				},
			},
			wantResult: nil, // Expect no result, error logged
		},
		{
			name: "expression runtime error - field not found",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "prompt_tokens",
						},
						Expression: "usage.non_existent_field", // No has() guard
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{
					PromptTokens: 10,
				},
			},
			wantResult: nil, // Expect no result, error logged
		},
		{
			name: "usage fields missing with has() guards",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "total_tokens",
						},
						Expression: "(has(usage.prompt_tokens) ? usage.prompt_tokens : 0) + (has(usage.completion_tokens) ? usage.completion_tokens : 0)",
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{}, // Empty usage
			},
			wantResult: nil, // Expect early return for zero value
		},
		{
			name: "partial usage fields missing with has() guards",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "total_tokens",
						},
						Expression: "(has(usage.prompt_tokens) ? usage.prompt_tokens : 0) + (has(usage.completion_tokens) ? usage.completion_tokens : 0)",
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{
					CompletionTokens: 25,
				},
			},
			wantResult: &structpb.Struct{
				Fields: map[string]*structpb.Value{
					defaultNamespace: {
						Kind: &structpb.Value_StructValue{
							StructValue: &structpb.Struct{
								Fields: map[string]*structpb.Value{
									"total_tokens": {Kind: &structpb.Value_NumberValue{NumberValue: 25}},
								},
							},
						},
					},
				},
			},
		},
		{
			name: "expression_evaluates_to_negative_one",
			config: Config{
				Attributes: []Attribute{
					{
						Key: AttributeKey{
							Name: "token_delta",
						},
						Expression: "usage.completion_tokens - usage.prompt_tokens",
					},
				},
			},
			response: &fwkrh.Response{
				Usage: fwkrequest.Usage{
					PromptTokens:     11,
					CompletionTokens: 10,
				},
			},
			wantResult: &structpb.Struct{
				Fields: map[string]*structpb.Value{
					defaultNamespace: {
						Kind: &structpb.Value_StructValue{
							StructValue: &structpb.Struct{
								Fields: map[string]*structpb.Value{
									"token_delta": {Kind: &structpb.Value_NumberValue{NumberValue: -1}},
								},
							},
						},
					},
				},
			},
		},
		{
			name:       "nan_keeps_existing_metadata",
			config:     valueConfig(ratio),
			response:   &fwkrh.Response{DynamicMetadata: reported(7)},
			wantResult: reported(7),
		},
		{name: "positive_infinity", config: valueConfig(ratio), response: usage(0, 5)},
		{name: "negative_infinity", config: valueConfig("-" + ratio), response: usage(0, 5)},
		{name: "double_two_to_the_63", config: valueConfig("9223372036854775808.0"), response: usage(0, 0)},
		{name: "double_below_min_int64", config: valueConfig("-9223372036854777856.0"), response: usage(0, 0)},
		{name: "largest_double_below_two_to_the_63", config: valueConfig("9223372036854774784.0"), response: usage(0, 0), wantResult: reported(9223372036854774784)},
		{name: "double_min_int64", config: valueConfig("-9223372036854775808.0"), response: usage(0, 0), wantResult: reported(math.MinInt64)},
		{name: "integer_max_int64", config: valueConfig("9223372036854775807"), response: usage(0, 0)},
		{name: "positive_integer", config: valueConfig("42"), response: usage(0, 0), wantResult: reported(42)},
		{name: "negative_integer", config: valueConfig("-42"), response: usage(0, 0), wantResult: reported(-42)},
		{name: "fraction_is_truncated", config: valueConfig(ratio), response: usage(4, 11), wantResult: reported(2)},
		{name: "negative_fraction_is_truncated", config: valueConfig("-" + ratio), response: usage(4, 11), wantResult: reported(-2)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Clone the initial response object for each subtest
			currentResponse := &fwkrh.Response{
				EndOfStream: true,
				Usage:       tt.response.Usage,
			}
			if tt.response.DynamicMetadata != nil {
				currentResponse.DynamicMetadata = proto.Clone(tt.response.DynamicMetadata).(*structpb.Struct)
			}

			plugin, err := New(context.Background(), tt.config)
			if err != nil {
				t.Fatalf("Failed to create plugin: %v", err)
			}

			plugin.ResponseBody(context.Background(), &scheduling.InferenceRequest{}, currentResponse, &datalayer.EndpointMetadata{})

			if diff := cmp.Diff(tt.wantResult, currentResponse.DynamicMetadata, protocmp.Transform()); diff != "" {
				t.Errorf("ResponseComplete() DynamicMetadata mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
