/*
Copyright 2026 The llm-d Authors.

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

package request

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// BodyFieldsSanitizationPolicy controls how caller-supplied router-owned body
// fields are handled on incoming requests.
type BodyFieldsSanitizationPolicy string

const (
	// BodyFieldsSanitizationPolicyStrip removes caller-supplied router-owned
	// body fields (default).
	BodyFieldsSanitizationPolicyStrip BodyFieldsSanitizationPolicy = "strip"
	// BodyFieldsSanitizationPolicyReject rejects external text-route requests
	// carrying caller-supplied router-owned body fields with 400 Bad Request,
	// and strips transfer fields on other non-render routes.
	BodyFieldsSanitizationPolicyReject BodyFieldsSanitizationPolicy = "reject"
	// BodyFieldsSanitizationPolicyTrustCaller preserves caller-supplied fields
	// when a trusted ingress sits in front of the component.
	BodyFieldsSanitizationPolicyTrustCaller BodyFieldsSanitizationPolicy = "trustCaller"
)

// Validate reports whether p is empty (unset, defaulting to strip) or one of
// the defined sanitization policies.
func (p BodyFieldsSanitizationPolicy) Validate() error {
	switch p {
	case "", BodyFieldsSanitizationPolicyStrip, BodyFieldsSanitizationPolicyReject, BodyFieldsSanitizationPolicyTrustCaller:
		return nil
	default:
		return fmt.Errorf("invalid bodyFieldsSanitizationPolicy %q: must be one of %q, %q, or %q",
			p, BodyFieldsSanitizationPolicyStrip, BodyFieldsSanitizationPolicyReject, BodyFieldsSanitizationPolicyTrustCaller)
	}
}

// Effective returns p, or BodyFieldsSanitizationPolicyStrip when p is empty.
func (p BodyFieldsSanitizationPolicy) Effective() BodyFieldsSanitizationPolicy {
	if p == "" {
		return BodyFieldsSanitizationPolicyStrip
	}
	return p
}

// Top-level request fields that only a trusted caller may set on an external
// text route. FieldPromptTokenIDs, FieldKVTransferParams,
// FieldECTransferParams, and the SGLang bootstrap fields are declared in
// constants.go.
const (
	FieldPromptRenderFingerprint = "prompt_render_fingerprint"
	FieldRenderFingerprint       = "render_fingerprint"
	FieldInputIDs                = "input_ids"
)

// ExternalTextRouteSanitizedFields lists the top-level JSON fields that
// untrusted clients must not supply on external text routes
// (/v1/chat/completions, string /v1/completions, /v1/messages, /v1/responses).
//
// Removing kv_transfer_params at the top level also removes nested fields such
// as kv_transfer_params.prompt_token_ids and do_remote_prefill/do_remote_decode.
// An SGLang decode server reads bootstrap_host, bootstrap_port, and
// bootstrap_room at the top level and pulls the KV blocks of that room from
// that host and port. routed_dp_rank and disagg_prefill_dp_rank name the
// data-parallel rank a request leg runs on.
// FindExternalTextFields and StripExternalTextFields also cover nested copies of
// the transfer fields.
var ExternalTextRouteSanitizedFields = []string{
	FieldPromptTokenIDs,
	FieldPromptRenderFingerprint,
	FieldRenderFingerprint,
	FieldKVTransferParams,
	FieldECTransferParams,
	FieldInputIDs,
	FieldBootstrapHost,
	FieldBootstrapPort,
	FieldBootstrapRoom,
	FieldRoutedDPRank,
	FieldDataParallelRank,
	FieldDisaggPrefillDPRank,
}

// transferParams lists the fields that name the peer from which a model
// server pulls KV blocks (kv_transfer_params and the SGLang bootstrap fields),
// the encoder outputs (ec_transfer_params), or the data-parallel rank of a
// request leg (routed_dp_rank, disagg_prefill_dp_rank). Only the Coordinator,
// the EPP plugins, and the sidecar may write them.
var transferParams = []string{
	FieldKVTransferParams,
	FieldECTransferParams,
	FieldBootstrapHost,
	FieldBootstrapPort,
	FieldBootstrapRoom,
	FieldRoutedDPRank,
	FieldDataParallelRank,
	FieldDisaggPrefillDPRank,
}

var SGLangOverrideHeaderKeys = []string{
	SGLangOverrideBootstrapHostHeaderKey,
	SGLangOverrideBootstrapPortHeaderKey,
	SGLangOverrideBootstrapRoomHeaderKey,
	SGLangOverrideRoutedDPRankHeaderKey,
	SGLangOverrideDisaggPrefillDPRankHeaderKey,
}

// transferObject identifies the three extra-argument objects vLLM can read.
type transferObject int

const (
	topLevelXArgs transferObject = iota
	samplingExtraArgs
	samplingXArgs
)

// Client kv_cache_report_mode=full makes vLLM re-announce cached blocks,
// retaining evicted blocks in the prefix-cache index.
var nestedTransferFields = [...]struct {
	key   string
	names [3]string
}{
	{FieldKVTransferParams, [3]string{
		"vllm_xargs.kv_transfer_params",
		"sampling_params.extra_args.kv_transfer_params",
		"sampling_params.vllm_xargs.kv_transfer_params",
	}},
	{FieldECTransferParams, [3]string{
		"vllm_xargs.ec_transfer_params",
		"sampling_params.extra_args.ec_transfer_params",
		"sampling_params.vllm_xargs.ec_transfer_params",
	}},
	{FieldKVCacheReportMode, [3]string{
		"vllm_xargs.kv_cache_report_mode",
		"sampling_params.extra_args.kv_cache_report_mode",
		"sampling_params.vllm_xargs.kv_cache_report_mode",
	}},
}

func mayContainTransferField(raw json.RawMessage) bool {
	// Only Unicode escapes can spell any part of these keys.
	if bytes.Contains(raw, []byte(`\u`)) {
		return true
	}
	for _, field := range nestedTransferFields {
		if bytes.Contains(raw, []byte(field.key)) {
			return true
		}
	}
	return false
}

func decodeTransferObject(raw json.RawMessage) map[string]json.RawMessage {
	if !mayContainTransferField(raw) {
		return nil
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return nil
	}
	return obj
}

type transferSanitizer struct {
	strip bool
	names []string
}

func collectTransferFields[T any](s *transferSanitizer, obj map[string]T, scope transferObject) {
	for _, field := range nestedTransferFields {
		if _, ok := obj[field.key]; ok {
			s.names = append(s.names, field.names[scope])
			if s.strip {
				delete(obj, field.key)
			}
		}
	}
}

func (s *transferSanitizer) rawFields(raw json.RawMessage, scope transferObject) json.RawMessage {
	obj := decodeTransferObject(raw)
	if obj == nil {
		return raw
	}
	start := len(s.names)
	collectTransferFields(s, obj, scope)
	if s.strip && len(s.names) != start {
		encoded, _ := json.Marshal(obj) // The values came from valid JSON.
		return encoded
	}
	return raw
}

func (s *transferSanitizer) fields(parent map[string]any, key string, scope transferObject) {
	switch obj := parent[key].(type) {
	case map[string]any:
		collectTransferFields(s, obj, scope)
	case json.RawMessage:
		start := len(s.names)
		result := s.rawFields(obj, scope)
		if s.strip && len(s.names) != start {
			parent[key] = result
		}
	}
}

func nestedTransferParamsIn(body map[string]any, strip bool) []string {
	s := transferSanitizer{strip: strip}
	s.fields(body, FieldVLLMXArgs, topLevelXArgs)
	switch sampling := body[FieldSamplingParams].(type) {
	case map[string]any:
		s.fields(sampling, FieldExtraArgs, samplingExtraArgs)
		s.fields(sampling, FieldVLLMXArgs, samplingXArgs)
	case json.RawMessage:
		obj := decodeTransferObject(sampling)
		if obj == nil {
			break
		}
		start := len(s.names)
		extraArgs := s.rawFields(obj[FieldExtraArgs], samplingExtraArgs)
		xargs := s.rawFields(obj[FieldVLLMXArgs], samplingXArgs)
		if s.strip && len(s.names) != start {
			// A missing child has no raw bytes and must stay absent.
			if extraArgs != nil {
				obj[FieldExtraArgs] = extraArgs
			}
			if xargs != nil {
				obj[FieldVLLMXArgs] = xargs
			}
			encoded, _ := json.Marshal(obj) // The values came from valid JSON.
			body[FieldSamplingParams] = json.RawMessage(encoded)
		}
	}
	return s.names
}

// FindTransferParams returns the names of the client copies of the
// transferParams in body: the top-level fields and their nested copies. Returns nil when none are present.
func FindTransferParams(body map[string]any) []string {
	var found []string
	for _, field := range transferParams {
		if _, ok := body[field]; ok {
			found = append(found, field)
		}
	}
	return append(found, nestedTransferParamsIn(body, false)...)
}

// StripTransferParams deletes the fields that FindTransferParams reports and
// returns their names. A dedicated token route keeps the client token IDs and
// drops only these fields.
func StripTransferParams(body map[string]any) []string {
	var stripped []string
	for _, field := range transferParams {
		if _, ok := body[field]; ok {
			delete(body, field)
			stripped = append(stripped, field)
		}
	}
	return append(stripped, nestedTransferParamsIn(body, true)...)
}

// isTokenArrayCompletionsPrompt reports whether a decoded /v1/completions
// prompt value is a token-ID array ([int, ...]) or batch of token-ID arrays
// ([[int, ...], ...]). String prompts, string arrays, empty arrays, and
// malformed elements return false.
func isTokenArrayCompletionsPrompt(prompt any) bool {
	arr, ok := prompt.([]any)
	if !ok || len(arr) == 0 {
		return false
	}
	if _, isSubArray := arr[0].([]any); isSubArray {
		for _, elem := range arr {
			sub, ok := elem.([]any)
			if !ok || !isNonEmptyIntArray(sub) {
				return false
			}
		}
		return true
	}
	return isNonEmptyIntArray(arr)
}

func isNonEmptyIntArray(arr []any) bool {
	if len(arr) == 0 {
		return false
	}
	for _, elem := range arr {
		if _, err := NonNegativeInt(elem); err != nil {
			return false
		}
	}
	return true
}

// IsExternalTextRoute reports whether apiType with the given decoded
// completions prompt value is an external text route subject to prompt-token
// and KV-transfer field sanitization. Dedicated token routes
// (/inference/v1/generate, /generate, and token-array /v1/completions) return
// false.
func IsExternalTextRoute(apiType APIType, completionsPrompt any) bool {
	switch apiType {
	case APITypeChatCompletions, APITypeMessages, APITypeResponses:
		return true
	case APITypeCompletions:
		return !isTokenArrayCompletionsPrompt(completionsPrompt)
	default:
		return false
	}
}

// FindExternalTextFields returns the names of any forbidden external text-route
// fields present in body: the ExternalTextRouteSanitizedFields in their order,
// then the nested copies. Returns nil when none are present.
func FindExternalTextFields(body map[string]any) []string {
	var found []string
	for _, field := range ExternalTextRouteSanitizedFields {
		if _, ok := body[field]; ok {
			found = append(found, field)
		}
	}
	return append(found, nestedTransferParamsIn(body, false)...)
}

// StripExternalTextFields deletes the fields that FindExternalTextFields
// reports from body and returns their names in the same order. Returns nil
// when none are present.
func StripExternalTextFields(body map[string]any) []string {
	var stripped []string
	for _, field := range ExternalTextRouteSanitizedFields {
		if _, ok := body[field]; ok {
			delete(body, field)
			stripped = append(stripped, field)
		}
	}
	return append(stripped, nestedTransferParamsIn(body, true)...)
}
