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

// Command kvevents-replay replays a KV-event recording against an index
// offline.
//
//	kvevents-replay --config PARAMETERS.json RECORDING
//
// PARAMETERS.json holds the precise-prefix-cache-producer parameters as the
// EPP config gives them (tokenProcessorConfig, indexerConfig,
// kvEventsConfig). RECORDING is a file written through
// kvEventsConfig.eventRecordingPath. The command builds the index and the
// event pool from the parameters, feeds the recording through
// Pool.ReplayFile, shuts the pool down so every event is processed, and
// prints the non-zero KV-cache counters the EPP exports and the wall time.
// Index admissions and evictions are counted only with
// indexerConfig.kvBlockIndexConfig.enableMetrics.
// Parameters that set kvEventsSourceRef are rejected.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	dto "github.com/prometheus/client_model/go"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/preciseprefixcache"
	"github.com/llm-d/llm-d-router/pkg/kvcache/kvblock"
	"github.com/llm-d/llm-d-router/pkg/kvevents"
	"github.com/llm-d/llm-d-router/pkg/kvevents/engineadapter"
)

const (
	usage = "usage: kvevents-replay --config PARAMETERS.json RECORDING"
	// metricPrefix selects the KV-cache index and KV-event metrics.
	metricPrefix = "llm_d_epp_kv_cache_"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("kvevents-replay", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	configPath := fs.String("config", "", "precise-prefix-cache-producer parameters, in JSON")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w\n%s", err, usage)
	}
	if *configPath == "" || fs.NArg() != 1 {
		return errors.New(usage)
	}
	raw, err := os.ReadFile(*configPath) //#nosec G304 -- operator-provided config file
	if err != nil {
		return err
	}
	parsed, err := preciseprefixcache.ConfigParser(json.NewDecoder(bytes.NewReader(raw)), nil)
	if err != nil {
		return err
	}
	cfg := parsed.(preciseprefixcache.PluginConfig)
	if cfg.KVEventsSourceRef != "" {
		// The engine type then lives in the kv-events-source config, which the
		// producer parameters do not carry.
		return errors.New("kvEventsSourceRef is not supported: give kvEventsConfig instead")
	}
	if cfg.TokenProcessorConfig == nil {
		cfg.TokenProcessorConfig = kvblock.DefaultTokenProcessorConfig()
	}
	if cfg.KVEventsConfig == nil {
		cfg.KVEventsConfig = kvevents.DefaultConfig()
	}
	// The replay must not append to a recording named by a production config.
	cfg.KVEventsConfig.EventRecordingPath = ""

	ctx := context.Background()
	tokenProcessor, err := kvblock.NewChunkedTokenDatabase(cfg.TokenProcessorConfig)
	if err != nil {
		return err
	}
	index, err := kvblock.NewIndex(ctx, cfg.IndexerConfig.KVBlockIndexConfig)
	if err != nil {
		return err
	}
	adapter, err := engineadapter.NewAdapter(cfg.KVEventsConfig.EngineType)
	if err != nil {
		return err
	}
	pool, err := kvevents.NewPool(cfg.KVEventsConfig, index, tokenProcessor, adapter)
	if err != nil {
		return err
	}

	start := time.Now()
	pool.Start(ctx)
	replayErr := pool.ReplayFile(fs.Arg(0))
	// Shutdown drains the queues, so every replayed event is processed.
	pool.Shutdown(ctx)
	wall := time.Since(start)

	// A truncated recording still replays the records before the cut, so
	// their counters print before the error is returned.
	if err := writeCounters(out); err != nil {
		return errors.Join(replayErr, err)
	}
	if _, err := fmt.Fprintf(out, "wall_time %s\n", wall); err != nil {
		return errors.Join(replayErr, err)
	}
	return replayErr
}

// writeCounters prints every non-zero KV-cache counter series, one per line.
func writeCounters(out io.Writer) error {
	families, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		return err
	}
	for _, family := range families {
		if family.GetType() != dto.MetricType_COUNTER || !strings.HasPrefix(family.GetName(), metricPrefix) {
			continue
		}
		for _, m := range family.GetMetric() {
			if m.GetCounter().GetValue() == 0 {
				continue
			}
			labels := make([]string, 0, len(m.GetLabel()))
			for _, l := range m.GetLabel() {
				labels = append(labels, fmt.Sprintf("%s=%q", l.GetName(), l.GetValue()))
			}
			name := family.GetName()
			if len(labels) > 0 {
				name += "{" + strings.Join(labels, ",") + "}"
			}
			if _, err := fmt.Fprintf(out, "%s %g\n", name, m.GetCounter().GetValue()); err != nil {
				return err
			}
		}
	}
	return nil
}
