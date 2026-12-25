package engine

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"sigs.k8s.io/yaml"

	"github.com/llm-d/llm-d-router/pkg/epp/config/loader"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	testutils "github.com/llm-d/llm-d-router/test/utils"
)

func dedent(s string) string {
	ls := strings.Split(s, "\n")
	m := 999
	for _, l := range ls {
		if t := strings.TrimLeft(l, " "); t != "" {
			m = min(m, len(l)-len(t))
		}
	}
	for i, l := range ls {
		if len(l) >= m {
			ls[i] = l[m:]
		}
	}
	return strings.Join(ls, "\n")
}

func try(cfg string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("PANIC %v", r)
		}
	}()
	raw, _, err := loader.LoadRawConfig([]byte(cfg), logr.Discard())
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = fwkplugin.TypedName{}
	_, err = loader.InstantiateAndConfigure(raw, testutils.NewTestHandle(ctx), logr.Discard())
	return err
}

func collect(v any, out *[]string) {
	switch x := v.(type) {
	case map[string]any:
		if x["kind"] == "EndpointPickerConfig" {
			b, _ := yaml.Marshal(x)
			*out = append(*out, string(b))
			return
		}
		for _, e := range x {
			collect(e, out)
		}
	case []any:
		for _, e := range x {
			collect(e, out)
		}
	case string:
		if strings.Contains(x, "EndpointPickerConfig") {
			*out = append(*out, x)
		}
	}
}

func TestHuntDocConfigs(t *testing.T) {
	RegisterInTreePlugins()
	loader.RegisterFeatureGate("flowControl", false)
	fence := regexp.MustCompile("(?s)\n( *)```ya?ml[^\n]*\n(.*?)\n *```")
	seen := 0
	_ = filepath.WalkDir("../../..", func(p string, d fs.DirEntry, _ error) error {
		if d.IsDir() && (d.Name() == ".git" || d.Name() == "node_modules" || d.Name() == "bin") {
			return filepath.SkipDir
		}
		ext := filepath.Ext(p)
		if d.IsDir() || (ext != ".md" && ext != ".yaml" && ext != ".yml") {
			return nil
		}
		b, _ := os.ReadFile(p)
		var blocks []string
		if ext == ".md" {
			for _, m := range fence.FindAllStringSubmatch(string(b), -1) {
				blocks = append(blocks, dedent(m[2]))
			}
		} else {
			blocks = strings.Split(string(b), "\n---")
		}
		for _, bl := range blocks {
			var cfgs []string
			for _, doc := range strings.Split(bl, "\n---") {
				var v any
				if yaml.Unmarshal([]byte(doc), &v) != nil {
					continue
				}
				collect(v, &cfgs)
				if ext == ".md" && len(cfgs) == 0 {
					hdr := "apiVersion: llm-d.ai/v1\nkind: EndpointPickerConfig\n"
					switch x := v.(type) {
					case map[string]any:
						if x["plugins"] != nil {
							cfgs = append(cfgs, hdr+doc)
						} else if x["type"] != nil && x["parameters"] != nil {
							y, _ := yaml.Marshal([]any{x})
							cfgs = append(cfgs, hdr+"plugins:\n"+string(y))
						}
					case []any:
						if m, ok := x[0].(map[string]any); ok && m["type"] != nil {
							cfgs = append(cfgs, hdr+"plugins:\n"+doc)
						}
					}
				}
			}
			for _, c := range cfgs {
				seen++
				if err := try(c); err != nil {
					first := strings.SplitN(dedent(bl), "\n", 2)[0]
					fmt.Printf("BAD %s [%s]: %.260s\n", strings.TrimPrefix(p, "../../../"), first, strings.ReplaceAll(err.Error(), "\n", " "))
				}
			}
		}
		return nil
	})
	fmt.Println("tried", seen)
}
