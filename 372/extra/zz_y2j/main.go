package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"os"

	appsv1 "k8s.io/api/apps/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"
)

// reads a multi-doc manifest; prints {docs, errors} using the API server's YAML rules and strict Deployment decode
func main() {
	r := k8syaml.NewYAMLReader(bufio.NewReader(os.Stdin))
	out := struct {
		Docs   []any
		Errors []string
	}{}
	for {
		b, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(err)
		}
		if len(bytes.TrimSpace(b)) == 0 {
			continue
		}
		var v map[string]any
		if err := yaml.UnmarshalStrict(b, &v); err != nil {
			out.Errors = append(out.Errors, "parse: "+err.Error())
			continue
		}
		if v == nil {
			continue
		}
		out.Docs = append(out.Docs, v)
		if v["kind"] == "Deployment" {
			if err := yaml.UnmarshalStrict(b, &appsv1.Deployment{}); err != nil {
				out.Errors = append(out.Errors, "decode: "+err.Error())
			}
		}
	}
	json.NewEncoder(os.Stdout).Encode(out)
}
