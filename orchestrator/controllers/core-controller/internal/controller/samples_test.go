/*
Copyright 2026.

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

package controller

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Every core.aktis.ai object in config/samples and the repo's examples/
// passes the real CRD schemas (CEL included), so they cannot drift from
// the API.
var _ = Describe("Samples and examples", func() {
	ctx := context.Background()

	It("validate against the v1alpha2 CRDs", func() {
		var files []string
		for _, pattern := range []string{
			filepath.Join("..", "..", "config", "samples", "*.yaml"),
			filepath.Join("..", "..", "..", "..", "..", "examples", "*", "*.yaml"),
			// Optional: a rendered chart to check too, e.g.
			// `helm template ... > /tmp/cc.yaml; AKTIS_EXTRA_SAMPLES=/tmp/cc.yaml`.
			os.Getenv("AKTIS_EXTRA_SAMPLES"),
		} {
			if pattern == "" {
				continue
			}
			m, err := filepath.Glob(pattern)
			Expect(err).NotTo(HaveOccurred())
			files = append(files, m...)
		}
		Expect(files).NotTo(BeEmpty())

		n := 0
		for _, f := range files {
			if filepath.Base(f) == "kustomization.yaml" {
				continue
			}
			raw, err := os.ReadFile(f)
			Expect(err).NotTo(HaveOccurred())
			dec := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(string(raw)), 4096)
			for {
				var u unstructured.Unstructured
				if err := dec.Decode(&u.Object); err != nil {
					if errors.Is(err, io.EOF) {
						break
					}
					Fail(f + ": " + err.Error())
				}
				if u.Object == nil || !strings.HasPrefix(u.GetAPIVersion(), "core.aktis.ai/") {
					continue
				}
				Expect(u.GetAPIVersion()).To(Equal("core.aktis.ai/v1alpha2"), f)
				u.SetNamespace("default")
				u.SetName("sample-" + u.GetName())
				// Strict, as kubectl apply is: an unknown field is an error, not
				// silently pruned.
				Expect(k8sClient.Create(ctx, &u, client.DryRunAll, client.FieldValidation("Strict"))).To(Succeed(), "%s: %s %s", f, u.GetKind(), u.GetName())
				n++
			}
		}
		Expect(n).To(BeNumerically(">", 10))
	})
})
