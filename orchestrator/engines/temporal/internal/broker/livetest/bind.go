package livetest

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/corpus"
	"github.com/aktisai/orchestrator/engines/temporal/internal/broker/driver"
)

// Bind binds a Corpus sample to its Connection sample through the
// production corpus.Binder: the join, the allowedScopes cap and driver
// construction are all the code that ships. The ONE seam substituted is the
// Secret lookup, which answers serviceToken for whatever Secret the
// Connection names.
//
// The factory's Getenv answers "" for everything, so a stray
// SLACK_API_ORIGIN / ATLASSIAN_API_ORIGIN / GDRIVE_API_ORIGIN in the shell
// (the e2e fakes' overrides) can never point a live test at a fake.
func Bind(t testing.TB, provider string, factory driver.Factory, corpusObj, connectionObj *unstructured.Unstructured, serviceToken string) *corpus.Binding {
	t.Helper()
	c, err := corpus.DecodeCorpus(corpusObj)
	if err != nil {
		t.Fatalf("decode corpus sample: %v", err)
	}
	conn, err := corpus.DecodeConnection(connectionObj)
	if err != nil {
		t.Fatalf("decode connection sample: %v", err)
	}
	binder := corpus.Binder{
		Factories: map[string]driver.Factory{provider: factory},
		Getenv:    func(string) string { return "" },
	}
	readSecret := func(context.Context, string, string) (string, error) { return serviceToken, nil }
	binding, err := binder.Bind(context.Background(), c, conn, readSecret)
	if err != nil {
		t.Fatalf("bind %s over %s: %v", c.Metadata.Name, conn.Metadata.Name, err)
	}
	t.Logf("corpus %s over connection %s: driver %s, scope %+v", binding.Name, binding.Connection, binding.Driver.Provider(), binding.Scope)
	return binding
}
