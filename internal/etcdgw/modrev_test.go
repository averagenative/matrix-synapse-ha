package etcdgw

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func txnBody(t *testing.T, f *fake) map[string]any {
	t.Helper()
	if f.count() != 1 || f.hits[0] != "/v3/kv/txn" {
		t.Fatalf("hits = %v, want one /v3/kv/txn", f.hits)
	}
	return decodeBody(t, f.lastBody())
}

func compareKeys(t *testing.T, body map[string]any) (keys, revs []string) {
	t.Helper()
	for _, c := range body["compare"].([]any) {
		m := c.(map[string]any)
		if m["result"] != "EQUAL" || m["target"] != "MOD" {
			t.Errorf("compare = %v, want EQUAL on MOD", m)
		}
		rev, isString := m["mod_revision"].(string)
		if !isString {
			t.Errorf("mod_revision %v must be a string", m["mod_revision"])
		}
		keys = append(keys, m["key"].(string))
		revs = append(revs, rev)
	}
	return keys, revs
}

func TestPutIfModRevisions(t *testing.T) {
	f := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{f.URL}, nil, time.Second)
	ok, err := c.PutIfModRevisions(context.Background(), "b/key", []byte("v"), map[string]int64{"z/init": 0, "b/key": 12, "a/other": 3})
	if err != nil || !ok {
		t.Fatalf("ok = %v err = %v", ok, err)
	}
	body := txnBody(t, f)
	keys, revs := compareKeys(t, body)
	if want := []string{enc("a/other"), enc("b/key"), enc("z/init")}; !reflect.DeepEqual(keys, want) {
		t.Errorf("compare keys = %v, want sorted %v", keys, want)
	}
	if want := []string{"3", "12", "0"}; !reflect.DeepEqual(revs, want) {
		t.Errorf("revisions = %v, want %v", revs, want)
	}
	succ := body["success"].([]any)
	if len(succ) != 1 {
		t.Fatalf("success = %v", succ)
	}
	put := succ[0].(map[string]any)["request_put"].(map[string]any)
	if put["key"] != enc("b/key") || put["value"] != enc("v") {
		t.Errorf("request_put = %v", put)
	}
	if _, has := body["failure"]; has {
		t.Error("a failure branch must not be sent")
	}
}

func TestDeleteIfModRevisions(t *testing.T) {
	f := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{f.URL}, nil, time.Second)
	ok, err := c.DeleteIfModRevisions(context.Background(), "d/key", map[string]int64{"i/key": 7, "d/key": 9})
	if err != nil || !ok {
		t.Fatalf("ok = %v err = %v", ok, err)
	}
	body := txnBody(t, f)
	keys, revs := compareKeys(t, body)
	if want := []string{enc("d/key"), enc("i/key")}; !reflect.DeepEqual(keys, want) {
		t.Errorf("compare keys = %v", keys)
	}
	if want := []string{"9", "7"}; !reflect.DeepEqual(revs, want) {
		t.Errorf("revisions = %v", revs)
	}
	succ := body["success"].([]any)
	if len(succ) != 1 {
		t.Fatalf("success = %v", succ)
	}
	del := succ[0].(map[string]any)["request_delete_range"].(map[string]any)
	if del["key"] != enc("d/key") {
		t.Errorf("request_delete_range = %v", del)
	}
	if _, has := succ[0].(map[string]any)["request_put"]; has {
		t.Error("a delete must not carry a put")
	}
}

func TestModRevisionTxnOutcomes(t *testing.T) {
	calls := map[string]func(*Client) (bool, error){
		"put": func(c *Client) (bool, error) {
			return c.PutIfModRevisions(context.Background(), "k", []byte("v"), map[string]int64{"k": 0})
		},
		"delete": func(c *Client) (bool, error) {
			return c.DeleteIfModRevisions(context.Background(), "k", map[string]int64{"k": 1})
		},
	}
	for name, call := range calls {
		for _, tt := range []struct {
			resp string
			want bool
		}{
			{`{"header":{},"succeeded":true}`, true},
			{`{"header":{},"succeeded":false}`, false},
			{`{"header":{}}`, false}, // etcd omits false
		} {
			f := newFake(t, fixed(200, tt.resp))
			ok, err := call(New([]string{f.URL}, nil, time.Second))
			if err != nil || ok != tt.want {
				t.Errorf("%s %s: ok = %v err = %v, want %v", name, tt.resp, ok, err, tt.want)
			}
		}
		f := newFake(t, fixed(200, `not json`))
		if _, err := call(New([]string{f.URL}, nil, time.Second)); err == nil {
			t.Errorf("%s: bad JSON gave no error", name)
		}
		f = newFake(t, fixed(http.StatusInternalServerError, `boom`))
		if _, err := call(New([]string{f.URL}, nil, time.Second)); err == nil {
			t.Errorf("%s: a 500 gave no error", name)
		}
	}
}

// A transaction that may have been sent is not retried on another endpoint.
func TestModRevisionTxnNotRetried(t *testing.T) {
	bad := newFake(t, fixed(http.StatusInternalServerError, `boom`))
	good := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{bad.URL, good.URL}, nil, time.Second)
	if _, err := c.PutIfModRevisions(context.Background(), "k", []byte("v"), map[string]int64{"k": 0}); err == nil {
		t.Error("a 500 gave no error")
	}
	if good.count() != 0 {
		t.Errorf("the second endpoint got %d request(s)", good.count())
	}
}
