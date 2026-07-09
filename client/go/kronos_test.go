package kronos

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestNewClient(t *testing.T) {
	c := NewClient([]string{" http://127.0.0.1:8081 ", "http://127.0.0.1:8082"}, "token")
	eps := c.getEndpoints()
	if len(eps) != 2 || eps[0] != "http://127.0.0.1:8081" || eps[1] != "http://127.0.0.1:8082" {
		t.Fatalf("unexpected endpoints: %v", eps)
	}
	if c.authToken != "token" {
		t.Fatalf("unexpected token: %s", c.authToken)
	}
}

func TestPut(t *testing.T) {

	var putReqMethod string
	var putReqPath string
	var putReqBody []byte
	var idempotencyHeader string

	testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		putReqMethod = r.Method
		putReqPath = r.URL.Path
		body, _ := io.ReadAll(r.Body)
		putReqBody = body
		idempotencyHeader = r.Header.Get("Idempotency-Key")

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"committed","index":12}`))
	}))
	defer testServer.Close()

	c := NewClient([]string{testServer.URL}, "")
	res, err := c.Put("my-key", []byte("my-value"), nil, "custom-key")
	if err != nil {
		t.Fatalf("PUT failed: %v", err)
	}

	if putReqMethod != "PUT" {
		t.Errorf("expected Method PUT, got %s", putReqMethod)
	}
	if putReqPath != "/keys/my-key" {
		t.Errorf("expected Path /keys/my-key, got %s", putReqPath)
	}
	if string(putReqBody) != "my-value" {
		t.Errorf("expected Body my-value, got %s", string(putReqBody))
	}
	if idempotencyHeader != "custom-key" {
		t.Errorf("expected Idempotency-Key custom-key, got %s", idempotencyHeader)
	}
	if res["status"] != "committed" || res["index"].(float64) != 12 {
		t.Errorf("unexpected response: %v", res)
	}
}

func TestGet(t *testing.T) {
	testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("at") == "45" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("historic-value"))
		} else if r.URL.Path == "/keys/missing" {
			w.WriteHeader(http.StatusNotFound)
		} else {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("latest-value"))
		}
	}))
	defer testServer.Close()

	c := NewClient([]string{testServer.URL}, "")

	// Test GET latest
	val, err := c.Get("my-key", nil, "")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	if string(val) != "latest-value" {
		t.Errorf("expected latest-value, got %s", string(val))
	}

	// Test GET at revision
	at := int64(45)
	valAt, err := c.Get("my-key", &at, "")
	if err != nil {
		t.Fatalf("GET at rev failed: %v", err)
	}
	if string(valAt) != "historic-value" {
		t.Errorf("expected historic-value, got %s", string(valAt))
	}

	// Test GET missing (404)
	_, err = c.Get("missing", nil, "")
	if err != os.ErrNotExist {
		t.Errorf("expected os.ErrNotExist, got %v", err)
	}
}

func TestCAS(t *testing.T) {
	testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var bodyMap map[string]string
		_ = json.Unmarshal(body, &bodyMap)

		expDec, _ := base64.StdEncoding.DecodeString(bodyMap["expected"])
		valDec, _ := base64.StdEncoding.DecodeString(bodyMap["value"])

		if string(expDec) == "old-val" && string(valDec) == "new-val" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"committed","index":15}`))
		} else {
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer testServer.Close()

	c := NewClient([]string{testServer.URL}, "")
	res, err := c.CAS("my-key", []byte("old-val"), []byte("new-val"), "")
	if err != nil {
		t.Fatalf("CAS failed: %v", err)
	}
	if res["status"] != "committed" {
		t.Errorf("expected status committed, got %v", res)
	}
}

func TestRedirect307(t *testing.T) {
	var secondServerCalled bool
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondServerCalled = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"committed"}`))
	}))
	defer secondServer.Close()

	firstServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", secondServer.URL+r.URL.Path)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer firstServer.Close()

	c := NewClient([]string{firstServer.URL}, "")
	_, err := c.Put("my-key", []byte("val"), nil, "")
	if err != nil {
		t.Fatalf("PUT with redirect failed: %v", err)
	}

	if !secondServerCalled {
		t.Error("expected second server to be called after 307 redirect")
	}
	// The client's endpoints list should have captured the redirect destination at front
	eps := c.getEndpoints()
	if eps[0] != secondServer.URL {
		t.Errorf("expected endpoints list to prioritize redirected target, endpoints=%v", eps)
	}
}

func TestFailover(t *testing.T) {
	// First endpoint is a closed port (simulate connect failure)
	dummyURL := "http://127.0.0.1:54321"

	// Second endpoint is a working server
	var secondServerCalled bool
	secondServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondServerCalled = true
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"committed"}`))
	}))
	defer secondServer.Close()

	c := NewClient([]string{dummyURL, secondServer.URL}, "")
	_, err := c.Put("my-key", []byte("val"), nil, "")
	if err != nil {
		t.Fatalf("PUT with failover failed: %v", err)
	}

	if !secondServerCalled {
		t.Error("expected second server to be called after first one failed")
	}
}
