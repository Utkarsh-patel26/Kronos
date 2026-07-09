package kronos

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Client is the official Go SDK client for Kronos.
type Client struct {
	mu        sync.RWMutex
	endpoints []string
	authToken string
	client    *http.Client
}

// NewClient creates a new Kronos client instance.
func NewClient(endpoints []string, authToken string) *Client {
	// Clean endpoints
	var cleaned []string
	for _, ep := range endpoints {
		ep = strings.TrimSpace(ep)
		if ep != "" {
			cleaned = append(cleaned, ep)
		}
	}
	// Default client redirects are disabled since we handle 307 redirects manually
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}
	httpClient := &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Timeout: 30 * time.Second,
	}

	return &Client{
		endpoints: cleaned,
		authToken: authToken,
		client:    httpClient,
	}
}

func (c *Client) generateIdempotencyKey() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (c *Client) getEndpoints() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	eps := make([]string, len(c.endpoints))
	copy(eps, c.endpoints)
	return eps
}

func (c *Client) prependEndpoint(ep string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Check if already exists
	for i, existing := range c.endpoints {
		if existing == ep {
			// Move to front
			c.endpoints = append([]string{ep}, append(c.endpoints[:i], c.endpoints[i+1:]...)...)
			return
		}
	}
	c.endpoints = append([]string{ep}, c.endpoints...)
}

func (c *Client) request(method string, path string, body []byte, headers map[string]string, queryParams map[string]string, redirectHops int) (int, http.Header, []byte, error) {
	if redirectHops > 5 {
		return 0, nil, nil, errors.New("kronos client: too many redirect hops")
	}

	endpoints := c.getEndpoints()
	if len(endpoints) == 0 {
		return 0, nil, nil, errors.New("kronos client: no endpoints configured")
	}

	var lastErr error

	for _, endpoint := range endpoints {
		// Resolve final URL
		base, err := url.Parse(endpoint)
		if err != nil {
			lastErr = err
			continue
		}
		rel, err := url.Parse(path)
		if err != nil {
			return 0, nil, nil, err
		}
		u := base.ResolveReference(rel)

		// Set query parameters
		q := u.Query()
		for k, v := range queryParams {
			q.Set(k, v)
		}
		u.RawQuery = q.Encode()

		// Prepare request
		var bodyReader io.Reader
		if body != nil {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequest(method, u.String(), bodyReader)
		if err != nil {
			return 0, nil, nil, err
		}

		// Apply headers
		if c.authToken != "" {
			req.Header.Set("Authorization", "Bearer "+c.authToken)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}

		resp, err := c.client.Do(req)
		if err != nil {
			// Failover to next endpoint on transport errors
			lastErr = err
			continue
		}

		respBody, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			lastErr = err
			continue
		}

		code := resp.StatusCode

		// Check for redirects
		if code == http.StatusTemporaryRedirect || code == http.StatusMovedPermanently || code == http.StatusFound || code == http.StatusSeeOther {
			loc := resp.Header.Get("Location")
			if loc == "" {
				return code, resp.Header, respBody, errors.New("kronos client: redirect location header missing")
			}

			// Parse next location, which could be relative or absolute
			locURL, err := url.Parse(loc)
			if err != nil {
				return 0, nil, nil, err
			}
			resolvedLoc := u.ResolveReference(locURL)

			// Prepend new redirect endpoint candidate
			nextEndpoint := resolvedLoc.Scheme + "://" + resolvedLoc.Host
			c.prependEndpoint(nextEndpoint)

			// Parse query params from resolved redirect location
			nextQueryParams := make(map[string]string)
			for k, values := range resolvedLoc.Query() {
				if len(values) > 0 {
					nextQueryParams[k] = values[0]
				}
			}

			return c.request(method, resolvedLoc.Path, body, headers, nextQueryParams, redirectHops+1)
		}

		return code, resp.Header, respBody, nil
	}

	return 0, nil, nil, fmt.Errorf("kronos client: all endpoints failed; last error: %w", lastErr)
}

// Put writes a key-value pair to Kronos.
func (c *Client) Put(key string, value []byte, ttl *int, idempotencyKey string) (map[string]interface{}, error) {
	if idempotencyKey == "" {
		idempotencyKey = c.generateIdempotencyKey()
	}
	headers := map[string]string{
		"Content-Type":    "application/octet-stream",
		"Idempotency-Key": idempotencyKey,
	}
	queryParams := make(map[string]string)
	if ttl != nil {
		queryParams["ttl"] = strconv.Itoa(*ttl)
	}

	code, _, respBody, err := c.request("PUT", "/keys/"+url.PathEscape(key), value, headers, queryParams, 0)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kronos client: PUT returned status %d: %s", code, string(respBody))
	}

	var res map[string]interface{}
	if err := json.Unmarshal(respBody, &res); err != nil {
		return nil, err
	}
	return res, nil
}

// Get reads the value of a key. Returns os.ErrNotExist if the key is not found (404).
func (c *Client) Get(key string, at *int64, consistency string) ([]byte, error) {
	queryParams := make(map[string]string)
	if at != nil {
		queryParams["at"] = strconv.FormatInt(*at, 10)
	}
	if consistency != "" {
		queryParams["consistency"] = consistency
	}

	code, _, respBody, err := c.request("GET", "/keys/"+url.PathEscape(key), nil, nil, queryParams, 0)
	if err != nil {
		return nil, err
	}
	if code == http.StatusNotFound {
		return nil, os.ErrNotExist
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kronos client: GET returned status %d: %s", code, string(respBody))
	}

	return respBody, nil
}

// Delete removes a key from Kronos.
func (c *Client) Delete(key string, idempotencyKey string) (map[string]interface{}, error) {
	if idempotencyKey == "" {
		idempotencyKey = c.generateIdempotencyKey()
	}
	headers := map[string]string{
		"Idempotency-Key": idempotencyKey,
	}

	code, _, respBody, err := c.request("DELETE", "/keys/"+url.PathEscape(key), nil, headers, nil, 0)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kronos client: DELETE returned status %d: %s", code, string(respBody))
	}

	var res map[string]interface{}
	if err := json.Unmarshal(respBody, &res); err != nil {
		return nil, err
	}
	return res, nil
}

// CAS performs a Compare-And-Swap. `expected` matches current value (nil matches absence).
func (c *Client) CAS(key string, expected []byte, value []byte, idempotencyKey string) (map[string]interface{}, error) {
	if idempotencyKey == "" {
		idempotencyKey = c.generateIdempotencyKey()
	}

	expectedB64 := ""
	if expected != nil {
		expectedB64 = base64.StdEncoding.EncodeToString(expected)
	}
	valueB64 := base64.StdEncoding.EncodeToString(value)

	bodyMap := map[string]string{
		"expected": expectedB64,
		"value":    valueB64,
	}
	bodyBytes, err := json.Marshal(bodyMap)
	if err != nil {
		return nil, err
	}

	headers := map[string]string{
		"Content-Type":    "application/json",
		"Idempotency-Key": idempotencyKey,
	}

	code, _, respBody, err := c.request("POST", "/keys/"+url.PathEscape(key)+"/cas", bodyBytes, headers, nil, 0)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kronos client: CAS returned status %d: %s", code, string(respBody))
	}

	var res map[string]interface{}
	if err := json.Unmarshal(respBody, &res); err != nil {
		return nil, err
	}
	return res, nil
}

// Watch subscribes to key watch notifications.
func (c *Client) Watch(key string, rev int64, timeoutMs int) (map[string]interface{}, error) {
	queryParams := map[string]string{
		"rev":       strconv.FormatInt(rev, 10),
		"timeoutMs": strconv.Itoa(timeoutMs),
	}

	code, _, respBody, err := c.request("GET", "/watch/"+url.PathEscape(key), nil, nil, queryParams, 0)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kronos client: WATCH returned status %d: %s", code, string(respBody))
	}

	var res map[string]interface{}
	if err := json.Unmarshal(respBody, &res); err != nil {
		return nil, err
	}
	return res, nil
}

// WatchPrefix subscribes to key watches matching a prefix.
func (c *Client) WatchPrefix(prefix string, rev int64, timeoutMs int) (map[string]interface{}, error) {
	queryParams := map[string]string{
		"prefix":    prefix,
		"rev":       strconv.FormatInt(rev, 10),
		"timeoutMs": strconv.Itoa(timeoutMs),
	}

	code, _, respBody, err := c.request("GET", "/watch", nil, nil, queryParams, 0)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("kronos client: WATCH prefix returned status %d: %s", code, string(respBody))
	}

	var res map[string]interface{}
	if err := json.Unmarshal(respBody, &res); err != nil {
		return nil, err
	}
	return res, nil
}

// Backup retrieves consistent cluster backup at a revision and writes it to filepath.
func (c *Client) Backup(at int64, filepath string) error {
	queryParams := map[string]string{
		"at": strconv.FormatInt(at, 10),
	}

	code, _, respBody, err := c.request("GET", "/admin/backup", nil, nil, queryParams, 0)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("kronos client: BACKUP returned status %d: %s", code, string(respBody))
	}

	return os.WriteFile(filepath, respBody, 0644)
}
