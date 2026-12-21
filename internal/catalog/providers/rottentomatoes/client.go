// Package rottentomatoes scrapes the public "Movies at Home" list (recent digital/streaming
// releases). Rotten Tomatoes has no public API and the visible poster grid is client-side
// rendered, but the server-rendered HTML embeds a schema.org ItemList JSON-LD block with the
// same titles for SEO purposes, so a plain HTTP GET is enough — no headless browser needed.
package rottentomatoes

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"strata/internal/catalog"
)

const moviesAtHomeURL = "https://www.rottentomatoes.com/browse/movies_at_home/"

// Entry is a single title from the "Movies at Home" list.
type Entry struct {
	Title string
	Year  string
}

// Client is a Rotten Tomatoes scraper client.
type Client struct {
	http    *http.Client
	baseURL string
	proxy   catalog.ProxyFunc
	retry   *catalog.RetryPolicy
}

// Option configures a Rotten Tomatoes client.
type Option func(*Client)

// WithBaseURL overrides the scrape URL.
func WithBaseURL(u string) Option {
	return func(c *Client) {
		c.baseURL = u
	}
}

// WithHTTPClient overrides the underlying http.Client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		c.http = hc
	}
}

// WithProxy configures an HTTP proxy function for the client.
func WithProxy(p catalog.ProxyFunc) Option {
	return func(c *Client) {
		c.proxy = p
	}
}

// WithRetry sets the retry policy for HTTP requests.
func WithRetry(r *catalog.RetryPolicy) Option {
	return func(c *Client) {
		c.retry = r
	}
}

// NewClient creates a new Rotten Tomatoes scraper client.
func NewClient(opts ...Option) *Client {
	c := &Client{
		baseURL: moviesAtHomeURL,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.http == nil {
		c.http = catalog.NewClient(15*time.Second, c.proxy)
	}
	return c
}

// FetchMoviesAtHome returns the titles currently listed on the "Movies at Home" page.
func (c *Client) FetchMoviesAtHome(ctx context.Context) ([]Entry, error) {
	reqURL := c.baseURL
	if reqURL == "" {
		reqURL = moviesAtHomeURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")

	resp, err := catalog.DoWithPolicy(ctx, c.http, req, c.retry)
	if err != nil {
		return nil, err
	}
	data, err := catalog.ReadAll(resp)
	if err != nil {
		return nil, err
	}

	return parseItemList(string(data))
}

func parseItemList(html string) ([]Entry, error) {
	idx := strings.Index(html, `"@type":"ItemList"`)
	if idx == -1 {
		return nil, fmt.Errorf("rottentomatoes: ItemList JSON-LD block not found")
	}
	scriptStart := strings.LastIndex(html[:idx], "<script")
	if scriptStart == -1 {
		return nil, fmt.Errorf("rottentomatoes: enclosing <script> tag not found")
	}
	contentStart := strings.Index(html[scriptStart:], ">")
	if contentStart == -1 {
		return nil, fmt.Errorf("rottentomatoes: malformed script tag")
	}
	contentStart += scriptStart + 1
	scriptEnd := strings.Index(html[contentStart:], "</script>")
	if scriptEnd == -1 {
		return nil, fmt.Errorf("rottentomatoes: script closing tag not found")
	}
	jsonStr := strings.TrimSpace(html[contentStart : contentStart+scriptEnd])

	var parsed struct {
		ItemListElement struct {
			ItemListElement []struct {
				Name        string `json:"name"`
				DateCreated string `json:"dateCreated"`
			} `json:"itemListElement"`
		} `json:"itemListElement"`
	}
	if err := json.Unmarshal([]byte(jsonStr), &parsed); err != nil {
		return nil, fmt.Errorf("rottentomatoes: parse ItemList JSON-LD: %w", err)
	}

	entries := make([]Entry, 0, len(parsed.ItemListElement.ItemListElement))
	for _, it := range parsed.ItemListElement.ItemListElement {
		if it.Name == "" {
			continue
		}
		entries = append(entries, Entry{Title: it.Name, Year: it.DateCreated})
	}
	return entries, nil
}
