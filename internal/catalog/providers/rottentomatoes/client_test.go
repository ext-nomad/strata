package rottentomatoes

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"strata/internal/catalog"
)

func TestClient_FetchMoviesAtHome_Success(t *testing.T) {
	htmlPayload := `<!DOCTYPE html>
<html>
<head>
<script type="application/ld+json">
{
  "@context": "https://schema.org",
  "@type":"ItemList",
  "itemListElement": {
    "itemListElement": [
      {
        "@type": "Movie",
        "name": "Dune: Part Two",
        "dateCreated": "2024"
      },
      {
        "@type": "Movie",
        "name": "Civil War",
        "dateCreated": "2024"
      },
      {
        "@type": "Movie",
        "name": "Furiosa: A Mad Max Saga",
        "dateCreated": "2024"
      }
    ]
  }
}
</script>
</head>
<body><h1>Movies at Home</h1></body>
</html>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(htmlPayload))
	}))
	defer srv.Close()

	client := NewClient(
		WithBaseURL(srv.URL),
		WithRetry(catalog.NewRetryPolicy(1, 0)),
	)

	entries, err := client.FetchMoviesAtHome(context.Background())
	if err != nil {
		t.Fatalf("FetchMoviesAtHome failed: %v", err)
	}

	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(entries))
	}

	expected := []Entry{
		{Title: "Dune: Part Two", Year: "2024"},
		{Title: "Civil War", Year: "2024"},
		{Title: "Furiosa: A Mad Max Saga", Year: "2024"},
	}

	for i, exp := range expected {
		if entries[i].Title != exp.Title || entries[i].Year != exp.Year {
			t.Errorf("entry[%d] = %+v, want %+v", i, entries[i], exp)
		}
	}
}

func TestClient_FetchMoviesAtHome_NoLDJSON(t *testing.T) {
	htmlPayload := `<!DOCTYPE html><html><body><h1>No JSON-LD</h1></body></html>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write([]byte(htmlPayload))
	}))
	defer srv.Close()

	client := NewClient(
		WithBaseURL(srv.URL),
		WithRetry(catalog.NewRetryPolicy(1, 0)),
	)

	_, err := client.FetchMoviesAtHome(context.Background())
	if err == nil {
		t.Fatal("expected error when ItemList is missing, got nil")
	}
	if !strings.Contains(err.Error(), "ItemList JSON-LD block not found") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestClient_FetchMoviesAtHome_CorruptJSON(t *testing.T) {
	htmlPayload := `<!DOCTYPE html>
<html>
<head>
<script type="application/ld+json">
{
  "@type":"ItemList",
  "invalid-json...
</script>
</head>
<body></body>
</html>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write([]byte(htmlPayload))
	}))
	defer srv.Close()

	client := NewClient(
		WithBaseURL(srv.URL),
		WithRetry(catalog.NewRetryPolicy(1, 0)),
	)

	_, err := client.FetchMoviesAtHome(context.Background())
	if err == nil {
		t.Fatal("expected error on corrupt JSON, got nil")
	}
	if !strings.Contains(err.Error(), "parse ItemList JSON-LD") {
		t.Errorf("expected JSON parse error, got: %v", err)
	}
}

func TestClient_FetchMoviesAtHome_HTTP500(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := NewClient(
		WithBaseURL(srv.URL),
		WithRetry(catalog.NewRetryPolicy(1, 0)),
	)

	_, err := client.FetchMoviesAtHome(context.Background())
	if err == nil {
		t.Fatal("expected error on HTTP 500, got nil")
	}
}
