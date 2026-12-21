package library

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadStub(t *testing.T) {
	tmpDir := t.TempDir()

	// 1. JSON format
	jsonPath := filepath.Join(tmpDir, "json_stub.mkv")
	jsonContent := `{"url":"http://localhost:8090/stream/fname.mkv?link=abcdef0123456789abcdef0123456789abcdef01&index=3","size":123456789,"magnet":"magnet:?xt=urn:btih:abcdef0123456789abcdef0123456789abcdef01","imdb":"tt1234567"}`
	if err := os.WriteFile(jsonPath, []byte(jsonContent), 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}

	st, ok := ReadStub(jsonPath)
	if !ok {
		t.Fatalf("expected ReadStub to succeed for JSON stub")
	}
	if st.Hash != "abcdef0123456789abcdef0123456789abcdef01" {
		t.Errorf("expected hash abcdef0123456789abcdef0123456789abcdef01, got %q", st.Hash)
	}
	if st.FileIndex != 3 {
		t.Errorf("expected FileIndex 3, got %d", st.FileIndex)
	}
	if st.Size != 123456789 {
		t.Errorf("expected Size 123456789, got %d", st.Size)
	}
	if st.IMDB != "tt1234567" {
		t.Errorf("expected IMDB tt1234567, got %q", st.IMDB)
	}
	if st.Magnet != "magnet:?xt=urn:btih:abcdef0123456789abcdef0123456789abcdef01" {
		t.Errorf("expected Magnet, got %q", st.Magnet)
	}

	// 2. Legacy text format (4 lines)
	legacyPath := filepath.Join(tmpDir, "legacy_stub.mkv")
	legacyContent := "http://localhost:8090/stream/fname.mkv?link=1234567890123456789012345678901234567890&index=5\n987654321\nmagnet:?xt=urn:btih:1234567890123456789012345678901234567890\ntt7654321\n"
	if err := os.WriteFile(legacyPath, []byte(legacyContent), 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}

	st, ok = ReadStub(legacyPath)
	if !ok {
		t.Fatalf("expected ReadStub to succeed for legacy stub")
	}
	if st.Hash != "1234567890123456789012345678901234567890" {
		t.Errorf("expected hash 1234567890123456789012345678901234567890, got %q", st.Hash)
	}
	if st.FileIndex != 5 {
		t.Errorf("expected FileIndex 5, got %d", st.FileIndex)
	}
	if st.Size != 987654321 {
		t.Errorf("expected Size 987654321, got %d", st.Size)
	}
	if st.IMDB != "tt7654321" {
		t.Errorf("expected IMDB tt7654321, got %q", st.IMDB)
	}
	if st.Magnet != "magnet:?xt=urn:btih:1234567890123456789012345678901234567890" {
		t.Errorf("expected Magnet, got %q", st.Magnet)
	}

	// 3. File exceeding 10KB
	oversizedPath := filepath.Join(tmpDir, "oversized.mkv")
	oversizedData := make([]byte, 10241)
	if err := os.WriteFile(oversizedPath, oversizedData, 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}
	if _, ok := ReadStub(oversizedPath); ok {
		t.Errorf("expected ReadStub to fail for >10KB file")
	}

	// 4. Non-existent file
	if _, ok := ReadStub(filepath.Join(tmpDir, "nonexistent.mkv")); ok {
		t.Errorf("expected ReadStub to fail for non-existent file")
	}

	// 5. Empty file
	emptyPath := filepath.Join(tmpDir, "empty.mkv")
	if err := os.WriteFile(emptyPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}
	if _, ok := ReadStub(emptyPath); ok {
		t.Errorf("expected ReadStub to fail for empty file")
	}

	// 6. Invalid JSON
	invalidJSONPath := filepath.Join(tmpDir, "invalid.mkv")
	if err := os.WriteFile(invalidJSONPath, []byte("{invalid json"), 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}
	if _, ok := ReadStub(invalidJSONPath); ok {
		t.Errorf("expected ReadStub to fail for invalid JSON")
	}
}
