package cache

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	tailProofSuffix = ".warmup-tail.cov"
	tailProofMagic  = "strata-tail-proof v1"
)

func tailProofPath(path string) string {
	return path + ".cov"
}

func writeTailProof(path string, spans []tailSpan) error {
	var buf bytes.Buffer
	buf.WriteString(tailProofMagic + "\n")
	for _, s := range spans {
		fmt.Fprintf(&buf, "range %d %d\n", s.start, s.end)
	}

	proofPath := tailProofPath(path)
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(proofPath)+".*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(buf.Bytes()); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, proofPath)
}

func readTailProof(path string, fileSize int64) ([]tailSpan, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("the tail proof is empty")
	}
	if strings.TrimSpace(scanner.Text()) != tailProofMagic {
		return nil, fmt.Errorf("the tail proof has an unknown header")
	}

	var spans []tailSpan
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[0] != "range" {
			return nil, fmt.Errorf("malformed tail proof line: %q", line)
		}
		start, errStart := strconv.ParseInt(fields[1], 10, 64)
		end, errEnd := strconv.ParseInt(fields[2], 10, 64)
		if errStart != nil || errEnd != nil {
			return nil, fmt.Errorf("malformed tail proof range: %q", line)
		}
		if start < 0 || end <= start {
			return nil, fmt.Errorf("malformed tail proof range: %q", line)
		}
		if end > fileSize {
			return nil, fmt.Errorf("the tail proof claims %d bytes, the file holds %d", end, fileSize)
		}
		spans = append(spans, tailSpan{start, end})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return spans, nil
}
