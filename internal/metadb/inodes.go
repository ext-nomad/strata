package metadb

import (
	"strings"
)

// InodeEntry represents a single inode mapping (file or directory).
type InodeEntry struct {
	Type       string // "file" or "dir"
	Infohash   string
	FileIdx    int
	FullPath   string
	RelPath    string
	Basename   string
	InodeValue uint64
}

// DeleteFileInodes deletes specific file paths from the inodes table in batches of 500.
func (d *DB) DeleteFileInodes(paths []string) (int, error) {
	if len(paths) == 0 {
		return 0, nil
	}
	total := 0
	const batchSize = 500
	for i := 0; i < len(paths); i += batchSize {
		end := i + batchSize
		if end > len(paths) {
			end = len(paths)
		}
		batch := paths[i:end]
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(batch)), ",")
		args := make([]interface{}, len(batch))
		for j, p := range batch {
			args[j] = p
		}
		res, err := d.db.Exec(`DELETE FROM inodes WHERE type = 'file' AND full_path IN (`+placeholders+`)`, args...)
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += int(n)
	}
	return total, nil
}

// LoadAll returns all inode entries for populating in-memory maps at startup.
func (d *DB) LoadAll() ([]InodeEntry, error) {
	rows, err := d.db.Query(
		"SELECT type, infohash, file_idx, full_path, rel_path, basename, inode_value FROM inodes",
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []InodeEntry
	for rows.Next() {
		var e InodeEntry
		var infohash, relPath, basename *string
		var fileIdx *int
		var rawInode int64
		if err := rows.Scan(&e.Type, &infohash, &fileIdx, &e.FullPath, &relPath, &basename, &rawInode); err != nil {
			return nil, err
		}
		e.InodeValue = uint64(rawInode) // bit pattern preserved; handles dir inodes with high bit set
		if infohash != nil {
			e.Infohash = *infohash
		}
		if fileIdx != nil {
			e.FileIdx = *fileIdx
		}
		if relPath != nil {
			e.RelPath = *relPath
		}
		if basename != nil {
			e.Basename = *basename
		}
		entries = append(entries, e)
	}

	return entries, rows.Err()
}
