package metadb

// SchedulerJobRecord represents the state of a single scheduled job.
type SchedulerJobRecord struct {
	JobName    string
	LastRun    int64
	NextRun    int64
	LastStatus string
	LastError  string
}

// LoadSchedulerStates reads all job states from scheduler_state.
func (d *DB) LoadSchedulerStates() (map[string]SchedulerJobRecord, error) {
	rows, err := d.db.Query(`SELECT job_name, last_run, next_run, last_status, last_error FROM scheduler_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]SchedulerJobRecord)
	for rows.Next() {
		var r SchedulerJobRecord
		if err := rows.Scan(&r.JobName, &r.LastRun, &r.NextRun, &r.LastStatus, &r.LastError); err != nil {
			return nil, err
		}
		out[r.JobName] = r
	}
	return out, rows.Err()
}

// SaveSchedulerState saves or updates a job's state.
func (d *DB) SaveSchedulerState(rec SchedulerJobRecord) error {
	_, err := d.db.Exec(`INSERT OR REPLACE INTO scheduler_state (job_name, last_run, next_run, last_status, last_error) VALUES (?, ?, ?, ?, ?)`,
		rec.JobName, rec.LastRun, rec.NextRun, rec.LastStatus, rec.LastError)
	return err
}
