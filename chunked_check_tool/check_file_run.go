// check_file_run.go
package main

// checkJob is one row of a -check-file run's list on its way to a worker:
// the task the row parses to, and the row's number, by which the worker
// reports the row handled (see rowTracker).
type checkJob struct {
	task VerifyTask
	row  int64
}

// parseCheckJob parses one row of a check-file run's list. The row's number
// is its line number in the list.
func parseCheckJob(line, bucket string, lineNum int) (checkJob, error) {
	task, err := parseCheckFileLine(line, bucket, lineNum)
	return checkJob{task: task, row: int64(lineNum)}, err
}
