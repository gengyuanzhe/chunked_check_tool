package main

import (
	"bufio"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func readTestFile(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func assertFileAbsent(t *testing.T, dir, name string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("%s exists in %s (stat error: %v); want it absent", name, dir, err)
	}
}

func TestCopyBackupListWritesTheWholeFile(t *testing.T) {
	srcDir := t.TempDir()
	content := "r1\nr2\nr3" // the last row of the input has no newline
	writeFile(t, srcDir, "input.txt", content)
	dir := t.TempDir()
	if err := copyBackupList(filepath.Join(srcDir, "input.txt"), dir); err != nil {
		t.Fatal(err)
	}
	if got := readTestFile(t, dir, backupListName); got != content {
		t.Errorf("the list in the result directory is %q; want the input file, %q", got, content)
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
}

func TestCopyBackupListLeavesNoListWhenTheSourceCannotBeRead(t *testing.T) {
	dir := t.TempDir()
	if err := copyBackupList(filepath.Join(t.TempDir(), "missing.txt"), dir); err == nil {
		t.Fatal("copying a file that does not exist succeeded")
	}
	assertFileAbsent(t, dir, backupListName)
	assertFileAbsent(t, dir, backupListName+".tmp")
}

func TestPutBackupListRemovesTheCheckpointAfterTheNewListIsWritten(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupCheckpointName, "7\n")
	if err := putBackupList(dir, func(w *bufio.Writer) error {
		_, err := w.WriteString("a\nb\n")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := readTestFile(t, dir, backupListName); got != "a\nb\n" {
		t.Errorf("the list is %q; want %q", got, "a\nb\n")
	}
	assertFileAbsent(t, dir, backupCheckpointName)
	assertFileAbsent(t, dir, backupListName+".tmp")
}

// TestPutBackupListKeepsEverythingWhenWritingFails — a list that could not
// be written must not cost the directory its old list or the checkpoint
// that goes with it.
func TestPutBackupListKeepsEverythingWhenWritingFails(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupListName, "old\n")
	writeFile(t, dir, backupCheckpointName, "7\n")
	if err := putBackupList(dir, func(w *bufio.Writer) error {
		w.WriteString("ne")
		return errors.New("disk full")
	}); err == nil {
		t.Fatal("writing the list succeeded although write failed")
	}
	if got := readTestFile(t, dir, backupListName); got != "old\n" {
		t.Errorf("the list is %q after a failed write; want the old one, %q", got, "old\n")
	}
	if got := readTestFile(t, dir, backupCheckpointName); got != "7\n" {
		t.Errorf("the checkpoint is %q after a failed write; want the old one, %q", got, "7\n")
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
}

func TestWriteResumeListKeepsTheRowsAfterTheCheckpoint(t *testing.T) {
	prev := t.TempDir()
	writeFile(t, prev, backupListName, "r1\nr2\nr3\nr4\nr5") // no newline on the last row
	writeFile(t, prev, backupCheckpointName, "2\n")
	dir := t.TempDir()
	listRows, checkpoint, remaining, err := writeResumeList(prev, dir)
	if err != nil {
		t.Fatal(err)
	}
	if listRows != 5 || checkpoint != 2 || remaining != 3 {
		t.Errorf("list rows, checkpoint, remaining = %d, %d, %d; want 5, 2, 3", listRows, checkpoint, remaining)
	}
	if got := readTestFile(t, dir, backupListName); got != "r3\nr4\nr5\n" {
		t.Errorf("the resumed list is %q; want %q", got, "r3\nr4\nr5\n")
	}
}

func TestWriteResumeListWithoutACheckpointStartsAtTheFirstRow(t *testing.T) {
	prev := t.TempDir()
	writeFile(t, prev, backupListName, "r1\nr2\nr3\nr4\nr5\n")
	dir := t.TempDir()
	listRows, checkpoint, remaining, err := writeResumeList(prev, dir)
	if err != nil {
		t.Fatal(err)
	}
	if listRows != 5 || checkpoint != 0 || remaining != 5 {
		t.Errorf("list rows, checkpoint, remaining = %d, %d, %d; want 5, 0, 5", listRows, checkpoint, remaining)
	}
	if got, want := readTestFile(t, dir, backupListName), "r1\nr2\nr3\nr4\nr5\n"; got != want {
		t.Errorf("the resumed list is %q; want the whole previous list, %q", got, want)
	}
}

func TestWriteResumeListRefusesACheckpointItCannotRead(t *testing.T) {
	prev := t.TempDir()
	writeFile(t, prev, backupListName, "r1\nr2\n")
	writeFile(t, prev, backupCheckpointName, "abc\n")
	dir := t.TempDir()
	if _, _, _, err := writeResumeList(prev, dir); err == nil {
		t.Fatal("a checkpoint that is not a row number was accepted")
	}
	assertFileAbsent(t, dir, backupListName)
}

// TestWriteResumeListRefusesACheckpointBeyondTheList — a checkpoint naming
// a row the list does not have belongs to some other list; starting after
// it would skip rows that were never handled. The directory it was read
// from is left as it was.
func TestWriteResumeListRefusesACheckpointBeyondTheList(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupListName, "r1\nr2\n")
	writeFile(t, dir, backupCheckpointName, "9\n")
	if _, _, _, err := writeResumeList(dir, dir); err == nil {
		t.Fatal("a checkpoint past the end of the list was accepted")
	}
	if got := readTestFile(t, dir, backupListName); got != "r1\nr2\n" {
		t.Errorf("the list is %q after the refusal; want the old one, %q", got, "r1\nr2\n")
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
}

func TestWriteResumeListRefusesADirectoryWithoutAList(t *testing.T) {
	dir := t.TempDir()
	if _, _, _, err := writeResumeList(t.TempDir(), dir); err == nil {
		t.Fatal("a previous directory without a list was accepted")
	}
	assertFileAbsent(t, dir, backupListName)
}

// TestWriteResumeListInTheSameDirectoryReplacesListAndCheckpoint — with
// output_dir_timestamp: false the resumed run writes into the directory it
// resumes from. Afterwards no checkpoint may be left that names a row of
// the list that was there before.
func TestWriteResumeListInTheSameDirectoryReplacesListAndCheckpoint(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupListName, "r1\nr2\nr3\nr4\nr5\n")
	writeFile(t, dir, backupCheckpointName, "2\n")
	if _, _, _, err := writeResumeList(dir, dir); err != nil {
		t.Fatal(err)
	}
	if got := readTestFile(t, dir, backupListName); got != "r3\nr4\nr5\n" {
		t.Errorf("the list is %q; want %q", got, "r3\nr4\nr5\n")
	}
	assertFileAbsent(t, dir, backupCheckpointName)
	assertFileAbsent(t, dir, backupListName+".tmp")
}
