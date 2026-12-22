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

// assertDirEmpty fails when dir holds an entry. It tells a run that stopped
// before opening its result files from one that opened them: the per-owner
// result files are created on first use, so their absence alone says little.
func assertDirEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if len(names) != 0 {
		t.Errorf("%s holds %v; want an empty directory", dir, names)
	}
}

func TestCopyBackupListWritesTheWholeFile(t *testing.T) {
	srcDir := t.TempDir()
	content := "r1\nr2\nr3" // the last row of the input has no newline
	writeFile(t, srcDir, "input.txt", content)
	dir := t.TempDir()
	if err := copyRunList(filepath.Join(srcDir, "input.txt"), dir, backupRunFiles); err != nil {
		t.Fatal(err)
	}
	if got := readTestFile(t, dir, backupListName); got != content {
		t.Errorf("the list in the result directory is %q; want the input file, %q", got, content)
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
}

func TestCopyBackupListLeavesNoListWhenTheSourceCannotBeRead(t *testing.T) {
	dir := t.TempDir()
	if err := copyRunList(filepath.Join(t.TempDir(), "missing.txt"), dir, backupRunFiles); err == nil {
		t.Fatal("copying a file that does not exist succeeded")
	}
	assertFileAbsent(t, dir, backupListName)
	assertFileAbsent(t, dir, backupListName+".tmp")
}

// TestPutBackupListWritesTheRemovedCheckpointToDiskBeforeTheNewListAppears
// — after a power loss the directory must never hold the new list together
// with the checkpoint of the old one, which would send the next run past
// rows of the new list that were never handled. So the removal of the
// checkpoint is made durable (the directory is fsynced) before the rename
// that puts the new list in place.
func TestPutBackupListWritesTheRemovedCheckpointToDiskBeforeTheNewListAppears(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupListName, "old\n")
	writeFile(t, dir, backupCheckpointName, "7\n")
	var syncs []string
	listDirSync = func(d string) error {
		syncs = append(syncs, d)
		if _, err := os.Stat(filepath.Join(d, backupCheckpointName)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the directory was fsynced while the old checkpoint was still in it (stat error: %v)", err)
		}
		if got := readTestFile(t, d, backupListName); got != "old\n" {
			t.Errorf("the list is %q when the directory is fsynced; want the old one still, %q", got, "old\n")
		}
		return nil
	}
	t.Cleanup(func() { listDirSync = fsyncDir })

	if err := putRunList(dir, backupRunFiles, func(w *bufio.Writer) error {
		_, err := w.WriteString("new\n")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if len(syncs) != 1 || syncs[0] != dir {
		t.Fatalf("the directory was fsynced at %v; want once, %s", syncs, dir)
	}
	assertFileContent(t, dir, backupListName, "new\n")
}

// TestPutBackupListGoesOnWhenTheDirectoryCannotBeFsynced — not every
// filesystem lets a directory be fsynced. That costs the guarantee above,
// not the run.
func TestPutBackupListGoesOnWhenTheDirectoryCannotBeFsynced(t *testing.T) {
	dir := t.TempDir()
	listDirSync = func(string) error { return errors.New("operation not supported") }
	t.Cleanup(func() { listDirSync = fsyncDir })

	if err := putRunList(dir, backupRunFiles, func(w *bufio.Writer) error {
		_, err := w.WriteString("new\n")
		return err
	}); err != nil {
		t.Fatalf("putting the list failed because the directory could not be fsynced: %v", err)
	}
	assertFileContent(t, dir, backupListName, "new\n")
}

// TestRunListInPlaceStartsAtTheDirectorysCheckpoint — a run that goes on
// with the list already in its directory starts at the row after that
// directory's checkpoint; without one, at the first row.
func TestRunListInPlaceStartsAtTheDirectorysCheckpoint(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupListName, "a\nb\nc\n")
	checkpoint, rows, err := runListInPlace(dir, backupRunFiles)
	if err != nil || checkpoint != 0 || rows != 3 {
		t.Fatalf("runListInPlace = (%d, %d, %v) without a checkpoint; want (0, 3, nil)", checkpoint, rows, err)
	}
	writeFile(t, dir, backupCheckpointName, "2\n")
	if checkpoint, rows, err = runListInPlace(dir, backupRunFiles); err != nil || checkpoint != 2 || rows != 3 {
		t.Fatalf("runListInPlace = (%d, %d, %v) with the checkpoint at row 2; want (2, 3, nil)", checkpoint, rows, err)
	}
}

// TestRunListInPlaceRefusesACheckpointPastTheList — a checkpoint that
// names a row the list does not have belongs to another list.
func TestRunListInPlaceRefusesACheckpointPastTheList(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupListName, "a\nb\n")
	writeFile(t, dir, backupCheckpointName, "5\n")
	if _, _, err := runListInPlace(dir, backupRunFiles); err == nil {
		t.Fatal("runListInPlace returned no error although the checkpoint names row 5 of a list of 2 rows")
	}
}

func TestPutBackupListRemovesTheCheckpointAfterTheNewListIsWritten(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupCheckpointName, "7\n")
	if err := putRunList(dir, backupRunFiles, func(w *bufio.Writer) error {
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
	if err := putRunList(dir, backupRunFiles, func(w *bufio.Writer) error {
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

// TestPutRunListRemovesTheTemporaryListWhenTheCheckpointCannotBeRemoved —
// the new list is already written under its temporary name when the
// checkpoint is removed. If that fails, the temporary list must go too:
// left there, it looks like a list waiting to be put in place.
func TestPutRunListRemovesTheTemporaryListWhenTheCheckpointCannotBeRemoved(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, backupListName, "old\n")
	// A directory that is not empty, where the checkpoint should be: it
	// cannot be removed the way a file is.
	if err := os.Mkdir(filepath.Join(dir, backupCheckpointName), 0755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, backupCheckpointName), "keep", "")

	if err := putRunList(dir, backupRunFiles, func(w *bufio.Writer) error {
		_, err := w.WriteString("new\n")
		return err
	}); err == nil {
		t.Fatal("putting the list succeeded although the checkpoint could not be removed")
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
	if got := readTestFile(t, dir, backupListName); got != "old\n" {
		t.Errorf("the list is %q after the failed attempt; want the old one, %q", got, "old\n")
	}
}

// TestPutRunListRemovesTheTemporaryListWhenTheRenameFails — the same, when
// the last step, the rename, is what fails.
func TestPutRunListRemovesTheTemporaryListWhenTheRenameFails(t *testing.T) {
	dir := t.TempDir()
	// A directory that is not empty, where the list should be: the
	// temporary list cannot be renamed onto it.
	if err := os.Mkdir(filepath.Join(dir, backupListName), 0755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, backupListName), "keep", "")

	if err := putRunList(dir, backupRunFiles, func(w *bufio.Writer) error {
		_, err := w.WriteString("new\n")
		return err
	}); err == nil {
		t.Fatal("putting the list succeeded although the rename failed")
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
}

func TestWriteResumeListKeepsTheRowsAfterTheCheckpoint(t *testing.T) {
	prev := t.TempDir()
	writeFile(t, prev, backupListName, "r1\nr2\nr3\nr4\nr5") // no newline on the last row
	writeFile(t, prev, backupCheckpointName, "2\n")
	dir := t.TempDir()
	listRows, checkpoint, remaining, err := writeResumeList(prev, dir, backupRunFiles)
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
	listRows, checkpoint, remaining, err := writeResumeList(prev, dir, backupRunFiles)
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
	if _, _, _, err := writeResumeList(prev, dir, backupRunFiles); err == nil {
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
	if _, _, _, err := writeResumeList(dir, dir, backupRunFiles); err == nil {
		t.Fatal("a checkpoint past the end of the list was accepted")
	}
	if got := readTestFile(t, dir, backupListName); got != "r1\nr2\n" {
		t.Errorf("the list is %q after the refusal; want the old one, %q", got, "r1\nr2\n")
	}
	assertFileAbsent(t, dir, backupListName+".tmp")
}

func TestWriteResumeListRefusesADirectoryWithoutAList(t *testing.T) {
	dir := t.TempDir()
	if _, _, _, err := writeResumeList(t.TempDir(), dir, backupRunFiles); err == nil {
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
	if _, _, _, err := writeResumeList(dir, dir, backupRunFiles); err != nil {
		t.Fatal(err)
	}
	if got := readTestFile(t, dir, backupListName); got != "r3\nr4\nr5\n" {
		t.Errorf("the list is %q; want %q", got, "r3\nr4\nr5\n")
	}
	assertFileAbsent(t, dir, backupCheckpointName)
	assertFileAbsent(t, dir, backupListName+".tmp")
}
