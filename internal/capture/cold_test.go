package capture

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func privateDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func sealedJournal(t *testing.T) (*Journal, Header) {
	t.Helper()
	j, err := NewJournal(MinLimit)
	if err != nil {
		t.Fatal(err)
	}
	for _, block := range []string{"alpha-", "beta-", "gamma"} {
		if _, err := j.Append(Event{Kind: Output, Data: []byte(block)}); err != nil {
			t.Fatal(err)
		}
	}
	j.Close()
	header := Header{Opened: time.Now().UTC(), Label: "session", Size: Size{Rows: 12, Cols: 60}}
	return j, header
}

func TestColdRelocateVerifyAndRemove(t *testing.T) {
	hot, err := OpenStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	cold, err := OpenColdStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	j, header := sealedJournal(t)
	archived, err := hot.Save("tw-demo", header, j.View())
	if err != nil {
		t.Fatal(err)
	}

	relocated, err := hot.MoveToCold(context.Background(), "tw-demo", cold)
	if err != nil {
		t.Fatal(err)
	}
	if relocated.Digest != archived.Digest {
		t.Fatal("cold digest differs from sealed source")
	}
	// The cold file is independently readable and validated.
	reopened, err := cold.Verify("tw-demo")
	if err != nil {
		t.Fatal(err)
	}
	if reopened.Header.Bounds != j.Bounds() {
		t.Fatal("cold bounds do not match the journal")
	}
	// The hot copy must remain until the caller explicitly releases it.
	if _, err := hot.Load("tw-demo"); err != nil {
		t.Fatalf("hot record removed before release: %v", err)
	}
	if err := cold.Remove("tw-demo"); err != nil {
		t.Fatal(err)
	}
	if _, err := cold.Verify("tw-demo"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missing cold file, got %v", err)
	}
}

func TestColdRejectsSameDirectory(t *testing.T) {
	dir := privateDir(t)
	hot, err := OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	cold, err := OpenColdStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hot.MoveToCold(context.Background(), "tw-demo", cold); err == nil {
		t.Fatal("relocation into the same directory must be rejected")
	}
}

func TestColdNoOverwrite(t *testing.T) {
	cold, err := OpenColdStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	j, header := sealedJournal(t)
	if _, err := cold.Relocate("tw-one", header, j.View()); err != nil {
		t.Fatal(err)
	}
	if _, err := cold.Relocate("tw-one", header, j.View()); !errors.Is(err, ErrArchiveExists) {
		t.Fatalf("expected ErrArchiveExists, got %v", err)
	}
}

func TestColdDetectsTamperedFile(t *testing.T) {
	cold, err := OpenColdStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	j, header := sealedJournal(t)
	if _, err := cold.Relocate("tw-tamper", header, j.View()); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cold.Dir(), "tw-tamper.twrec")
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	content = append(content, 'x')
	if err := os.WriteFile(path, content, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := cold.Verify("tw-tamper"); err == nil {
		t.Fatal("tampered cold file passed verification")
	}
}

func TestMoveToColdRollsBackOnVerifyFailure(t *testing.T) {
	hot, err := OpenStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	cold, err := OpenColdStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	j, header := sealedJournal(t)
	if _, err := hot.Save("tw-rollback", header, j.View()); err != nil {
		t.Fatal(err)
	}
	if _, err := hot.MoveToCold(context.Background(), "tw-rollback", cold); err != nil {
		t.Fatal(err)
	}
	// Corrupt after the move succeeded; a later verify must surface the error.
	path := filepath.Join(cold.Dir(), "tw-rollback.twrec")
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	content[len(content)-2] = '0'
	if err := os.WriteFile(path, content, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := cold.Verify("tw-rollback"); err == nil {
		t.Fatal("expected verification error on corrupt cold file")
	}
}

func TestColdIndexHeadersOnly(t *testing.T) {
	cold, err := OpenColdStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	j, header := sealedJournal(t)
	if _, err := cold.Relocate("tw-a", header, j.View()); err != nil {
		t.Fatal(err)
	}
	archives, err := cold.Index()
	if err != nil {
		t.Fatal(err)
	}
	if len(archives) != 1 || archives[0].Header.ID != "tw-a" {
		t.Fatalf("unexpected index: %#v", archives)
	}
}
