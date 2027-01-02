package supervisor

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestUnreapedLeaderReleasesGroup(t *testing.T) {
	cmd := exec.Command("sh", "-c", "exit 0")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// Deliberately defer Wait so the leader stays a zombie throughout the check.
	defer cmd.Wait()
	pid := cmd.Process.Pid
	deadline := time.Now().Add(3 * time.Second)
	for !ProcessGone(pid, pid) {
		if time.Now().After(deadline) {
			t.Fatal("unreaped leader still treated as live")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := syscall.Kill(-pid, 0); err != nil {
		t.Fatalf("expected a signal-visible zombie: %v", err)
	}
}

// Exercise the actual Linux stat layout. The sibling cannot exit until
// the test kills it, so observing Z on the leader is a stable barrier.
func TestZombieLeaderWithLiveSibling(t *testing.T) {
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skip("C compiler unavailable for pthread fixture")
	}
	bin := filepath.Join(t.TempDir(), "sibling")
	build := exec.Command(cc, "-pthread", "-x", "c", "-", "-o", bin)
	build.Stdin = strings.NewReader(`
#include <pthread.h>
#include <unistd.h>
static void *worker(void *arg) {
    for (;;) pause();
}
int main(void) {
    pthread_t thread;
    if (pthread_create(&thread, 0, worker, 0)) return 1;
    pthread_exit(0);
}
`)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("compile fixture: %v: %s", err, out)
	}
	cmd := exec.Command(bin)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), ") Z ") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("leader did not exit")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !IsProcessAlive(pid) || ProcessGroupGone(pid) || ProcessGone(pid, pid) {
		t.Fatal("live sibling incorrectly accepted as proof of exit")
	}
}
