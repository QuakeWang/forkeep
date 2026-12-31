package supervisor

import (
	"os/exec"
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
