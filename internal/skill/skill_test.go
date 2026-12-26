package skill

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRepoSkillMDMatchesStub(t *testing.T) {
	path := filepath.Join("..", "..", "skills", "forkeep", "SKILL.md")
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if string(got) != StubSkillMD {
		t.Fatalf("%s diverged from skill.StubSkillMD; keep them byte-for-byte identical", path)
	}
}
