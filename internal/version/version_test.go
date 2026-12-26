package version

import (
	"runtime/debug"
	"testing"
)

func TestResolve(t *testing.T) {
	tagged := &debug.BuildInfo{Main: debug.Module{Version: "v1.2.3"}}
	local := &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}
	for _, tc := range []struct {
		override string
		info     *debug.BuildInfo
		want     string
	}{
		{"", nil, defaultVersion},
		{"", local, defaultVersion},
		{"", tagged, "1.2.3"},
		{"0.1.0", tagged, "0.1.0"},
		{" (devel) ", tagged, "1.2.3"},
		{" v1.3.0-custom ", tagged, "1.3.0-custom"},
		{"", &debug.BuildInfo{Main: debug.Module{Version: " v1.2.3 "}}, "1.2.3"},
	} {
		if got := resolve(tc.override, tc.info); got != tc.want {
			t.Errorf("resolve(%q, %v) = %q, want %q", tc.override, tc.info, got, tc.want)
		}
	}
}
