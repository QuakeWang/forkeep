package version

import (
	"runtime/debug"
	"testing"
)

func TestResolve(t *testing.T) {
	build := func(main, revision, modified string) *debug.BuildInfo {
		return &debug.BuildInfo{Main: debug.Module{Version: main}, Settings: []debug.BuildSetting{
			{Key: "vcs.modified", Value: modified},
			{Key: "vcs.revision", Value: revision},
		}}
	}
	tagged := build("v1.2.3", "1234567", "true")
	local := &debug.BuildInfo{Main: debug.Module{Version: "(devel)"}}
	for _, tc := range []struct {
		override string
		info     *debug.BuildInfo
		want     string
	}{
		{"", nil, defaultVersion},
		{"", local, defaultVersion},
		{"", build("(devel)", "  ", "true"), defaultVersion},
		{"", build("(devel)", " 0123456789abcdef ", "false"), "0.1.0-dev+0123456789ab"},
		{"", build("(devel)", "0123456789abcdef", "true"), "0.1.0-dev+0123456789ab-dirty"},
		{"", build("", "abc1234", ""), "0.1.0-dev+abc1234"},
		{"v1.0.0", build("(devel)", "abc1234", "true"), "1.0.0"},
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
