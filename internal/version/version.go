package version

import (
	"runtime/debug"
	"strings"
)

const defaultVersion = "0.1.0"

// Version can be overridden at link time with -X.
var Version = ""

func Current() string {
	info, _ := debug.ReadBuildInfo()
	return resolve(Version, info)
}

func resolve(override string, info *debug.BuildInfo) string {
	if v := strings.TrimPrefix(strings.TrimSpace(override), "v"); v != "" && v != "(devel)" {
		return v
	}
	if info == nil {
		return defaultVersion
	}
	if v := strings.TrimPrefix(strings.TrimSpace(info.Main.Version), "v"); v != "" && v != "(devel)" {
		return v
	}
	var revision, suffix string
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			revision = strings.TrimSpace(setting.Value)
		case "vcs.modified":
			if setting.Value == "true" {
				suffix = "-dirty"
			}
		}
	}
	if revision == "" {
		return defaultVersion
	}
	return defaultVersion + "-dev+" + revision[:min(len(revision), 12)] + suffix
}
