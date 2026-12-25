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
	if info != nil {
		if v := strings.TrimPrefix(strings.TrimSpace(info.Main.Version), "v"); v != "" && v != "(devel)" {
			return v
		}
	}
	return defaultVersion
}
