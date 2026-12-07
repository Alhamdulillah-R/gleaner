package wire

import "runtime/debug"

/**
 * Version 是编译这份 gleaner 的 git 提交, 工作区有改动时带 -dirty, 拿不到就是 dev。
 */
func Version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}

	revision := ""
	dirty := false
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			revision = s.Value
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	if len(revision) < 7 {
		return "dev"
	}

	if dirty {
		return revision[:7] + "-dirty"
	}
	return revision[:7]
}
