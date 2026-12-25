// Package sandbox runs a program that is not trusted. It reaches only the
// files it is given, no network unless allowed, and no other process, and it is
// ended when it uses more memory, processes or disk than it may. Everything
// here works inside an unprivileged container; where the kernel cannot do it,
// Check says so and nothing is run half protected.
//
// The program that uses the package is started again as two helpers: a
// supervisor, which watches, and under it a process that locks itself down and
// becomes the program. Main must therefore be called before anything else.
package sandbox

// Spec is what one program may reach and use.
type Spec struct {
	Network bool `json:"network,omitempty"`
	// Devices says the program uses a GPU: its devices are reachable, and
	// memory is bounded by watching it only, as drivers map far more than they
	// use.
	Devices bool `json:"devices,omitempty"`
	// Read are folders and files it may read and run besides the system's own,
	// Write the folders it may change. A path that does not exist is left out.
	Read  []string `json:"read,omitempty"`
	Write []string `json:"write,omitempty"`

	Memory    int64 `json:"memory"` // bytes held by all its processes together
	CPUs      int   `json:"cpus"`
	Processes int   `json:"processes"`
	Disk      int64 `json:"disk"` // bytes under the folders it may change
}

// Kinds of limit a program can be ended for.
const (
	OutOfMemory      = "out_of_memory"
	TooManyProcesses = "too_many_processes"
	DiskLimit        = "disk_limit"
)

const (
	superviseArg = "millrace-sandbox"
	enterArg     = "millrace-sandbox-enter"
	checkArg     = "millrace-sandbox-check"
	// maxFiles bounds what a program leaves behind, however small each file is.
	maxFiles = 10_000
)
