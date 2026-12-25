package sandbox

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// landlockNeeded is the first version of Landlock that keeps a program from
// signalling processes outside its sandbox, the worker among them: Linux 6.12.
const landlockNeeded = 6

// Main takes over when the process was started as one of the helpers, and
// returns at once otherwise.
func Main() {
	if len(os.Args) < 2 {
		return
	}
	switch os.Args[1] {
	case superviseArg:
		os.Exit(supervise(os.Args[2], os.Args[3:]))
	case enterArg:
		err := enter(os.Args[2], os.Args[3:])
		fmt.Fprintln(os.Stderr, "sandbox:", err)
		os.Exit(125)
	case checkArg:
		os.Exit(0)
	}
}

// Check says why programs cannot be isolated here, or nil. It tries it: a
// container runtime may forbid what the kernel has.
func Check() error {
	version, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 {
		return fmt.Errorf("Landlock is not available: %w", errno)
	}
	if version < landlockNeeded {
		return fmt.Errorf("Landlock version %d here; version %d (Linux 6.12) is needed", version, landlockNeeded)
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(self, checkArg)
	cmd.Env = []string{}
	report, err := Wrap(cmd, Spec{Read: []string{self}, Memory: 256 << 20, CPUs: 1, Processes: 8, Disk: 1 << 20})
	if err != nil {
		return err
	}
	out, err := cmd.CombinedOutput()
	report()
	if err != nil {
		return fmt.Errorf("a trial run failed: %w: %s", err, bytes.TrimSpace(out))
	}
	return nil
}

// Wrap changes cmd, before it is started, to run inside a sandbox. The function
// returned is called once cmd has ended, started or not, and says which limit
// the program was ended for, if it was. cmd must not use ExtraFiles itself.
func Wrap(cmd *exec.Cmd, spec Spec) (func() string, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return nil, err
	}
	read, write, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Args = append([]string{self, superviseArg, string(encoded)}, cmd.Args...)
	cmd.Path, cmd.Err = self, nil
	cmd.ExtraFiles = []*os.File{write}
	// The supervisor ends the program and collects what is left of it. A command
	// without a context has nothing to cancel it, and may not be given this.
	if cmd.Cancel != nil {
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	}
	return func() string {
		_ = write.Close()
		defer read.Close()
		kind, _ := io.ReadAll(io.LimitReader(read, 64))
		return string(kind)
	}, nil
}

// supervise runs the program and returns the status to end with.
func supervise(encoded string, argv []string) int {
	fail := func(err error) int { fmt.Fprintln(os.Stderr, "sandbox:", err); return 125 }
	var spec Spec
	if err := json.Unmarshal([]byte(encoded), &spec); err != nil {
		return fail(err)
	}
	report := os.NewFile(3, "report")
	unix.CloseOnExec(3)
	// What the program leaves behind is ours to collect.
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return fail(err)
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)

	runtime.LockOSThread() // Pdeathsig follows the thread that starts the child
	self, err := os.Executable()
	if err != nil {
		return fail(err)
	}
	child := exec.Command(self, append([]string{enterArg, encoded}, argv...)...)
	child.Stdin, child.Stdout, child.Stderr = os.Stdin, os.Stdout, os.Stderr
	child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := child.Start(); err != nil {
		return fail(err)
	}
	group := child.Process.Pid
	// Only the program holds the pipes now, so their readers see it end.
	_ = os.Stdin.Close()

	exited := make(chan syscall.WaitStatus, 1)
	go func() {
		for {
			var status syscall.WaitStatus
			pid, err := syscall.Wait4(-1, &status, 0, nil)
			if pid == group {
				exited <- status
			}
			if errors.Is(err, syscall.ECHILD) {
				close(exited)
				return
			}
		}
	}()
	// No process can leave the group: the filter forbids it. So this ends all
	// of them, those being started this instant included.
	end := func() { _ = syscall.Kill(-group, syscall.SIGKILL) }

	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	var status syscall.WaitStatus
	breach := ""
	for running := true; running; {
		select {
		case s, ok := <-exited:
			if ok {
				status = s
			}
			running = false
		case <-stop:
			end()
		case <-tick.C:
			if breach == "" {
				if breach = over(spec, group); breach != "" {
					end()
				}
			}
		}
	}
	end()
	for range exited { // until there is nothing left to collect
	}
	// A program that ended by itself may still have left too much behind.
	if breach == "" && written(spec.Write, nil) > spec.Disk {
		breach = DiskLimit
	}
	if breach != "" {
		_, _ = report.WriteString(breach)
	}
	switch {
	case status.Signaled() || breach != "":
		signal.Reset()
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {}
	default:
		return status.ExitStatus()
	}
}

// over names the limit the process group is beyond, or nothing.
func over(spec Spec, group int) string {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return ""
	}
	processes, pages := 0, int64(0)
	var members []string
	for _, e := range entries {
		if e.Name()[0] < '0' || e.Name()[0] > '9' {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if err != nil {
			continue
		}
		// After the name, which may hold anything: state, parent, group, ...
		f := strings.Fields(string(b[bytes.LastIndexByte(b, ')')+1:]))
		if len(f) < 22 || f[0] == "Z" || f[2] != strconv.Itoa(group) {
			continue
		}
		rss, _ := strconv.ParseInt(f[21], 10, 64)
		processes, pages = processes+1, pages+rss
		members = append(members, e.Name())
	}
	switch {
	case processes > spec.Processes:
		return TooManyProcesses
	case pages*int64(os.Getpagesize()) > spec.Memory:
		return OutOfMemory
	case written(spec.Write, members) > spec.Disk:
		return DiskLimit
	}
	return ""
}

// written is how much the folders hold, with the files the processes still have
// open after removing them. Too many files count as too much.
func written(dirs []string, processes []string) (total int64) {
	files := 0
	for _, dir := range dirs {
		_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if info, err := d.Info(); err == nil {
				if st, ok := info.Sys().(*syscall.Stat_t); ok {
					total += st.Blocks * 512
				}
			}
			if files++; files > maxFiles {
				total = 1 << 62
				return fs.SkipAll
			}
			return nil
		})
	}
	for _, pid := range processes {
		fds, _ := os.ReadDir("/proc/" + pid + "/fd")
		for _, fd := range fds {
			path := "/proc/" + pid + "/fd/" + fd.Name()
			target, err := os.Readlink(path)
			if err != nil || !strings.HasSuffix(target, " (deleted)") || !under(target, dirs) {
				continue
			}
			var st unix.Stat_t
			if unix.Stat(path, &st) == nil {
				total += st.Blocks * 512
			}
		}
	}
	return total
}

func under(path string, dirs []string) bool {
	for _, dir := range dirs {
		if strings.HasPrefix(path, dir+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

// enter locks the process down and becomes the program. It returns only on
// failure.
func enter(encoded string, argv []string) error {
	var spec Spec
	if err := json.Unmarshal([]byte(encoded), &spec); err != nil {
		return err
	}
	path, err := exec.LookPath(argv[0])
	if err != nil {
		return err
	}
	runtime.LockOSThread()
	// The kernel takes this one first when memory runs out, not the worker.
	if err := os.WriteFile("/proc/self/oom_score_adj", []byte("1000"), 0); err != nil {
		return err
	}
	if err := pin(spec.CPUs); err != nil {
		return err
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return err
	}
	if err := confine(spec); err != nil {
		return fmt.Errorf("landlock: %w", err)
	}
	// A last line of defence against a program that starts processes faster
	// than the watcher looks. The count is per user, so it is generous.
	tasks := uint64(ownTasks()) + uint64(spec.Processes)*8 + 512
	limits := map[int]uint64{unix.RLIMIT_CORE: 0, unix.RLIMIT_NOFILE: 1024, unix.RLIMIT_FSIZE: uint64(spec.Disk),
		unix.RLIMIT_NPROC: tasks}
	if !spec.Devices {
		// One process cannot even ask for more than twice what all may hold.
		limits[unix.RLIMIT_DATA] = uint64(spec.Memory) * 2
	}
	for which, v := range limits {
		var now unix.Rlimit
		if err := unix.Getrlimit(which, &now); err != nil {
			return err
		}
		v = min(v, now.Max)
		if err := unix.Setrlimit(which, &unix.Rlimit{Cur: v, Max: v}); err != nil {
			return fmt.Errorf("limit %d: %w", which, err)
		}
	}
	if err := filter(spec); err != nil {
		return fmt.Errorf("seccomp: %w", err)
	}
	return syscall.Exec(path, argv, os.Environ())
}

// pin leaves the program n of the processors it could use.
func pin(n int) error {
	var all, some unix.CPUSet
	if err := unix.SchedGetaffinity(0, &all); err != nil {
		return err
	}
	for i := 0; some.Count() < min(n, all.Count()); i++ {
		if all.IsSet(i) {
			some.Set(i)
		}
	}
	return unix.SchedSetaffinity(0, &some)
}

func ownTasks() (n int) {
	uid := uint32(os.Getuid())
	dirs, _ := filepath.Glob("/proc/[0-9]*/task")
	for _, dir := range dirs {
		var st unix.Stat_t
		if unix.Stat(filepath.Dir(dir), &st) == nil && st.Uid == uid {
			tasks, _ := os.ReadDir(dir)
			n += len(tasks)
		}
	}
	return n
}

// What a program may read of the system. Of /etc only what running and name
// lookup need: an operator may keep other things there. Of /proc only its own
// folder and facts about the machine: the folders of other processes show their
// command lines, which hold other jobs' parameters.
var system = []string{"/usr", "/lib", "/lib32", "/lib64", "/bin", "/sbin", "/opt",
	"/proc/self", "/proc/cpuinfo", "/proc/meminfo", "/proc/stat", "/proc/loadavg", "/proc/version", "/proc/filesystems",
	"/proc/sys", "/sys/devices/system", "/sys/fs/cgroup",
	"/etc/ld.so.cache", "/etc/ld.so.conf", "/etc/ld.so.conf.d", "/etc/alternatives", "/etc/localtime", "/etc/mime.types",
	"/etc/passwd", "/etc/group", "/etc/nsswitch.conf", "/etc/hosts", "/etc/resolv.conf", "/etc/ssl"}

const (
	fileRights = unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_WRITE_FILE |
		unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_TRUNCATE | unix.LANDLOCK_ACCESS_FS_IOCTL_DEV
	readRights = unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_READ_DIR
	allRights  = fileRights | unix.LANDLOCK_ACCESS_FS_READ_DIR | unix.LANDLOCK_ACCESS_FS_REMOVE_DIR |
		unix.LANDLOCK_ACCESS_FS_REMOVE_FILE | unix.LANDLOCK_ACCESS_FS_MAKE_CHAR | unix.LANDLOCK_ACCESS_FS_MAKE_DIR |
		unix.LANDLOCK_ACCESS_FS_MAKE_REG | unix.LANDLOCK_ACCESS_FS_MAKE_SOCK | unix.LANDLOCK_ACCESS_FS_MAKE_FIFO |
		unix.LANDLOCK_ACCESS_FS_MAKE_BLOCK | unix.LANDLOCK_ACCESS_FS_MAKE_SYM | unix.LANDLOCK_ACCESS_FS_REFER
)

// confine limits the files this thread can reach, and keeps it from processes
// and abstract sockets outside.
func confine(spec Spec) error {
	attr := struct{ fs, net, scoped uint64 }{fs: allRights,
		scoped: unix.LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | unix.LANDLOCK_SCOPE_SIGNAL}
	ruleset, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, uintptr(unsafe.Pointer(&attr)), unsafe.Sizeof(attr), 0)
	if errno != 0 {
		return errno
	}
	defer unix.Close(int(ruleset))
	allow := func(path string, rights uint64) error {
		fd, err := unix.Open(path, unix.O_PATH|unix.O_CLOEXEC, 0)
		if errors.Is(err, unix.ENOENT) {
			return nil
		} else if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		defer unix.Close(fd)
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil {
			return err
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR {
			rights &= fileRights
		}
		rule := unix.LandlockPathBeneathAttr{Allowed_access: rights, Parent_fd: int32(fd)}
		if _, _, errno := unix.Syscall6(unix.SYS_LANDLOCK_ADD_RULE, ruleset, unix.LANDLOCK_RULE_PATH_BENEATH,
			uintptr(unsafe.Pointer(&rule)), 0, 0, 0); errno != 0 {
			return fmt.Errorf("%s: %w", path, errno)
		}
		return nil
	}
	rules := map[string]uint64{"/dev/null": allRights, "/dev/zero": readRights, "/dev/random": readRights, "/dev/urandom": readRights}
	for _, p := range append(append([]string{}, system...), spec.Read...) {
		rules[p] |= readRights
	}
	for _, p := range spec.Write {
		rules[p] |= allRights
	}
	if spec.Devices {
		devices, _ := filepath.Glob("/dev/nvidia*")
		for _, p := range append(devices, "/dev/dri", "/dev/dxg", "/dev/shm") {
			rules[p] |= allRights
		}
		// Drivers look widely for their device. A tool with a GPU is one the
		// operator chose, not code a caller sends.
		rules["/proc"] |= readRights
		rules["/sys"] |= readRights
	}
	for path, rights := range rules {
		if err := allow(path, rights); err != nil {
			return err
		}
	}
	if _, _, errno := unix.Syscall(unix.SYS_LANDLOCK_RESTRICT_SELF, ruleset, 0, 0); errno != 0 {
		return errno
	}
	return nil
}

// filter refuses the system calls a sandboxed program has no use for, and all
// sockets but local ones when it has no network.
func filter(spec Spec) error {
	arch := map[string]uint32{"amd64": unix.AUDIT_ARCH_X86_64, "arm64": unix.AUDIT_ARCH_AARCH64}[runtime.GOARCH]
	if arch == 0 {
		return fmt.Errorf("no filter for %s", runtime.GOARCH)
	}
	const and = unix.BPF_ALU | unix.BPF_AND | unix.BPF_K
	const load, equal, atLeast, has, ret = unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K,
		unix.BPF_JMP | unix.BPF_JGE | unix.BPF_K, unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K, unix.BPF_RET | unix.BPF_K
	const nr, archAt, arg0 = 0, 4, 16 // offsets in struct seccomp_data
	refuse := func(errno unix.Errno) unix.SockFilter {
		return unix.SockFilter{Code: ret, K: unix.SECCOMP_RET_ERRNO | uint32(errno)}
	}
	allowed := unix.SockFilter{Code: ret, K: unix.SECCOMP_RET_ALLOW}
	program := []unix.SockFilter{
		{Code: load, K: archAt},
		{Code: equal, K: arch, Jt: 1},
		{Code: ret, K: unix.SECCOMP_RET_KILL_PROCESS},
		{Code: load, K: nr},
	}
	if runtime.GOARCH == "amd64" { // the x32 numbers would pass the list below
		program = append(program, unix.SockFilter{Code: atLeast, K: 0x40000000, Jf: 1}, refuse(unix.EPERM))
	}
	deny := func(errno unix.Errno, calls ...uintptr) {
		for _, call := range calls {
			program = append(program, unix.SockFilter{Code: equal, K: uint32(call), Jf: 1}, refuse(errno))
		}
	}
	deny(unix.EPERM,
		unix.SYS_SETSID, unix.SYS_SETPGID, // leaving the group that is ended together
		unix.SYS_PTRACE, unix.SYS_PROCESS_VM_READV, unix.SYS_PROCESS_VM_WRITEV, unix.SYS_PIDFD_GETFD, unix.SYS_KCMP,
		unix.SYS_UNSHARE, unix.SYS_SETNS, unix.SYS_BPF, unix.SYS_PERF_EVENT_OPEN, unix.SYS_USERFAULTFD,
		unix.SYS_ADD_KEY, unix.SYS_REQUEST_KEY, unix.SYS_KEYCTL,
		unix.SYS_SCHED_SETAFFINITY, unix.SYS_SCHED_SETSCHEDULER, unix.SYS_SCHED_SETPARAM, unix.SYS_SCHED_SETATTR,
		unix.SYS_SETPRIORITY, unix.SYS_IOPRIO_SET,
		// Memory that outlives the program or is not counted against it.
		unix.SYS_SHMGET, unix.SYS_MSGGET, unix.SYS_SEMGET, unix.SYS_MQ_OPEN)
	// Libraries do without these when told the kernel lacks them. io_uring
	// would open sockets unseen, and clone3 hides its flags from a filter.
	deny(unix.ENOSYS, unix.SYS_IO_URING_SETUP, unix.SYS_CLONE3)
	if !spec.Devices {
		deny(unix.ENOSYS, unix.SYS_MEMFD_CREATE)
	}
	// argument refuses call when its first argument passes the test.
	argument := func(call uintptr, test unix.SockFilter, onTrue bool) {
		if onTrue {
			test.Jf = 1
		} else {
			test.Jt = 1
		}
		program = append(program, unix.SockFilter{Code: equal, K: uint32(call), Jf: 4},
			unix.SockFilter{Code: load, K: arg0}, test, refuse(unix.EPERM), allowed)
	}
	argument(unix.SYS_CLONE, unix.SockFilter{Code: has, K: unix.CLONE_NEWUSER}, true)
	argument(unix.SYS_PRLIMIT64, unix.SockFilter{Code: equal, K: 0}, false) // only its own
	argument(unix.SYS_PRCTL, unix.SockFilter{Code: equal, K: unix.PR_SET_DUMPABLE}, true)
	if !spec.Network {
		// No new socket of any kind: a local one reaches whatever listens in the
		// file system. A connected pair stays, but not of datagrams, which can
		// be pointed anywhere.
		deny(unix.EPERM, unix.SYS_SOCKET)
		program = append(program,
			unix.SockFilter{Code: equal, K: unix.SYS_SOCKETPAIR, Jf: 6},
			unix.SockFilter{Code: load, K: arg0 + 8}, // its type
			unix.SockFilter{Code: and, K: 0xf},
			unix.SockFilter{Code: equal, K: unix.SOCK_DGRAM, Jt: 1},
			unix.SockFilter{Code: equal, K: unix.SOCK_RAW, Jf: 1},
			refuse(unix.EPERM), allowed)
	}
	program = append(program, allowed)
	prog := unix.SockFprog{Len: uint16(len(program)), Filter: &program[0]}
	_, _, errno := unix.Syscall(unix.SYS_SECCOMP, unix.SECCOMP_SET_MODE_FILTER, 0, uintptr(unsafe.Pointer(&prog)))
	runtime.KeepAlive(program)
	if errno != 0 {
		return errno
	}
	return nil
}
