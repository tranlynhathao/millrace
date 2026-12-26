package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tranlynhathao/millrace/client"
	"github.com/tranlynhathao/millrace/internal/workspace"
)

// serveMCP offers every tool of the server to an AI agent. It runs beside the
// agent, so the agent works with files where it already is; it can read and
// write inside one folder only.
func serveMCP(ctx context.Context, c *client.Client, args []string) error {
	flags := flag.NewFlagSet("mcp", flag.ContinueOnError)
	folder := flags.String("root", ".", "the only folder the agent's files may be in")
	if err := flags.Parse(args); err != nil {
		return err
	}
	root, err := os.OpenRoot(*folder)
	if err != nil {
		return err
	}
	defer root.Close()
	tools, err := c.Tools(ctx)
	if err != nil {
		return err
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "millrace", Version: "1"}, nil)
	at, err := filepath.Abs(*folder)
	if err != nil {
		return err
	}
	for _, t := range tools {
		server.AddTool(describe(t, at), func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			text, err := call(ctx, c, root, t, r.Params.Arguments)
			if err != nil { // for the agent to read and act on
				return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: err.Error()}}}, nil
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}, nil
		})
	}
	return server.Run(ctx, &mcp.StdioTransport{})
}

// describe turns a tool into one an agent can call: its parameters, the files
// to work on and the folder for what it makes, both inside root.
func describe(t client.Tool, root string) *mcp.Tool {
	schema := t.Params.CloneSchemas()
	schema.Properties["files"] = &jsonschema.Schema{Type: "array", Items: &jsonschema.Schema{Type: "string"},
		MinItems: &t.Inputs.Min, MaxItems: &t.Inputs.Max,
		Description: t.Inputs.Description + " Give their paths on this machine, inside " + root +
			"; they are sent to the tool for you." + of(t.Inputs.Types)}
	schema.Properties["folder"] = &jsonschema.Schema{Type: "string",
		Description: "Folder to write the results to, inside " + root + ": `.` for that folder itself. It is made if " +
			"it does not exist."}
	schema.Required = append(schema.Required, "folder")
	if t.Inputs.Min > 0 {
		schema.Required = append(schema.Required, "files")
	}
	if t.Workspace {
		schema.Properties["workspace"] = &jsonschema.Schema{Type: "string", Pattern: workspace.Name.String(),
			Description: "Name a folder that the service keeps between calls, like `analysis`: this call starts with " +
				"the files earlier calls left in it and leaves its own. It is not the folder above."}
	}
	schema.Properties["overwrite"] = &jsonschema.Schema{Type: "boolean",
		Description: "Let files unpacked from a zip replace files that `folder` already has. They are left alone otherwise."}
	text := t.Description
	for _, o := range t.Outputs {
		text += fmt.Sprintf("\nWrites %s: %s", o.Name, o.Description)
	}
	text += "\nResults are written to `folder` on this machine, and what a zip holds is unpacked there too. A file " +
		"that is there already is replaced only with `overwrite: true`; hidden files and folders are never unpacked. " +
		"The answer lists the files written and gives the text of the small ones."
	return &mcp.Tool{Name: t.Name, Description: text, InputSchema: schema}
}

// of names the types a tool reads, when it holds its files to some.
func of(types []string) string {
	if len(types) == 0 {
		return ""
	}
	return " Only files of type " + strings.Join(types, ", ") + "."
}

func call(ctx context.Context, c *client.Client, root *os.Root, t client.Tool, arguments json.RawMessage) (string, error) {
	var params map[string]any
	var where struct {
		Files     []string `json:"files"`
		Folder    string   `json:"folder"`
		Workspace string   `json:"workspace"`
		Overwrite bool     `json:"overwrite"`
	}
	if err := errors.Join(json.Unmarshal(arguments, &params), json.Unmarshal(arguments, &where)); err != nil {
		return "", err
	}
	delete(params, "files")
	delete(params, "folder")
	delete(params, "overwrite")
	if t.Workspace {
		delete(params, "workspace")
	} else {
		where.Workspace = ""
	}
	folder, err := inside(root, where.Folder)
	if err != nil {
		return "", err
	}
	files := make([]*os.File, len(where.Files))
	for i, name := range where.Files {
		path, err := inside(root, name)
		if err != nil {
			return "", err
		}
		if files[i], err = root.Open(path); err != nil {
			return "", err
		}
		defer files[i].Close()
	}
	keys, err := c.UploadFiles(ctx, files...)
	if err != nil {
		return "", err
	}
	job, err := c.Submit(ctx, uuid.NewString(), client.Request{Tool: t.Name, Params: params, Inputs: keys,
		Workspace: where.Workspace})
	if err != nil {
		return "", err
	}
	if job, err = c.Wait(ctx, job.ID, 300*time.Millisecond); err != nil {
		return "", err
	}
	if job.State != "succeeded" {
		return "", fmt.Errorf("job %s %s: %s: %s", job.ID, job.State, job.ErrorKind, job.Error)
	}
	if err := root.MkdirAll(folder, 0o755); err != nil {
		return "", err
	}
	paths, err := save(ctx, c, job, root, folder)
	if err != nil {
		return "", err
	}
	var all, left []string
	for _, path := range paths {
		all = append(all, path)
		if filepath.Ext(path) != ".zip" {
			continue
		}
		// run-python's output.txt is what the code printed, which the result already has.
		skip := ""
		if t.Name == "run-python" {
			skip = "output.txt"
		}
		unpacked, kept, err := unpack(root, folder, path, skip, where.Overwrite)
		if err != nil {
			return "", fmt.Errorf("%s: %w", path, err)
		}
		all, left = append(all, unpacked...), append(left, kept...)
	}
	said := map[string]any{"job": job.ID, "files": all, "result": job.Result, "text": texts(root, all)}
	if len(left) > 0 {
		said["not_written"] = left
	}
	answer, err := json.Marshal(said)
	return string(answer), err
}

// inside turns a path the agent gave, absolute or not, into one relative to
// root. The root itself then refuses to leave its folder, links included; this
// says so first, in words an agent can act on.
func inside(root *os.Root, path string) (string, error) {
	if path == "" {
		return "", errors.New("a path is empty")
	}
	base, err := filepath.Abs(root.Name())
	if err != nil {
		return "", err
	}
	rel := filepath.Clean(path)
	if filepath.IsAbs(path) {
		if rel, err = filepath.Rel(base, path); err != nil {
			return "", err
		}
	}
	if !filepath.IsLocal(rel) {
		return "", fmt.Errorf("%s is outside %s: only paths inside that folder can be used, `.` being the folder itself",
			path, base)
	}
	return rel, nil
}

const (
	// mostUnpacked bounds what one zip may put on the agent's machine.
	mostUnpacked = 256 << 20
	mostFiles    = 4096
	// maxText is the most of the text files' content an answer carries.
	maxText = 32 << 10
)

// unpack writes what the zip holds into the folder, all of it inside root.
// The names come from code that ran in the service's sandbox, so it writes
// nothing hidden, nothing through a link and, unless told to, over nothing.
// It returns the paths written and, with the reason, those it left in the zip.
func unpack(root *os.Root, folder, path, skip string, overwrite bool) (written, left []string, err error) {
	f, err := root.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	archive, err := zip.NewReader(f, info.Size())
	if err != nil {
		return nil, nil, err
	}
	room := int64(mostUnpacked)
	for _, entry := range archive.File {
		name := filepath.FromSlash(entry.Name)
		if entry.Name == skip || !entry.Mode().IsRegular() {
			continue
		}
		if !filepath.IsLocal(name) || len(written) >= mostFiles {
			return written, left, fmt.Errorf("it holds %q, which is not unpacked", entry.Name)
		}
		to := filepath.Join(folder, name)
		if to == path {
			continue // the zip that is being read
		}
		why, err := refused(root, folder, name, overwrite)
		if err != nil {
			return written, left, err
		}
		if why != "" {
			left = append(left, to+": "+why)
			continue
		}
		if err := root.MkdirAll(filepath.Dir(to), 0o755); err != nil {
			return written, left, err
		}
		n, err := copyEntry(root, to, entry, room)
		if err != nil {
			return written, left, err
		}
		if room -= n; room < 0 {
			return written, left, fmt.Errorf("it holds more than %d bytes", mostUnpacked)
		}
		written = append(written, to)
	}
	return written, left, nil
}

// refused says why the file of this name is not to be written, or nothing.
func refused(root *os.Root, folder, name string, overwrite bool) (string, error) {
	parts := strings.Split(filepath.Clean(name), string(filepath.Separator))
	if slices.ContainsFunc(parts, func(p string) bool { return strings.HasPrefix(p, ".") }) {
		return "hidden files and folders are not unpacked", nil
	}
	at := folder
	for i, part := range parts {
		at = filepath.Join(at, part)
		info, err := root.Lstat(at)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return "", nil
		case err != nil:
			return "", err
		case info.Mode()&fs.ModeSymlink != 0:
			return "a link is in the way", nil
		case i == len(parts)-1 && !overwrite:
			return "a file of this name is there; `overwrite: true` replaces it", nil
		}
	}
	return "", nil
}

func copyEntry(root *os.Root, to string, entry *zip.File, limit int64) (int64, error) {
	from, err := entry.Open()
	if err != nil {
		return 0, err
	}
	defer from.Close()
	out, err := root.Create(to)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(out, io.LimitReader(from, limit+1))
	return n, errors.Join(err, out.Close())
}

// texts is the content of the files that are small text, for an agent that
// cannot open them itself.
func texts(root *os.Root, paths []string) map[string]string {
	found := map[string]string{}
	left := int64(maxText)
	for _, path := range paths {
		info, err := root.Stat(path)
		if err != nil || info.Size() > left {
			continue
		}
		b, err := root.ReadFile(path)
		if err != nil || !utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0 {
			continue
		}
		found[path] = string(b)
		left -= int64(len(b))
	}
	return found
}
