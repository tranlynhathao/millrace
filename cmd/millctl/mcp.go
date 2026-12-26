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
	"os"
	"path/filepath"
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
	for _, t := range tools {
		server.AddTool(describe(t), func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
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
// to work on and the folder for what it makes.
func describe(t client.Tool) *mcp.Tool {
	schema := t.Params.CloneSchemas()
	schema.Properties["files"] = &jsonschema.Schema{Type: "array", Items: &jsonschema.Schema{Type: "string"},
		MinItems: &t.Inputs.Min, MaxItems: &t.Inputs.Max,
		Description: t.Inputs.Description + " Paths of files of type " + strings.Join(t.Inputs.Types, ", ") + "."}
	schema.Properties["folder"] = &jsonschema.Schema{Type: "string",
		Description: "Folder to write the results to. It is made if it does not exist."}
	schema.Required = append(schema.Required, "folder")
	if t.Inputs.Min > 0 {
		schema.Required = append(schema.Required, "files")
	}
	if t.Workspace {
		schema.Properties["workspace"] = &jsonschema.Schema{Type: "string", Pattern: workspace.Name.String(),
			Description: "Name a folder that the service keeps between calls, like `analysis`: this call starts with " +
				"the files earlier calls left in it and leaves its own. It is not the folder above."}
	}
	text := t.Description
	for _, o := range t.Outputs {
		text += fmt.Sprintf("\nWrites %s: %s", o.Name, o.Description)
	}
	text += "\nResults are written to `folder` on this machine, and what a zip holds is unpacked there too, " +
		"replacing files of the same names. The answer lists the files and gives the text of the small ones."
	return &mcp.Tool{Name: t.Name, Description: text, InputSchema: schema}
}

func call(ctx context.Context, c *client.Client, root *os.Root, t client.Tool, arguments json.RawMessage) (string, error) {
	var params map[string]any
	var where struct {
		Files     []string `json:"files"`
		Folder    string   `json:"folder"`
		Workspace string   `json:"workspace"`
	}
	if err := errors.Join(json.Unmarshal(arguments, &params), json.Unmarshal(arguments, &where)); err != nil {
		return "", err
	}
	delete(params, "files")
	delete(params, "folder")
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
	var all []string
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
		unpacked, err := unpack(root, folder, path, skip)
		if err != nil {
			return "", fmt.Errorf("%s: %w", path, err)
		}
		all = append(all, unpacked...)
	}
	answer, err := json.Marshal(map[string]any{"job": job.ID, "files": all, "result": job.Result, "text": texts(root, all)})
	return string(answer), err
}

// inside turns a path the agent gave, absolute or not, into one relative to
// root. The root itself then refuses to leave its folder, links included.
func inside(root *os.Root, path string) (string, error) {
	if path == "" {
		return "", errors.New("a path is empty")
	}
	if !filepath.IsAbs(path) {
		return path, nil
	}
	base, err := filepath.Abs(root.Name())
	if err != nil {
		return "", err
	}
	return filepath.Rel(base, path)
}

const (
	// mostUnpacked bounds what one zip may put on the agent's machine.
	mostUnpacked = 256 << 20
	mostFiles    = 4096
	// maxText is the most of the text files' content an answer carries.
	maxText = 32 << 10
)

// unpack writes what the zip holds into the folder, all of it inside root,
// and returns the paths written.
func unpack(root *os.Root, folder, path, skip string) ([]string, error) {
	f, err := root.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	archive, err := zip.NewReader(f, info.Size())
	if err != nil {
		return nil, err
	}
	var paths []string
	left := int64(mostUnpacked)
	for _, entry := range archive.File {
		name := filepath.FromSlash(entry.Name)
		if entry.Name == skip || !entry.Mode().IsRegular() {
			continue
		}
		if !filepath.IsLocal(name) || len(paths) >= mostFiles {
			return paths, fmt.Errorf("it holds %q, which is not unpacked", entry.Name)
		}
		to := filepath.Join(folder, name)
		if to == path {
			continue // the zip that is being read
		}
		if err := root.MkdirAll(filepath.Dir(to), 0o755); err != nil {
			return paths, err
		}
		n, err := copyEntry(root, to, entry, left)
		if err != nil {
			return paths, err
		}
		if left -= n; left < 0 {
			return paths, fmt.Errorf("it holds more than %d bytes", mostUnpacked)
		}
		paths = append(paths, to)
	}
	return paths, nil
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
