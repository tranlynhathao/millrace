package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tranlynhathao/millrace/client"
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
	schema.Required = append(schema.Required, "files", "folder")
	text := t.Description
	for _, o := range t.Outputs {
		text += fmt.Sprintf("\nWrites %s: %s", o.Name, o.Description)
	}
	return &mcp.Tool{Name: t.Name, Description: text, InputSchema: schema}
}

func call(ctx context.Context, c *client.Client, root *os.Root, t client.Tool, arguments json.RawMessage) (string, error) {
	var params map[string]any
	var where struct {
		Files  []string `json:"files"`
		Folder string   `json:"folder"`
	}
	if err := errors.Join(json.Unmarshal(arguments, &params), json.Unmarshal(arguments, &where)); err != nil {
		return "", err
	}
	delete(params, "files")
	delete(params, "folder")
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
	job, err := c.Submit(ctx, uuid.NewString(), client.Request{Tool: t.Name, Params: params, Inputs: keys})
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
	answer, err := json.Marshal(map[string]any{"job": job.ID, "files": paths, "result": job.Result})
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
