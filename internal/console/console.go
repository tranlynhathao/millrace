// Package console is the web page the API serves at /console/: jobs as they
// run, with their logs and files, the tools, the pipelines, the keys and the
// audit log. It is plain files that call the same API as any other client, with
// a key the person types in.
package console

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed static
var static embed.FS

// policy lets the page run only its own script. Results live in the object
// store, at another address, so pictures and text may come from there.
const policy = "default-src 'self'; img-src 'self' data: http: https:; connect-src 'self' http: https:; " +
	"object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// Handler serves the page; mount it with the prefix stripped.
func Handler() http.Handler {
	files, err := fs.Sub(static, "static")
	if err != nil {
		panic(err) // the folder is compiled in
	}
	serve := http.FileServerFS(files)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", policy)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-cache")
		serve.ServeHTTP(w, r)
	})
}
