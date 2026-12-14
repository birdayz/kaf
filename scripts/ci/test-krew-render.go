package main

import (
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"

	"github.com/rajatjindal/krew-release-bot/pkg/source"
)

// Give the real renderer the local fixture bytes without using a GitHub release.
type fixtureAssets struct{ tag, directory string }

func (a fixtureAssets) RoundTrip(req *http.Request) (*http.Response, error) {
	u := req.URL
	name := path.Base(u.Path)
	if req.Method != http.MethodGet || u.Scheme != "https" || u.Host != "github.com" ||
		u.Path != "/birdayz/kaf/releases/download/"+a.tag+"/"+name || u.RawQuery != "" {
		return nil, fmt.Errorf("unexpected fixture asset URL: %s %s", req.Method, u)
	}
	f, err := os.Open(filepath.Join(a.directory, name))
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Body: f, Request: req}, nil
}

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: test-krew-render TEMPLATE TAG DIST")
		os.Exit(2)
	}
	template, tag, dist := os.Args[1], os.Args[2], os.Args[3]
	http.DefaultTransport = fixtureAssets{tag, dist}
	name, manifest, err := source.ProcessTemplate(template, struct{ TagName string }{tag})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if name != "kaf" {
		fmt.Fprintf(os.Stderr, "expected rendered plugin kaf, got %q\n", name)
		os.Exit(1)
	}
	if _, err := os.Stdout.Write(manifest); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
