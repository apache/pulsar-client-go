// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package admin

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/pulsar-client-go/pulsaradmin/pkg/admin/config"
)

const (
	downloadOldContent = "the old and longer content"
	downloadPackageURL = "function://public/default/f@v1"
)

var downloadCalls = []struct {
	name  string
	path  string
	query string
	call  func(Client, string) error
}{
	{"DownloadFunction", "/admin/v3/functions/download", "path=a%2Fb", func(c Client, dest string) error {
		return c.Functions().DownloadFunction("a/b", dest)
	}},
	{"DownloadFunctionWithContext", "/admin/v3/functions/download", "path=a%2Fb", func(c Client, dest string) error {
		return c.Functions().DownloadFunctionWithContext(context.Background(), "a/b", dest)
	}},
	{"DownloadFunctionByNs", "/admin/v3/functions/public/default/f/download", "", func(c Client, dest string) error {
		return c.Functions().DownloadFunctionByNs(dest, "public", "default", "f")
	}},
	{"DownloadFunctionByNsWithContext", "/admin/v3/functions/public/default/f/download", "",
		func(c Client, dest string) error {
			return c.Functions().DownloadFunctionByNsWithContext(context.Background(), dest, "public", "default", "f")
		}},
	{"PackagesDownload", "/admin/v3/packages/function/public/default/f/v1", "", func(c Client, dest string) error {
		return c.Packages().Download(downloadPackageURL, dest)
	}},
	{"PackagesDownloadWithContext", "/admin/v3/packages/function/public/default/f/v1", "",
		func(c Client, dest string) error {
			return c.Packages().DownloadWithContext(context.Background(), downloadPackageURL, dest)
		}},
}

func newDownloadClient(t *testing.T, handler http.HandlerFunc) (Client, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := New(&config.Config{WebServiceURL: server.URL, PulsarAPIVersion: config.V3})
	require.NoError(t, err)
	return client, server
}

// breakConnection promises more data than it sends and then drops the connection.
func breakConnection(sent string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = io.WriteString(w, sent)
		_ = http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler)
	}
}

func TestDownloadFailedRequestKeepsFile(t *testing.T) {
	status := func(code int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
	}
	failures := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"401", status(http.StatusUnauthorized)},
		{"404", status(http.StatusNotFound)},
		{"500", status(http.StatusInternalServerError)},
		{"connection breaks before any data", breakConnection("")},
		{"server not reachable", nil},
	}
	for _, d := range downloadCalls {
		for _, failure := range failures {
			t.Run(d.name+"/"+failure.name, func(t *testing.T) {
				client, server := newDownloadClient(t, failure.handler)
				if failure.handler == nil {
					server.Close()
				}
				dir := t.TempDir()
				existing := filepath.Join(dir, "existing")
				require.NoError(t, os.WriteFile(existing, []byte(downloadOldContent), 0600))

				assert.Error(t, d.call(client, existing))
				content, err := os.ReadFile(existing)
				require.NoError(t, err)
				assert.Equal(t, downloadOldContent, string(content))

				missing := filepath.Join(dir, "missing")
				assert.Error(t, d.call(client, missing))
				assert.NoFileExists(t, missing)
			})
		}
	}
}

func TestDownloadSuccess(t *testing.T) {
	for _, d := range downloadCalls {
		for _, body := range []string{"new", ""} {
			t.Run(d.name+"/body="+body, func(t *testing.T) {
				client, _ := newDownloadClient(t, func(w http.ResponseWriter, r *http.Request) {
					assert.Equal(t, d.path, r.URL.Path)
					assert.Equal(t, d.query, r.URL.RawQuery)
					_, err := io.WriteString(w, body)
					assert.NoError(t, err)
				})
				dir := t.TempDir()
				existing := filepath.Join(dir, "existing")
				target := filepath.Join(dir, "target")
				link := filepath.Join(dir, "link")
				for _, name := range []string{existing, target} {
					require.NoError(t, os.WriteFile(name, []byte(downloadOldContent), 0600))
				}
				require.NoError(t, os.Symlink(target, link))

				for _, dest := range []string{filepath.Join(dir, "missing"), existing, link} {
					require.NoError(t, d.call(client, dest))
					content, err := os.ReadFile(dest)
					require.NoError(t, err)
					assert.Equal(t, body, string(content))
				}

				// the file is overwritten in place, so links and permissions stay
				info, err := os.Lstat(link)
				require.NoError(t, err)
				assert.NotZero(t, info.Mode()&os.ModeSymlink)
				info, err = os.Stat(existing)
				require.NoError(t, err)
				assert.Equal(t, os.FileMode(0600), info.Mode().Perm())
			})
		}
	}
}

func TestDownloadConnectionBreaksHalfway(t *testing.T) {
	for _, d := range downloadCalls {
		t.Run(d.name, func(t *testing.T) {
			client, _ := newDownloadClient(t, breakConnection("part"))
			assert.ErrorIs(t, d.call(client, filepath.Join(t.TempDir(), "file")), io.ErrUnexpectedEOF)
		})
	}
}

func TestDownloadReturnsCreateError(t *testing.T) {
	for _, d := range downloadCalls {
		for _, body := range []string{"new", ""} {
			t.Run(d.name+"/body="+body, func(t *testing.T) {
				client, _ := newDownloadClient(t, func(w http.ResponseWriter, _ *http.Request) {
					_, _ = io.WriteString(w, body)
				})
				// a folder can't be opened for writing
				var pathErr *os.PathError
				assert.ErrorAs(t, d.call(client, t.TempDir()), &pathErr)
			})
		}
	}
}

func TestDownloadMissingParentFolder(t *testing.T) {
	client, _ := newDownloadClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "new")
	})
	dest := filepath.Join(t.TempDir(), "parent", "file")
	assert.ErrorIs(t, client.Functions().DownloadFunction("a/b", dest), os.ErrNotExist)
	assert.ErrorIs(t, client.Functions().DownloadFunctionByNs(dest, "public", "default", "f"), os.ErrNotExist)

	// only package downloads create the parent folder
	require.NoError(t, client.Packages().Download(downloadPackageURL, dest))
	assert.FileExists(t, dest)
}
