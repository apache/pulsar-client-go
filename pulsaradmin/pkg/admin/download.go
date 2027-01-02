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
	"os"
)

// downloadFile creates or truncates its file at the first write, so a request that fails
// before any data arrives doesn't touch an existing file.
type downloadFile struct {
	name string
	file *os.File
}

func (d *downloadFile) create() (err error) {
	if d.file == nil {
		d.file, err = os.Create(d.name)
	}
	return err
}

func (d *downloadFile) Write(p []byte) (int, error) {
	if err := d.create(); err != nil {
		return 0, err
	}
	return d.file.Write(p)
}

// download stores the response body in destinationFile and overwrites the file if it exists.
func (c *pulsarClient) download(
	ctx context.Context,
	endpoint string,
	params map[string]string,
	destinationFile string,
) error {
	file := &downloadFile{name: destinationFile}
	_, err := c.Client.GetWithOptionsWithContext(ctx, endpoint, nil, params, false, file)
	if err == nil {
		// nothing was written if the download is empty, but the file should still exist
		err = file.create()
	}
	if file.file != nil {
		if closeErr := file.file.Close(); err == nil {
			err = closeErr
		}
	}
	return err
}
