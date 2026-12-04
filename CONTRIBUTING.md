<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->

# How to contribute

If you would like to contribute code to this project, fork the repository and send a pull request.

## Prerequisite

If you have not installed Go, install it according to the [installation instructions](https://go.dev/doc/install).

This project requires **Go 1.25 or higher** (see `go.mod`).

### Clone and download dependencies

```bash
$ git clone git@github.com:[your-github-id]/pulsar-client-go.git
$ cd pulsar-client-go
$ go mod download
```

If some modules cannot be downloaded directly when running `go mod download`, configure a Go module proxy such as [GOPROXY.io](https://goproxy.io/).

## Fork

Before contributing, you need to fork [pulsar-client-go](https://github.com/apache/pulsar-client-go) to your GitHub account.

## Contribution flow

```bash
$ git remote add apache git@github.com:apache/pulsar-client-go.git
# sync with remote master
$ git checkout master
$ git fetch apache
$ git rebase apache/master
$ git push origin master
# create PR branch
$ git checkout -b your_branch
# do your work, and then
$ git add [your change files]
$ git commit -sm "xxx"
$ git push origin your_branch
```

## Code style

The coding style suggested by the Go community is used in Apache `pulsar-client-go`. For details, refer to [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments).
Follow the style to make your pull request easy to review, maintain, and develop. You can run `make lint` to check formatting and lint rules locally.

## Create new files

The project is licensed under the Apache License 2.0. When creating new source files,
include the Apache 2.0 license header at the top of each file (checked in CI via [licenserc.toml](licenserc.toml)).

## Update dependencies

Apache `pulsar-client-go` uses [Go modules](https://go.dev/ref/mod) to manage dependencies. To add or update a dependency, use `go get` and `go mod tidy` (or `go mod edit`).