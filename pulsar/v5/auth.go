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

package pulsarv5

import "github.com/apache/pulsar-client-go/pulsar"

// Authentication is the credential provider used by a Client.
type Authentication = pulsar.Authentication

// NewAuthenticationToken authenticates with a static token.
func NewAuthenticationToken(token string) Authentication {
	return pulsar.NewAuthenticationToken(token)
}

// NewAuthenticationTokenFromFile authenticates with a token read from a file.
func NewAuthenticationTokenFromFile(path string) Authentication {
	return pulsar.NewAuthenticationTokenFromFile(path)
}

// NewAuthenticationTLS authenticates with a TLS client certificate.
func NewAuthenticationTLS(certificatePath, privateKeyPath string) Authentication {
	return pulsar.NewAuthenticationTLS(certificatePath, privateKeyPath)
}

// NewAuthenticationOAuth2 authenticates with OAuth2 using the given parameters.
func NewAuthenticationOAuth2(params map[string]string) Authentication {
	return pulsar.NewAuthenticationOAuth2(params)
}
