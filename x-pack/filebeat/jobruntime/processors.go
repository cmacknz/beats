// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

// Filebeat's own processors. The libbeat ones are imported by the shared
// runtime.
import (
	_ "github.com/elastic/beats/v7/x-pack/filebeat/processors/aws_vpcflow"
	_ "github.com/elastic/beats/v7/x-pack/filebeat/processors/decode_cef"
)
