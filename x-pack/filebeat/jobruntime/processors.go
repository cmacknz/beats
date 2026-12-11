// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License;
// you may not use this file except in compliance with the Elastic License.

package jobruntime

// Processors register themselves when their package is imported. A Beat
// gets them from libbeat/cmd/instance/imports_common.go and the x-pack
// include lists; the job runtime has no Beat, so it imports the same set.
// In a real implementation this list belongs in one shared package that
// both import, so they cannot drift.
import (
	_ "github.com/elastic/beats/v7/libbeat/processors/actions"
	_ "github.com/elastic/beats/v7/libbeat/processors/add_cloud_metadata"
	_ "github.com/elastic/beats/v7/libbeat/processors/add_data_stream"
	_ "github.com/elastic/beats/v7/libbeat/processors/add_formatted_index"
	_ "github.com/elastic/beats/v7/libbeat/processors/add_host_metadata"
	_ "github.com/elastic/beats/v7/libbeat/processors/add_id"
	_ "github.com/elastic/beats/v7/libbeat/processors/add_locale"
	_ "github.com/elastic/beats/v7/libbeat/processors/add_observer_metadata"
	_ "github.com/elastic/beats/v7/libbeat/processors/add_process_metadata"
	_ "github.com/elastic/beats/v7/libbeat/processors/communityid"
	_ "github.com/elastic/beats/v7/libbeat/processors/convert"
	_ "github.com/elastic/beats/v7/libbeat/processors/decode_duration"
	_ "github.com/elastic/beats/v7/libbeat/processors/decode_xml"
	_ "github.com/elastic/beats/v7/libbeat/processors/decode_xml_wineventlog"
	_ "github.com/elastic/beats/v7/libbeat/processors/dissect"
	_ "github.com/elastic/beats/v7/libbeat/processors/dns"
	_ "github.com/elastic/beats/v7/libbeat/processors/extract_array"
	_ "github.com/elastic/beats/v7/libbeat/processors/fingerprint"
	_ "github.com/elastic/beats/v7/libbeat/processors/move_fields"
	_ "github.com/elastic/beats/v7/libbeat/processors/now"
	_ "github.com/elastic/beats/v7/libbeat/processors/ratelimit"
	_ "github.com/elastic/beats/v7/libbeat/processors/registered_domain"
	_ "github.com/elastic/beats/v7/libbeat/processors/script"
	_ "github.com/elastic/beats/v7/libbeat/processors/syslog"
	_ "github.com/elastic/beats/v7/libbeat/processors/translate_ldap_attribute"
	_ "github.com/elastic/beats/v7/libbeat/processors/translate_sid"
	_ "github.com/elastic/beats/v7/libbeat/processors/urldecode"
	_ "github.com/elastic/beats/v7/x-pack/filebeat/processors/aws_vpcflow"
	_ "github.com/elastic/beats/v7/x-pack/filebeat/processors/decode_cef"
)
