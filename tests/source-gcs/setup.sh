#!/bin/bash

set -e
export TEST_STREAM="estuary-test-$(shuf -zer -n6 {a..z} | tr -d '\0')"
export RESOURCE="{ \"stream\": \"${TEST_STREAM}\", \"syncMode\": \"incremental\" }"
# set ID_TYPE to string because parsing CSV files will always result in string values.
export ID_TYPE=string

root_dir="$(git rev-parse --show-toplevel)"

# go/blob's GCS integration test uses this key too. Its service account can read
# every bucket in the project, including the one created below. run.sh sources
# this file after `||`, where bash ignores `set -e`, so failures here have to
# return on their own.
credentials_json="$(sops --decrypt --extract '["credentialsJson"]' "${root_dir}/go/blob/testdata/gcs.yaml")" || return 1
CONNECTOR_CONFIG="$(printf '%s' "${credentials_json}" | jq -c --arg bucket "${TEST_STREAM}" '{googleCredentials: tojson, bucket: $bucket}')" || return 1
export CONNECTOR_CONFIG

gsutil mb "gs://${TEST_STREAM}"
gsutil label ch -l "drataexclude:test-equipment" "gs://${TEST_STREAM}"

# We need to exclude the json file from the test because the `id` property there is an integer, and
# this connector expects it to be a string.
for file in $(find ${root_dir}/tests/files -type f -name '*.csv*'); do
    gsutil cp ${file} gs://${TEST_STREAM}/testprefix/$(basename $file)
done

sleep_seconds=30
echo "Sleeping for ${sleep_seconds} seconds to account for filesource clock delta"
sleep $sleep_seconds
