#!/bin/bash

set -e
export TEST_STREAM="estuary-test-$(shuf -zer -n6 {a..z} | tr -d '\0')"
export RESOURCE="{ \"stream\": \"${TEST_STREAM}\", \"syncMode\": \"incremental\" }"
# set ID_TYPE to string because parsing CSV files will always result in string values.
export ID_TYPE=string

# In CI, the "Authenticate with GCloud" step writes short-lived workload identity
# credentials for storage-testing@ to GOOGLE_APPLICATION_CREDENTIALS. source-gcs
# accepts their external_account type, so the test needs no service account key.
# run.sh sources this file after `||`, where bash ignores `set -e`, so failures
# here have to return on their own.
CONNECTOR_CONFIG="$(jq -c --arg bucket "${TEST_STREAM}" '{googleCredentials: tojson, bucket: $bucket}' "${GOOGLE_APPLICATION_CREDENTIALS}")" || return 1
export CONNECTOR_CONFIG

gsutil mb "gs://${TEST_STREAM}"
gsutil label ch -l "drataexclude:test-equipment" "gs://${TEST_STREAM}"

root_dir="$(git rev-parse --show-toplevel)"

# We need to exclude the json file from the test because the `id` property there is an integer, and
# this connector expects it to be a string.
for file in $(find ${root_dir}/tests/files -type f -name '*.csv*'); do
    gsutil cp ${file} gs://${TEST_STREAM}/testprefix/$(basename $file)
done

sleep_seconds=30
echo "Sleeping for ${sleep_seconds} seconds to account for filesource clock delta"
sleep $sleep_seconds
