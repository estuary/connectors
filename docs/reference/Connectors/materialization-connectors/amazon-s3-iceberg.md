---
description: This connector materializes delta updates of Estuary collections into Apache Iceberg tables using Amazon S3 for object storage and AWS Glue as the Iceberg catalog.
---

import ReactPlayer from "react-player";

# Apache Iceberg Tables in Amazon S3  (delta updates)

This connector materializes [delta updates](/concepts/materialization/#delta-updates) of
Estuary collections into Apache Iceberg tables using Amazon S3 for object storage and [AWS
Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-format-iceberg.html) as
the Iceberg catalog.

The delta updates are batched within Estuary, converted to parquet files, and then append to Iceberg
tables at a time interval that you set.

<ReactPlayer controls url="https://www.youtube.com/watch?v=s0kGGp17pBg" />

## Features

This connector supports the following features:

| Feature | Availability | Notes |
| --- | --- | --- |
| Delta updates | ✅ | For merge updates, see the [Iceberg merge connector](./apache-iceberg/apache-iceberg.md) |
| REST or Glue catalogs | ✅ |  |
| IAM authentication | ✅ | AWS IAM authentication option |
| [Private networking](/private-byoc/privatelink) | ✅<br/>Only available for [private/BYOC](/private-byoc) deployments | Supports AWS PrivateLink |
| [Terraform configuration](/guides/terraform) | ✅ | Manage Iceberg connector tasks with Terraform |
| Format v3 | ✅ | Supports Iceberg format v3 features such as nanosecond timestamps and variant columns |

## Prerequisites

To use this connector, you'll need:

* An S3 bucket to write files to. See [this
  guide](https://docs.aws.amazon.com/AmazonS3/latest/userguide/create-bucket-overview.html) for
  instructions on setting up a new S3 bucket.

- An AWS root, IAM user or role with [read and write
  access](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_examples_s3_rw-bucket.html)
  to the S3 bucket. `s3:DeleteObject` is not required: the connector verifies
  access by writing and reading a `.estuary-prerequisites-check` object under
  the configured prefix, which it overwrites on each check.

  When authenticating as user, you'll need the **access key** and **secret access key**. See the
  [AWS blog](https://aws.amazon.com/blogs/security/wheres-my-secret-access-key/) for help finding
  these credentials. When authenticating using a role, you'll need the **region** and the **role
  arn**. Follow the steps in the [AWS IAM guide](/guides/iam-auth/aws.md) to setup the role.

If using the **AWS Glue Catalog**:

- The AWS root or IAM user must have access to AWS Glue. See [this
  guide](https://docs.aws.amazon.com/glue/latest/dg/set-up-iam.html) for
  instructions on setting up IAM permissions for a user to access AWS Glue.

If using the **REST Catalog**:

- The URI for connecting to the catalog.
- The name of the warehouse to connect to.
- Credentials for connecting to the catalog.

## Configuration

Use the below properties to configure the materialization, which will direct one or more of your
Estuary collections to your tables.

### Properties

#### Endpoint

| Property                          | Title                 | Description                                                                                                                                         | Type   | Required/Default |
| --------------------------------- | --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ---------------- |
| **`/credentials/auth_type`**      | Auth Type             | Method to use for authentication. Must be set to either `AWSAccessKey` or `AWSIAM`.                                                                 | string | AWSAccessKey     |
| `/credentials/awsAccessKeyId`     | AWS Access Key ID     | Access Key ID for accessing AWS services. Required when using the `AWSAccessKey` auth type.                                                         | string |                  |
| `/credentials/awsSecretAccessKey` | AWS Secret Access Key | Secret Access Key for accessing AWS services. Required when using the `AWSAccessKey` auth type.                                                     | string |                  |
| `/credentials/aws_role_arn`       | AWS Role ARN          | Role to assume for accessing AWS services. Required when using the `AWSIAM` auth type.                                                              | string |                  |
| `/credentials/aws_region`         | AWS Region            | AWS Region of your resource. Required when using the `AWSIAM` auth type.                                                                            | string |                  |
| **`/bucket`**                     | Bucket                | The S3 bucket to write data files to.                                                                                                               | string | Required         |
| `/prefix`                         | Prefix                | Optional prefix that will be used to store objects.                                                                                                 | string |                  |
| **`/region`**                     | Region                | AWS Region.                                                                                                                                         | string | Required         |
| **`/namespace`**                  | Namespace             | Namespace for bound collection tables (unless overridden within the binding resource configuration).                                                | string | Required         |
| `/upload_interval`                | Upload Interval       | Frequency at which files will be uploaded. Must be a valid ISO8601 duration string no greater than 4 hours.                                         | string | PT5M             |
| `/advanced/nanosecond_timestamps` | Nanosecond Timestamps | Use nanosecond precision (Iceberg format v3) for date-time columns instead of microsecond precision (format v2).                                    | bool   | false            |
| `/advanced/variant_columns`       | Variant Columns       | Use the Iceberg variant column type (format v3) for object/array/multi-type fields and the root document instead of JSON strings.                   | bool   | false            |
| **`/catalog/catalog_type`**       | Catalog Type          | Either "Iceberg REST Server" or "AWS Glue".                                                                                                         | string | Required         |
| `/catalog/glue_id`                | Glue Catalog ID       | Glue Catalog ID to use. If not specified, defaults to the account ID of the configured credentials. This enables cross-account Glue catalog access. | string |                  |
| **`/catalog/uri`**                | URI                   | URI identifying the REST catalog, in the format of 'https://yourserver.com/catalog'.                                                                | string | Required         |
| `/catalog/credential`             | Credential            | Credential for connecting to the REST catalog.                                                                                                      | string |                  |
| `/catalog/token`                  | Token                 | Token for connecting to the TEST catalog.                                                                                                           | string |                  |
| **`/catalog/warehouse`**          | Warehouse             | Warehouse to connect to in the REST catalog.                                                                                                        | string | Required         |

#### Bindings

| Property         | Title                 | Description                                                                                                   | Type   | Required/Default |
|------------------|-----------------------|---------------------------------------------------------------------------------------------------------------|--------|------------------|
| **`/table`**     | Table                 | Name of the database table.                                                                                   | string | Required         |
| `/namespace`     | Alternative Namespace | Alternative namespace for this table (optional).                                                              | string |                  |
| `/delta_updates` | Delta Updates         | Should updates to this table be done via delta updates. Currently this connector only supports delta updates. | bool   | true             |

### Sample

```yaml
materializations:
  ${PREFIX}/${mat_name}:
    endpoint:
      connector:
        image: "ghcr.io/estuary/materialize-s3-iceberg:v2"
        config:
          credentials:
            auth_type: AWSAccessKey
            awsAccessKeyId: <access_key_id>
            awsSecretAccessKey: <secret_access_key>
          bucket: bucket
          region: us-east-2
          namespace: namespace
          upload_interval: PT5M
    bindings:
      - resource:
          table: ${COLLECTION_NAME}
          delta_updates: true
        source: ${PREFIX}/${COLLECTION_NAME}
```

## Iceberg Column Types

Estuary collection fields are written to Iceberg table columns based on the data type of the field.
Iceberg [V2 primitive type](https://iceberg.apache.org/spec/#primitive-types) columns are created
for these Estuary collection fields:

| Collection Field Data Type                  | Iceberg Column Type                          |
|---------------------------------------------|----------------------------------------------|
| **array**                                   | **string**                                   |
| **object**                                  | **string**                                   |
| **boolean**                                 | **boolean**                                  |
| **integer**                                 | **long**                                     |
| **number**                                  | **double**                                   |
| **string** with `{contentEncoding: base64}` | **binary**                                   |
| **string** with `{format: date-time}`       | **timestamptz** (with microsecond precision) |
| **string** with `{format: date}`            | **date**                                     |
| **string** with `{format: integer}`         | **long**, **decimal(38, 0)**, or **string**  |
| **string** with `{format: number}`          | **double**                                   |
| **string** (all others)                     | **string**                                   |

Estuary collection fields with `{type: string, format: time}` and `{type: string, format: uuid}` are
materialized as **string** columns rather than **time** and **uuid** columns for compatibility with
Apache Spark. **[Nested types](https://iceberg.apache.org/spec/#nested-types)** are not currently
supported.

A `{format: integer}` string field is sized by its range of values. It is materialized as **long**
when that range fits in a 64-bit integer, as **decimal(38, 0)** when it fits in 38 digits, and as
**string** beyond that. Iceberg can't promote a **long** column to either wider type, so when a
field's range outgrows its existing column, backfill the binding to re-create the table with the
wider column.

A `{format: integer}` or `{format: number}` string field that already has a **string** column keeps
it, and its numbers are written as strings. Backfill the binding to re-create the table with a
numeric column.

With the advanced option `nanosecond_timestamps` enabled, fields with `{format: date-time}` are
instead materialized as **timestamptz_ns** columns with nanosecond precision, and tables are created
using [Iceberg format v3](https://iceberg.apache.org/spec/#version-3-extended-types-and-capabilities).
Make sure your query engine supports format v3 tables before enabling this option.

Toggling the option in either direction on an existing materialization applies to data going
forward: Iceberg has no in-place conversion between the two timestamp encodings, so each timestamp
column is re-created under the new type, and existing rows read as **null** for those columns.
Enabling the option on an existing format v2 table also upgrades the table to format v3 in place.
Prior values remain
readable in the table's earlier snapshots via time travel. To repopulate history under the new
type, trigger a backfill of the binding, which re-materializes the table from the Flow collection.

With the advanced option `variant_columns` enabled, fields that would otherwise be materialized as
JSON strings — objects, arrays, multi-type fields, and the root document — are instead materialized
as **[variant](https://iceberg.apache.org/spec/#semi-structured-types)** columns, and tables are
created using [Iceberg format v3](https://iceberg.apache.org/spec/#version-3-extended-types-and-capabilities).
Variant preserves the semi-structured shape of the data natively, so query engines can extract
nested paths without parsing JSON text. Collection key fields keep their string mapping, and the
per-field `castToString` option still forces a JSON string column. String-encoded numbers — a
field typed as both `string` and `integer` or `number` with a matching `format` annotation — also
keep their numeric column, since their values are already pinned to a single type.

Within a variant column, a string is stored using the type implied by its format annotation,
matching how the same value is typed as a column of its own: `{format: date-time}` becomes a
variant timestamp (nanosecond precision when `nanosecond_timestamps` is also enabled),
`{format: date}` a variant date, and a base64-encoded string variant binary. Formats with no
variant equivalent — `uuid`, `time`, and `duration` — are stored as strings, as they are in a
column of their own, and a value that fails to parse as its annotated type is stored as a string.
Only top-level fields carry format annotations, so values nested inside an object, an array, or the
root document are stored as strings.

Make sure your query engine supports reading format v3 variant columns (for example Spark 4.0,
Snowflake, or DuckDB 1.5.3 and later) before enabling this option.

## Table Maintenance

To ensure optimal query performance, you should conduct [regular
maintenance](https://iceberg.apache.org/docs/latest/maintenance/) for your materialized tables since
the connector will not perform this maintenance automatically (support for automatic table
maintenance is planned).

If you're using the AWS Glue catalog, you can enable automatic data file compaction by following
[this guide](https://docs.aws.amazon.com/lake-formation/latest/dg/data-compaction.html).

### Expire old snapshots

Each upload adds a snapshot to every table that received data. With the default upload interval of
5 minutes, a busy table gains about 300 snapshots a day. Iceberg keeps every snapshot in the table's
metadata file until something expires it, so without expiry that file grows without limit. A large
metadata file slows down every commit, and it can make the connector run out of memory.

We strongly recommend that you expire old snapshots on every table the connector writes to. An
expired snapshot can no longer be used for time travel, so choose a retention period that covers
the history you need to query.

- **AWS Glue:** Enable the [snapshot retention
  optimizer](https://docs.aws.amazon.com/glue/latest/dg/snapshot-retention-management.html) on each
  table. It is off by default. With its default settings, Glue keeps snapshots for 5 days and always
  keeps at least 1. See [Enabling snapshot retention
  optimizer](https://docs.aws.amazon.com/glue/latest/dg/enable-snapshot-retention.html) for the
  steps and the IAM role it needs.
- **REST catalogs:** Check whether your catalog expires snapshots for you. Snowflake Open Catalog
  and Apache Polaris do not, so run Iceberg's
  [`expire_snapshots`](https://iceberg.apache.org/docs/latest/spark-procedures/#expire_snapshots)
  procedure on a schedule.

Every backfill drops and recreates the table. The connector removes only the catalog entry, so the
dropped table's files stay in your bucket. To delete them, run Iceberg's
[`remove_orphan_files`](https://iceberg.apache.org/docs/latest/spark-procedures/#remove_orphan_files) on the new table with `older_than` set to the time of the backfill.

## At-Least-Once Semantics

In rare cases, it may be possible for documents from a source collection to be appended to a target
table more than once. Users of materialized tables should take this possibility into consideration
when querying these tables.