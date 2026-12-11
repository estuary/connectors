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
| `/advanced/table_identifier_case` | Table Identifier Case | Casing for the namespace and table names: `lowercase`, `uppercase`, or `preserve`. See [Table and Column Name Casing](#table-and-column-name-casing). | string | lowercase        |
| `/advanced/field_name_case`       | Field Name Case       | Casing for the column names of new tables: `preserve`, `lowercase`, or `uppercase`. See [Table and Column Name Casing](#table-and-column-name-casing). | string | preserve         |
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
| **string** with `{format: integer}`         | **long**                                     |
| **string** with `{format: number}`          | **double**                                   |
| **string** (all others)                     | **string**                                   |

Estuary collection fields with `{type: string, format: time}` and `{type: string, format: uuid}` are
materialized as **string** columns rather than **time** and **uuid** columns for compatibility with
Apache Spark. **[Nested types](https://iceberg.apache.org/spec/#nested-types)** are not currently
supported.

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

## Table and Column Name Casing

By default, namespace and table names are folded to lower case, and columns are named exactly as
the fields are named in the collection. Two advanced options change this for tables the
materialization creates:

- `table_identifier_case` sets the casing of namespace and table names. It applies to the namespace
  in the endpoint configuration and to the namespace and table of every binding.
- `field_name_case` sets the casing of every column name.

Each option accepts one of these values:

| Value       | Namespace or table `MyTable` | Field `userId` |
|-------------|------------------------------|----------------|
| `lowercase` | `mytable`                    | `userid`       |
| `uppercase` | `MYTABLE`                    | `USERID`       |
| `preserve`  | `MyTable`                    | `userId`       |

Use `uppercase` for catalogs where unquoted identifiers resolve to upper case, such as Snowflake's.

Catalog support:

- The AWS Glue catalog stores namespace and table names in lower case, so it only supports the
  default `lowercase` for `table_identifier_case`. The connector rejects a configuration that sets
  any other value.
- With a REST catalog, use `uppercase` or `preserve` for `table_identifier_case` only if the catalog
  keeps the case of namespace and table names.
- `field_name_case` works with both catalog types.

### Changing `table_identifier_case`

Existing tables are never renamed or dropped. Instead, when the new casing changes the namespace or
table name of a binding, the connector creates a new table with the new name and backfills it from
the start of the collection. The binding then writes to the new table.

Details:

- A binding whose namespace and table name are the same under the new casing is not affected.
- A namespace set in the endpoint configuration is shared by the bindings that use it. If the new
  casing changes it, a new table is created and backfilled for each of those bindings.
- The connector also creates the namespace under its new name if it does not exist.
- The previous table stays in the catalog and no longer receives data. Drop it yourself if you no
  longer need it.
- If this materialization already has a table with the new name, left by an earlier setting, the
  binding writes to that table again. The table is not re-created, so backfill the binding if you
  need it rebuilt from the start of the collection.
- If a table with the new name exists and was not created by this materialization, the change is
  rejected.

The same applies when you use `preserve` and change only the case of a namespace or table name, such
as renaming the table `orders` to `Orders`.

### Changing `field_name_case`

The setting is applied when a table is created. For `lowercase` and `uppercase`, the connector
records it on the table in the `flow_field_name_case` table property. Changing the option does not
rename any existing column:

- An existing table keeps the column casing it was created with. Columns added to it later use that
  same casing, not the current setting.
- To apply the current setting to an existing table, backfill its binding. A backfill re-creates the
  table, so the new table uses the current setting.

Do not change or remove the `flow_field_name_case` property from the Iceberg table.

The connector matches columns to fields ignoring case, so it leaves a character unchanged when its
upper or lower case form would no longer match it that way. An example is the dotless `ı`.

## Table Maintenance

To ensure optimal query performance, you should conduct [regular
maintenance](https://iceberg.apache.org/docs/latest/maintenance/) for your materialized tables since
the connector will not perform this maintenance automatically (support for automatic table
maintenance is planned).

If you're using the AWS Glue catalog, you can enable automatic data file compaction by following
[this guide](https://docs.aws.amazon.com/lake-formation/latest/dg/data-compaction.html).

Every backfill drops and recreates the table. The connector removes only the catalog entry, so the
dropped table's files stay in your bucket. To delete them, run Iceberg's
[`remove_orphan_files`](https://iceberg.apache.org/docs/latest/spark-procedures/#remove_orphan_files) on the new table with `older_than` set to the time of the backfill.

## At-Least-Once Semantics

In rare cases, it may be possible for documents from a source collection to be appended to a target
table more than once. Users of materialized tables should take this possibility into consideration
when querying these tables.