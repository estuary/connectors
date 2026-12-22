---
description: Materialize Estuary collections into Kafka topics as Avro or JSON messages. Supports schema registries, different SASL mechanisms, and TLS encryption.
---

# Apache Kafka

This connector materializes Estuary collections into Apache Kafka topics.

Messages with this connector are currently delivered using an at-least-once non-transactional mode of operation rather than exactly-once. [Let us know](mailto:support@estuary.dev) if your use case requires transaction support.

If you want to integrate with a Kafka consumer without managing your own broker and registry, see the [Dekaf](./Dekaf/dekaf.md) connector instead.

## Features

This connector supports the following features:

| Feature | Availability | Notes |
| --- | --- | --- |
| [Configurable message format](#supported-message-formats) | ✅ | Supports Avro and JSON |
| [Multiple authentication protocols](#authentication-and-connection-security) | ✅ | Supports SASL/SCRAM-SHA-256, SASL/SCRAM-SHA-512, and SASL/PLAIN |
| [Terraform configuration](/guides/terraform) | ✅ | Manage Kafka connector tasks with Terraform |

## Supported message formats

This connectors supports materializing Kafka messages encoded in Avro or JSON
format.

For Avro messages, the connector must be configured to use a [schema
registry](https://docs.confluent.io/platform/current/schema-registry/index.html).
With `avro_logical_types` enabled, which is the default for new
materializations, registered schemas include Avro logical types, so a field
with `format: date-time`, including the `flow_published_at` metadata field, is a
`long` with `logicalType: timestamp-micros`. Materializations created before
this option existed do not have it enabled and register these fields as plain
`string` values. A specification written by hand that omits the field, or sets
it to `false`, also keeps the `string` encoding, for example to match topics
written by an older materialization. Enabling it on an existing materialization
changes the type of those fields in its topics, which may break consumers that
expect a string.

### Avro record names

Each binding's Avro schemas have a record name, which consumers that use
generated classes, such as Java `SpecificRecord` readers, look up by its full
name. Set a binding's `avro_record_name` to the full name your consumers
expect, such as `com.acme.orders.Order`. The key schema is then named
`com.acme.orders.OrderKey`, and the record holding its key fields is
`com.acme.orders.OrderKeyParts`. Nested records share the namespace and extend
the record's name, such as `com.acme.orders.Order_address`. A name must not be
an Avro type name such as `string` unless it has a namespace.

Set `avro_record_name` to `root` to use the names of materializations created
before January 1, 2027: `root` for records and `root.Key` for keys.

When `avro_record_name` is empty, the name depends on when the materialization
was created:

- A materialization created on or after January 1, 2027 names its records
  after the collection. The last part of the collection name becomes the record
  name, and the parts before it become the namespace under `dev.estuary`. For
  a collection `acmeCo/prod/orders`, the record is
  `dev.estuary.acmeco.prod.orders`.
  - Namespace parts are lowercased and keep only letters and digits, so
    `acme-co/prod_eu/orders` becomes `dev.estuary.acmeco.prodeu.orders`.
  - In the record name, characters that Avro names don't allow become `_`.
  - A part that starts with a digit gets a leading `_`, so
    `acmeCo/2024.orders` becomes `dev.estuary.acmeco._2024_orders`.
- An older materialization keeps the name `root` for its records, and `root.Key`
  for its key, so its consumers are unaffected.

A name built from the collection changes when the binding reads from a
different collection, and when the materialization is deleted and created again
after that date. Set `avro_record_name` to keep the name fixed.

A binding can fail to publish with an error that two records share a name. That
happens when two nested fields map to the same name, such as a field `a_b` next
to a field `a` that holds `b`. Deselect one of those fields to resolve it.

Changing the record name of a live binding registers a new schema. The topic
then holds messages under both the old and new names, so a consumer that reads
the topic from the beginning into generated classes may fail on the older
messages.

### Schema registry subjects

The `subject_name_strategy` setting decides how the connector names the
schema registry subjects of each topic's key and value schemas. Set it under
`schema_registry` for every binding, or on a binding to override that.

- `Unique`, the default, registers each distinct schema under a new subject
  named for the topic and a hash of the schema, such as
  `orders-0123456789abcdef`. Consumers find each message's schema by the
  schema ID that the message carries.
- `TopicNameStrategy` registers schemas under `<topic>-key` and
  `<topic>-value`, the subjects that Confluent's `TopicNameStrategy` expects. A
  schema change becomes a new version of those subjects, so broker-side schema
  ID validation and per-subject compatibility rules work with these topics.

Under `TopicNameStrategy`, the connector builds each new version from the
subject's latest version:

- A field added to the binding is optional, with a default of `null`.
- A field whose type widens keeps its old type alongside the new one. For
  example, a `long` field that starts receiving other values becomes a union of
  `long` and a record holding the value as a JSON string. A date-time field that
  loses its format becomes a union of `timestamp-micros` and `string`.
  A `double` field that starts receiving strings becomes a union of `double`
  and that JSON record, so a string that reads as a number, such as `"007"` or
  `"1E10"`, is still written as a `double`. Such a string loses any digits
  beyond a `double`'s precision. A `long` field that starts receiving
  fractional numbers becomes a `double`, which reads the old `long` values.
  Under a union of `double` and the JSON record, the strings `"nan"`, `"inf"`
  and `"infinity"` are written as NaN and infinity, and `"1e400"` as infinity.
  Likewise, a `string` field that starts
  receiving other values becomes a union of `string` and that JSON record, and
  a number is then written as a `string`, so `5` and `"5"` read back the same.
- A field that is deselected is removed.
- An optional field is a union that starts with `null`, and defaults to `null`.
- A record whose name changes, for example because `avro_record_name` changed,
  keeps its old name as an alias. Avro can't alias a name without a namespace
  from a record with one, so renaming away from `root` fails the compatibility
  check until you relax it. When a name without a namespace changes to one
  with a namespace, each old nested record that the new version keeps moves
  into that namespace. The registry still accepts this, because it matches
  records by their short name.

These versions pass the registry's default `BACKWARD` compatibility check,
except in two cases: a rename away from `root`, and a field of objects that
switches between having declared properties and having none.
`FORWARD` and `FULL` compatibility reject a widened type. When the registry
rejects a version, the task fails with the registry's error. Relax the
subject's compatibility level, and the task registers the version when it next
restarts.

Set `TopicNameStrategy` when you add a binding, rather than switching a live
one. Each message key starts with the ID of its key schema, and switching
registers the key schema anew. The registry gives it the ID it had unless its
normalized form differs from the one registered before. If the ID changes, every
key changes, so messages for one document can land in a new partition, and
a compacted topic keeps the copies stored under the old keys.

A binding that starts using `TopicNameStrategy` fails to publish if its
subjects already exist, so that it doesn't add versions to subjects another
producer owns. Contact Estuary support if the binding should register into
existing subjects. The check reads only the last published spec, so a binding
that switches to `Unique` or to JSON messages and later back to
`TopicNameStrategy` also fails, even though it registered those subjects itself.

JSON messages may be materialized without a schema registry.

## Prerequisites

- A Kafka cluster with:
  - [bootstrap.servers](https://kafka.apache.org/documentation/#producerconfigs_bootstrap.servers)
    configured so that clients may connect via the desired host and port
  - An authentication mechanism of choice set up
  - Connection security enabled with TLS
- If using Avro message format with schema registry:
  - The endpoint to use for connecting to the schema registry
  - Username for authentication
  - Password for authentication

:::tip
If you are using the Confluent Cloud Schema Registry, your schema registry
username and password will be the **key** and **secret** from your schema
registry API key. See the [Confluent Cloud Schema Registry
Documentation](https://docs.confluent.io/cloud/current/get-started/schema-registry.html#create-an-api-key-for-ccloud-sr)
for help setting up a schema registry API key.
:::

### Authentication and connection security

A wide [variety of authentication
methods](https://kafka.apache.org/documentation/#security_overview) are
available for Kafka clusters. Estuary supports SASL/SCRAM-SHA-256,
SASL/SCRAM-SHA-512, and SASL/PLAIN. When authentication details are not
provided, the client connection will attempt to use PLAINTEXT (insecure)
protocol.

If you don't already have authentication enabled on your cluster, Estuary
recommends either of the listed
[SASL/SCRAM](https://kafka.apache.org/documentation/#security_sasl_scram)
methods. With SCRAM, you set up a username and password, making it analogous to
the traditional authentication mechanisms you use in other applications.

:::tip
If you are connecting to Kafka hosted on Confluent Cloud, select the **PLAIN**
SASL mechanism.
:::

For connection security, Estuary recommends that you enable TLS encryption for
your SASL mechanism of choice, as well as all other components of your cluster.
Note that because TLS replaced now-deprecated SSL encryption, Kafka still uses
the acronym "SSL" to refer to TLS encryption. See [Confluent's
documentation](https://docs.confluent.io/platform/current/kafka/authentication_ssl.html)
for details.

:::info Beta
TLS encryption is currently the only supported connection security mechanism for
this connector. Other connection security methods may be enabled in the future.
:::

## Configuration

Use the below properties to configure the Apache Kafka materialization, which
will direct one or more of your Estuary collections to your desired topics.

Note that, by default, all top-level fields are recommended for materialization. You can also de-select unnecessary top-level fields or include additional nested fields in the "Field Selection" section of the resource configuration.

### Properties

#### Endpoint

| Property                        | Title                    | Description                                                                                                                                        | Type    | Required/Default        |
|---------------------------------|--------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------|---------|-------------------------|
| **`/bootstrap_servers`**        | Bootstrap servers        | The initial servers in the Kafka cluster to connect to, separated by commas.                                                                       | string  | Required                |
| **`/message_format`**           | Message Format           | Format for materialized messages. Avro format requires a schema registry configuration. Messages in JSON format do not use a schema registry.      | string  | Required                |
| **`/topic_partitions`**         | Topic Partitions         | The number of partitions to create new topics with.                                                                                                | integer | 6                       |
| **`/topic_replication_factor`** | Topic Replication Factor | The replication factor to create new topics with.                                                                                                  | integer | 3                       |
| **`/credentials`**              | Credentials              | Connection details used to authenticate a client connection to Kafka via SASL.                                                                     | object  | Required                |
| `/tls`                          | TLS                      | TLS connection settings.                                                                                                                           | string  | `"system_certificates"` |
| `/credentials/auth_type`        | Authentication type      | The type of authentication to use. Currently supports `UserPassword`.                                                                              | string  |                         |
| `/credentials/mechanism`        | SASL Mechanism           | SASL mechanism describing how to exchange and authenticate client servers.                                                                         | string  |                         |
| `/credentials/username`         | Username                 | Username, if applicable for the authentication mechanism chosen.                                                                                   | string  |                         |
| `/credentials/password`         | Password                 | Password, if applicable for the authentication mechanism chosen.                                                                                   | string  |                         |
| `/schema_registry`              | Schema Registry          | Connection details for interacting with a schema registry.                                                                                         | object  |                         |
| `/schema_registry/endpoint`     | Schema Registry Endpoint | Schema registry API endpoint. For example: `https://registry-id.us-east-2.aws.confluent.cloud`.                                                      | string  |                         |
| `/schema_registry/username`     | Schema Registry Username | Schema registry username to use for authentication. If you are using Confluent Cloud, this will be the 'Key' from your schema registry API key.    | string  |                         |
| `/schema_registry/password`     | Schema Registry Password | Schema registry password to use for authentication. If you are using Confluent Cloud, this will be the 'Secret' from your schema registry API key. | string  |                         |
| `/schema_registry/subject_name_strategy` | Subject Name Strategy | How schema registry subjects are named: `Unique` or `TopicNameStrategy`. See [Schema registry subjects](#schema-registry-subjects). | string | `"Unique"` |
| `/avro_logical_types`           | Avro Logical Types       | Register Avro schemas with logical types, so that date-time fields such as `flow_published_at` are timestamps rather than strings. Treated as `false` when omitted. | boolean | `true` in the web app |

#### Bindings

| Property     | Title | Description                                | Type   | Required/Default |
|--------------|-------|--------------------------------------------|--------|------------------|
| **`/topic`** | Topic | Name of the Kafka topic to materialize to. | string | Required         |
| `/avro_record_name` | Avro Record Name | Full name of the Avro record for this topic's messages, such as `com.acme.orders.Order`. See [Avro record names](#avro-record-names). | string |  |
| `/subject_name_strategy` | Subject Name Strategy | Overrides the endpoint's subject name strategy for this topic. See [Schema registry subjects](#schema-registry-subjects). | string |  |

### Sample

```yaml
materializations:
  ${PREFIX}/${mat_name}:
    endpoint:
      connector:
        image: ghcr.io/estuary/materialize-kafka:v1
        config:
          bootstrap_servers: server1:9092,server2:9092
          tls: system_certificates
          credentials:
            auth_type: UserPassword
            mechanism: SCRAM-SHA-512
            username: bruce.wayne
            password: definitely-not-batman
          message_format: Avro
          avro_logical_types: true
          schema_registry:
            endpoint: https://schema.registry.com
            username: schemaregistry.username
            password: schemaregistry.password
    bindings:
      - resource:
          topic: ${TOPIC_NAME}
        source: ${PREFIX}/${COLLECTION_NAME}
```

## Collection key changes

A materialization created on or after January 1, 2027 fails to publish when a
binding's collection key changes, because the key decides which partition
each message goes to. Materialize the collection to a new topic instead.
Older materializations accept the change.

## Delta updates

This connector supports [delta
updates](/concepts/materialization/#delta-updates) for materializing
documents.
