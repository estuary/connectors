package boilerplate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/estuary/connectors/go/common"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	log "github.com/sirupsen/logrus"
)

// MaterializeCfg represents common configuration options for how a
// materialization operates.
type MaterializeCfg struct {
	// Locate takes a Flow resource path and outputs an equal-length string
	// slice containing translated location components that can be used to find
	// the resource in the InfoSchema. These translated components may represent
	// the name of a schema and table in a SQL endpoint, for example. It is
	// recommended that materializations do any sanitization of the resource
	// paths as part of the Validated response, so that the path of an Applied
	// resource does not need further sanitization and will match the value from
	// the InfoSchema. In this case Locate is not needed, and it mostly exists
	// as a compatibility for materializations that haven't historically
	// sanitized paths in Validate.
	Locate LocatePathFn

	// TranslateNamespace takes a configured namespace and outputs a translated
	// string that can be used to find the namespace in the InfoSchema.
	TranslateNamespace TranslateNamespaceFn

	// TranslateField takes a Flow field name and outputs a translated string
	// that can be used to find the field in the InfoSchema, with translations
	// applied in a similar way as LocatePathFn. It is relatively common for
	// some kind of translation to need to be done if the destination does not
	// support special characters vs. those supported by Flow field names, or if
	// the destination lowercases all column identifiers, for example.
	TranslateField TranslateFieldFn

	// MaxFieldLength is used to produce "forbidden" constraints on field names
	// that are too long. If maxFieldLength is 0, no constraints are enforced.
	// The length of a field name is in terms of characters, not bytes, unless
	// FieldLengthInBytes is set.
	MaxFieldLength int
	// FieldLengthInBytes measures field names against MaxFieldLength in UTF-8
	// bytes rather than characters.
	FieldLengthInBytes bool

	// CaseInsensitiveFields indicates if fields that differ only in
	// capitalization will conflict in the materialized resource. This value
	// is passed to the protocol-level case_insensitive_fields setting.
	CaseInsensitiveFields bool

	// CaseInsensitiveResources indicates if resources that differ only in
	// capitalization will conflict in the materialized system. When true,
	// resource lookups will use case-insensitive comparison.
	CaseInsensitiveResources bool

	// ConcurrentApply of Apply actions, for system that may benefit from a
	// scatter/gather strategy for changing many resources in a single Apply
	// RPC.
	ConcurrentApply bool

	// NoCreateNamespaces indicates that this materialization does not support a
	// concept of a "namespace" (commonly a "schema" for SQL databases), and so
	// namespaces should not be listed or created if missing. If false (the
	// default) namespaces will be created if they don't exist. By convention,
	// the second to the last component of the resource path is assumed to be
	// the namespace.
	NoCreateNamespaces bool

	// NoTruncateResources indicates that this materialization does not support
	// truncating materialized resources in-place, and any backfill must always
	// result in a resource deletion + re-creation.
	NoTruncateResources bool

	// NoColumnTypes indicates that PopulateInfoSchema never reports fields other
	// than keys, so existing resources can't affect how fields are mapped.
	NoColumnTypes bool

	// KeyChangeInPlace indicates that a backfill with a changed collection key
	// does not require re-creating the resource.
	KeyChangeInPlace bool

	// Serialization policy to use for all bindings of this materialization.
	SerPolicy *pf.SerPolicy

	// MultiShard indicates that this materialization supports tasks split into
	// multiple shards. If false (the default), Open refuses a shard that covers
	// less than the full key range.
	MultiShard bool

	// MaterializeOptions is a proxy for the options from boilerplate.go.
	// Eventually this should be consolidated.
	MaterializeOptions m.MaterializeOptions
}

// ElementConverter maps from a TupleElement into a runtime type instance that's
// compatible with the materialization.
type ElementConverter func(tuple.TupleElement) (any, error)

// MappedProjection adds materialization-specific type mapping information to a
// basic Flow projection, as well as other useful metadata.
type MappedProjection[MT MappedTyper] struct {
	Projection
	Comment string
	Mapped  MT
}

// MappedBinding is all of the projections for the selected fields of the
// materialization, with materialization-specific type mapping and parsed
// resource configuration.
type MappedBinding[EC EndpointConfiger, RC Resourcer[RC, EC], MT MappedTyper] struct {
	pf.MaterializationSpec_Binding
	Index        int
	Config       RC
	Keys, Values []MappedProjection[MT]
	Document     *MappedProjection[MT]

	converters []ElementConverter
}

// SelectedProjections returns all of the projections for the selected fields of
// the materialization in a single slice as a convenience method.
func (mb *MappedBinding[EC, RC, MT]) SelectedProjections() []MappedProjection[MT] {
	var out []MappedProjection[MT]
	out = append(out, mb.Keys...)
	out = append(out, mb.Values...)
	if mb.Document != nil {
		out = append(out, *mb.Document)
	}
	return out
}

func (mb *MappedBinding[EC, RC, MT]) ConvertKey(key tuple.Tuple) ([]any, error) {
	return mb.convertTuple(key, 0, make([]any, 0, len(mb.Keys)))
}

func (mb *MappedBinding[EC, RC, MT]) ConvertAll(key, values tuple.Tuple, doc json.RawMessage) ([]any, error) {
	var err error
	out := make([]any, 0, len(mb.Keys)+len(mb.Values)+1)

	if out, err = mb.convertTuple(key, 0, out); err != nil {
		return nil, err
	} else if out, err = mb.convertTuple(values, len(mb.Keys), out); err != nil {
		return nil, err
	} else if mb.Document != nil {
		if out, err = mb.convertTuple(tuple.Tuple{doc}, len(mb.Keys)+len(mb.Values), out); err != nil {
			return nil, err
		}
	}

	return out, nil
}

func (mb *MappedBinding[EC, RC, MT]) convertTuple(in tuple.Tuple, offset int, out []any) ([]any, error) {
	for idx, val := range in {
		converted := val
		if converter := mb.converters[idx+offset]; converter != nil {
			var err error
			if converted, err = converter(val); err != nil {
				return nil, fmt.Errorf("converting value for field %s of binding %s: %w", mb.Keys[idx].Field, mb.ResourcePath, err)
			}
		}
		out = append(out, converted)
	}

	return out, nil
}

// BindingUpdate is a distilled representation of the typical kinds
// of changes a destination system will care about in response to a new binding
// or change to an existing binding.
type BindingUpdate[EC EndpointConfiger, RC Resourcer[RC, EC], MT MappedTyper] struct {
	Binding             MappedBinding[EC, RC, MT]
	NewProjections      []MappedProjection[MT]
	NewlyNullableFields []ExistingField
	FieldsToMigrate     []MigrateField[MT]
	NewlyDeltaUpdates   bool
}

// MigrateField is an existing field that must be migrated to be compatible with
// an updated projection.
type MigrateField[MT MappedTyper] struct {
	From ExistingField
	To   MappedProjection[MT]
}

// EndpointConfiger represents a parsed endpoint config.
type EndpointConfiger interface {
	pb.Validator

	// DefaultNamespace is the namespace used for bindings if no explicit
	// namespace is configured for the binding. It may also contain metadata
	// tables, and needs to exist even if no binding is actually created in it.
	// This can return an empty string if namespaces do not apply to the
	// materialization.
	DefaultNamespace() string

	// FeatureFlags returns the raw string of comma-separated feature flags, and
	// the default feature flag values that should be applied.
	FeatureFlags() (raw string, defaults map[string]common.FlagDefault)
}

// Resourcer represents a parsed resource config.
type Resourcer[T any, EC EndpointConfiger] interface {
	pb.Validator

	// WithDefaults provides the parsed endpoint config so that any defaults
	// from the endpoint config can be set on the resource, for example a
	// default "schema" to use if the corresponding value is absent from the
	// resource config.
	WithDefaults(EC) T

	// Parameters provides the basic information to Validate a resource.
	Parameters() (path []string, deltaUpdates bool, err error)
}

// FieldConfiger represents a parsed field config.
type FieldConfiger interface {
	pb.Validator

	// CastToString is a common field configuration option that will cause a
	// field to be converted to a string when it is materialized.
	CastToString() bool
}

// Materializer is everything a fully-featured materialization needs to be
// capable of. This includes producing constraints for newly selected
// projections, validating changes to resource specs, converging the state of
// existing resources to resource specs, and managing the transactions
// lifecycle.
type Materializer[
	EC EndpointConfiger,
	FC FieldConfiger,
	RC Resourcer[RC, EC],
	MT MappedTyper,
] interface {
	// Config should return a MaterializeCfg with non-defaults populated as
	// needed.
	Config() MaterializeCfg

	// PopulateInfoSchema adds existing resources and fields to the initialized
	// InfoSchema.
	PopulateInfoSchema(context.Context, *InfoSchema, [][]string) error

	// CheckPrerequisites generally performs user input validation in terms of
	// making sure the configured endpoint is reachable by pinging it, verifying
	// that a configured bucket can be written to / read from, etc.
	CheckPrerequisites(context.Context) *cerrors.PrereqErr

	// NewConstraint calculates the constraint for a new projection.
	NewConstraint(p pf.Projection, deltaUpdates bool, fieldConfig FC) pm.Response_Validated_Constraint

	// MapType maps a projection and its field configuration into a
	// materialization-specific type and ElementConverter to convert it to an
	// appropriate value for the destination. ElementConverter can be `nil` if
	// no conversion is needed.
	MapType(p Projection, fieldCfg FC) (MT, ElementConverter)

	// Setup performs extra materialization-specific actions when handling an
	// Apply RPC prior to any of the standard actions for resource creation or
	// alteration. For example, creating metadata tables that are not
	// represented by a binding. It may return a string to describe the actions
	// that were taken.
	//
	// Since Apply is always ran before Open, this effectively runs the Setup
	// actions before Open as well.
	Setup(context.Context, *InfoSchema) (string, error)

	// CreateNamespace creates a namespace in the destination system, for
	// example a "schema" in a SQL database.
	CreateNamespace(context.Context, string) (string, error)

	// CreateResource creates a new resource in the endpoint. It is called only
	// if the resource does not already exist, either because it is brand new or
	// because it was previously deleted as part of backfilling a binding.
	CreateResource(context.Context, MappedBinding[EC, RC, MT]) (string, ActionApplyFn, error)

	// DeleteResource deletes a resource from the endpoint. It is used for
	// replacing a materialized resource when the `backfill` counter is
	// incremented. It will only be called if the materialized resource exists
	// in the destination system, the resource exists in the prior spec, and the
	// backfill counter of the new spec is greater than the prior spec.
	DeleteResource(ctx context.Context, path []string) (string, ActionApplyFn, error)

	// UpdateResource updates an existing resource. The
	// MaterializerBindingUpdate contains specific information about what is
	// changing for the resource. It's called for every binding on every Apply,
	// even if there are no pre-computed updates. This is to allow
	// materializations to perform additional specific actions on binding
	// changes that are not covered by the general cases.
	UpdateResource(ctx context.Context, path []string, existing ExistingResource, update BindingUpdate[EC, RC, MT]) (string, ActionApplyFn, error)

	// TruncateResource removes all existing data from an existing materialized
	// resource, while leaving the schema intact. This is called when a resource
	// is backfilled, but all existing materialized fields are still compatible
	// with the materialized collection.
	TruncateResource(ctx context.Context, path []string) (string, ActionApplyFn, error)

	// MustRecreateResource checks if a resource must be recreated (rather than truncated)
	// during a backfill operation. This is useful for connectors that need to force
	// resource recreation when certain configuration changes occur (e.g., changes to
	// primary key structure). Return true to force recreation, false to allow truncation.
	MustRecreateResource(req *pm.Request_Apply, lastBinding, newBinding *pf.MaterializationSpec_Binding) (bool, error)

	// NewTransactor builds a new transactor for handling the
	// transactions lifecycle of the materialization.
	NewTransactor(context.Context, pm.Request_Open, []MappedBinding[EC, RC, MT], *m.BindingEvents) (m.Transactor, error)

	// ListTestTasks produces a list of identifiers for test task metadata that
	// might need to be cleaned up after an integration test. For example, the
	// list of strings might be a list of materialization names that are present
	// in a checkpoints table.
	ListTestTasks(ctx context.Context) ([]string, error)

	// CleanupTestTask performs any task-level cleanup actions that should be
	// run after completing an integration test.
	CleanupTestTask(ctx context.Context, taskName string) error

	// SnapshotTestResource retrieves all rows of data contained in the
	// materialized resource.
	SnapshotTestResource(ctx context.Context, path []string) (columnNames []string, rows [][]any, _ error)

	// Close performs any cleanup actions that should be done when gracefully
	// exiting.
	Close(context.Context)
}

// Flush any batched DDL operations if the materializer supports it
// This is an optional interface that connectors can implement to batch DDL operations
type DDLFlusher interface {
	FlushDDL(context.Context) error
}

type NewMaterializerFn[EC EndpointConfiger, FC FieldConfiger, RC Resourcer[RC, EC], MT MappedTyper] func(context.Context, string, EC, map[string]bool) (Materializer[EC, FC, RC, MT], error)

// RunSpec produces a spec response from the typical inputs of documentation
// url, endpoint config schema, and resource config schema.
func RunSpec(ctx context.Context, req *pm.Request_Spec, docUrl string, endpointSchema, resourceSchema json.RawMessage) (*pm.Response_Spec, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}

	return &pm.Response_Spec{
		ConfigSchemaJson:         json.RawMessage(endpointSchema),
		ResourceConfigSchemaJson: json.RawMessage(resourceSchema),
		DocumentationUrl:         docUrl,
	}, nil
}

// RunValidate produces a Validated response for a Validate request.
func RunValidate[EC EndpointConfiger, FC FieldConfiger, RC Resourcer[RC, EC], MT MappedTyper](
	ctx context.Context,
	req *pm.Request_Validate,
	newMaterializer NewMaterializerFn[EC, FC, RC, MT],
) (*pm.Response_Validated, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}

	var cfg EC
	if err := UnmarshalStrict(req.ConfigJson, &cfg); err != nil {
		return nil, err
	}

	// Validate carries no spec for the task being validated, only the last
	// published one; a task with no last spec is brand new and has no creation
	// date yet.
	createdAt, err := specCreatedAt(req.LastMaterialization)
	if err != nil {
		return nil, err
	}
	parsedFlags := resolveFlags(cfg, createdAt)
	materializer, err := newMaterializer(ctx, req.Name.String(), cfg, parsedFlags)
	if err != nil {
		return nil, err
	}
	defer materializer.Close(ctx)

	mCfg := materializer.Config()

	prereqErrs := materializer.CheckPrerequisites(ctx)
	if prereqErrs != nil && prereqErrs.Len() != 0 {
		return nil, cerrors.NewUserError(nil, prereqErrs.Error())
	}

	paths := make([][]string, 0, len(req.Bindings))
	deltaUpdates := make([]bool, 0, len(req.Bindings))
	for _, b := range req.Bindings {
		var resCfg RC
		if err := UnmarshalStrict(b.ResourceConfigJson, &resCfg); err != nil {
			return nil, fmt.Errorf("parsing resource config: %w", err)
		}

		res := resCfg.WithDefaults(cfg)
		if path, delta, err := res.Parameters(); err != nil {
			return nil, err
		} else {
			paths = append(paths, path)
			deltaUpdates = append(deltaUpdates, delta)
		}
	}

	is := InitInfoSchema(mCfg)
	if err := materializer.PopulateInfoSchema(ctx, is, paths); err != nil {
		return nil, err
	}

	validator := NewValidator(&constrainterAdapter[EC, FC, RC, MT]{m: materializer}, is, mCfg.MaxFieldLength, mCfg.CaseInsensitiveFields, parsedFlags)
	validator.fieldLengthInBytes = mCfg.FieldLengthInBytes
	var out []*pm.Response_Validated_Binding
	for idx, b := range req.Bindings {
		path := paths[idx]
		delta := deltaUpdates[idx]
		if constraints, err := validator.ValidateBinding(path, delta, b.Backfill, *req.BindingCollection(b), b.FieldConfigJsonMap, req.LastMaterialization); err != nil {
			return nil, fmt.Errorf("validating binding: %w", err)
		} else {
			out = append(out, &pm.Response_Validated_Binding{
				CaseInsensitiveFields: materializer.Config().CaseInsensitiveFields,
				ProjectionConstraints: ValidatedConstraints(constraints),
				DeltaUpdates:          delta,
				ResourcePath:          path,
				SerPolicy:             mCfg.SerPolicy,
			})
		}
	}

	return &pm.Response_Validated{Bindings: out}, nil
}

type openOptions struct {
	featureFlagsPath []string
}

// OpenOption customizes the behavior of RunNewTransactor.
type OpenOption func(*openOptions)

// WithConfigUpdates enables recording the resolved value of cutoff-gated feature
// flags into the task's persisted endpoint config, via a configUpdate event, so
// that every task ends up carrying an explicit list of the flags its behavior
// depends on instead of one implied by its creation date. featureFlagsPath
// locates the feature flags property within the config document, e.g.
// ["advanced", "feature_flags"].
//
// The value written is the same value the connector resolves from the task's
// creation date, so this is a record rather than a decision: the configUpdate is
// published asynchronously and is only eventually consistent, but the task
// behaves identically before and after it lands. It is recomputed on each Open
// and stops being emitted once the config contains it.
func WithConfigUpdates(featureFlagsPath []string) OpenOption {
	return func(o *openOptions) {
		o.featureFlagsPath = featureFlagsPath
	}
}

// RunApply produces an Applied response for an Apply request.
func RunApply[EC EndpointConfiger, FC FieldConfiger, RC Resourcer[RC, EC], MT MappedTyper](
	ctx context.Context,
	req *pm.Request_Apply,
	newMaterializer NewMaterializerFn[EC, FC, RC, MT],
) (*pm.Response_Applied, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}

	var endpointCfg EC
	if err := UnmarshalStrict(req.Materialization.ConfigJson, &endpointCfg); err != nil {
		return nil, err
	}

	createdAt, err := specCreatedAt(req.Materialization)
	if err != nil {
		return nil, err
	}
	parsedFlags := resolveFlags(endpointCfg, createdAt)
	materializer, err := newMaterializer(ctx, req.Materialization.Name.String(), endpointCfg, parsedFlags)
	if err != nil {
		return nil, err
	}
	defer materializer.Close(ctx)

	mCfg := materializer.Config()

	paths := make([][]string, 0, len(req.Materialization.Bindings))
	for _, b := range req.Materialization.Bindings {
		paths = append(paths, b.ResourcePath)
	}

	is := InitInfoSchema(mCfg)
	if err := materializer.PopulateInfoSchema(ctx, is, paths); err != nil {
		return nil, err
	}

	var (
		// There are several categories of apply actions:
		// * Namespace creation comes first, since creation of resources may
		// require these namespaces to exist. Namespaces must actually be
		// created before the `Setup` method of the Materializer is called, for
		// example for cases like a materialization needing to create a metadata
		// table.
		// * A materialization-specific setup action may come next, e.g. the
		// previously mentioned metadata table creation.
		// * Any existing resources that require truncation have it done. This
		// isn't done concurrent with the other resource-specific actions to
		// prevent potential concurrency conflicts when operating on the same
		// resource.
		// * The more typical actions are last: Adding fields, dropping
		// nullability constraints, migration column types, etc.
		namespaceActionDesciptions   []string
		setupActionDescriptions      []string // there will only be one entry here, but a slice is used for convenience in the rest of this code
		truncationActionDescriptions []string
		truncationActions            []ActionApplyFn // may run concurrently
		resourceActionDescriptions   []string
		resourceActions              []ActionApplyFn // also may be run concurrently, but not concurrent with truncations
	)

	addResourceAction := func(desc string, a ActionApplyFn) {
		if a != nil { // Convenience for handling endpoints that return `nil` for a no-op action.
			resourceActionDescriptions = append(resourceActionDescriptions, desc)
			resourceActions = append(resourceActions, a)
		}
	}

	if !mCfg.NoCreateNamespaces {
		// Create any required namespaces before other actions, which may
		// include resource creation. Otherwise resources creation may fail due
		// to namespaces not yet existing.
		requiredNamespaces := make(map[string]struct{})
		if ns := endpointCfg.DefaultNamespace(); ns != "" {
			requiredNamespaces[ns] = struct{}{}
		}

		for _, b := range req.Materialization.Bindings {
			if p := b.ResourcePath; len(p) < 2 {
				continue
			} else {
				requiredNamespaces[(p[len(p)-2])] = struct{}{}
			}
		}

		for ns := range requiredNamespaces {
			if is.HasNamespace(ns) {
				continue
			} else if desc, err := materializer.CreateNamespace(ctx, ns); err != nil {
				return nil, err
			} else {
				namespaceActionDesciptions = append(namespaceActionDesciptions, desc)
			}
		}
	}

	if desc, err := materializer.Setup(ctx, is); err != nil {
		return nil, fmt.Errorf("running setup: %w", err)
	} else if desc != "" {
		setupActionDescriptions = append(setupActionDescriptions, desc)
	}

	updates, err := computeCommonUpdates(req.LastMaterialization, req.Materialization, is)
	if err != nil {
		return nil, err
	}

	// destructiveBindings are bindings whose existing resource is really being
	// truncated or dropped & re-created by this Apply. drainBindings are
	// bindings which retain their materialized data while their binding
	// changes: any transaction previously staged for them must be committed
	// before this Apply's actions run (see the drain below).
	destructiveBindings := make(map[int]bool)
	drainBindings := make(map[int]bool)

	for _, bindingIdx := range updates.newBindings {
		if mapped, err := buildMappedBinding(endpointCfg, materializer, *req.Materialization, bindingIdx, nil); err != nil {
			return nil, err
		} else if desc, action, err := materializer.CreateResource(ctx, *mapped); err != nil {
			return nil, fmt.Errorf("getting CreateResource action: %w", err)
		} else {
			addResourceAction(desc, action)
		}
	}

	validator := NewValidator(&constrainterAdapter[EC, FC, RC, MT]{m: materializer}, is, mCfg.MaxFieldLength, mCfg.CaseInsensitiveFields, parsedFlags)
	validator.fieldLengthInBytes = mCfg.FieldLengthInBytes
	for _, bindingIdx := range updates.backfillBindings {
		existing := is.GetResource(req.Materialization.Bindings[bindingIdx].ResourcePath)
		mapped, err := buildMappedBinding(endpointCfg, materializer, *req.Materialization, bindingIdx, existing)
		if err != nil {
			return nil, err
		}

		// Observable log for fleet-wide aggregation of backfill activity. Each
		// binding in backfillBindings is having its backfill counter incremented,
		// which triggers a backfill of that resource.
		log.WithFields(log.Fields{
			"observable":        true,
			"catalog_task_name": req.Materialization.Name.String(),
			"resource_path":     strings.Join(req.Materialization.Bindings[bindingIdx].ResourcePath, "."),
			"backfill":          req.Materialization.Bindings[bindingIdx].Backfill,
		}).Info("backfill triggered")

		// If the existing resource is compatible with the proposed binding spec
		// without incrementing the backfill counter, it only needs to be
		// truncated rather than fully dropping and re-creating the table.
		var doTruncate bool
		thisBinding := req.Materialization.Bindings[bindingIdx]
		thisCollection := req.Materialization.BindingCollection(thisBinding)
		lastBinding := FindLastBinding(thisBinding.ResourcePath, req.LastMaterialization)
		lastCollection := req.LastMaterialization.BindingCollection(lastBinding)
		if lastCollection == nil {
			return nil, fmt.Errorf("resolving last collection of binding %q", thisBinding.ResourcePath)
		}
		if _, err := validator.ValidateBinding(
			thisBinding.ResourcePath,
			thisBinding.DeltaUpdates,
			lastBinding.Backfill, // validate against the last binding's backfill counter
			*thisCollection,
			thisBinding.FieldSelection.FieldConfigJsonMap,
			req.LastMaterialization,
		); err == nil {
			// No general errors with the new binding spec, so check if any
			// selected fields are incompatible.
			doTruncate = !slices.ContainsFunc(mapped.SelectedProjections(), func(m MappedProjection[MT]) bool {
				if f := existing.GetField(m.Field); f != nil && !mustRecreateTypeChange(&m.Projection.Projection, m.Mapped, *f) {
					return true
				}
				return false
			})

			// A changed collection key requires re-creating the resource,
			// unless the endpoint doesn't enforce keys.
			if !mCfg.KeyChangeInPlace && !slices.Equal(lastCollection.Key, thisCollection.Key) {
				doTruncate = false
			}

			// Check if the materializer requires resource recreation (e.g., due to
			// configuration changes that affect the resource's primary key structure).
			if mustRecreate, err := materializer.MustRecreateResource(req, lastBinding, thisBinding); err != nil {
				return nil, fmt.Errorf("checking MustRecreateResource: %w", err)
			} else if mustRecreate {
				doTruncate = false
			}
		}

		if !mCfg.NoTruncateResources && !parsedFlags["always_drop_tables_on_backfill"] && doTruncate {
			if parsedFlags["retain_existing_data_on_backfill"] {
				// Only run TruncateTable if retain_existing_data_on_backfill is disabled.
				// Since the resource retains its data, a previously staged
				// transaction remains applicable and must be committed: the
				// backfill rotates the binding's state key, so pending work
				// staged under the pre-backfill key would otherwise be
				// orphaned, losing its staged-but-unacknowledged rows.
				drainBindings[bindingIdx] = true
			} else if desc, action, err := materializer.TruncateResource(ctx, thisBinding.ResourcePath); err != nil {
				return nil, fmt.Errorf("getting TruncateResource action: %w", err)
			} else {
				truncationActionDescriptions = append(truncationActionDescriptions, desc)
				truncationActions = append(truncationActions, action)
				destructiveBindings[bindingIdx] = true
			}

			// A resource may be truncated, but require other updates as well.
			upd, err := computeBindingUpdate(is, existing, lastBinding, thisBinding, thisCollection)
			if err != nil {
				return nil, err
			}
			updates.updatedBindings[bindingIdx] = *upd
		} else {
			// Check if retain_existing_data_on_backfill is enabled, and if so, return an error
			if parsedFlags["retain_existing_data_on_backfill"] {
				return nil, fmt.Errorf("backfill for binding %q requires dropping and re-creating the table, but the 'retain_existing_data_on_backfill' feature flag is enabled. Disable the feature flag by removing 'retain_existing_data_on_backfill' from 'advanced.feature_flags' in the endpoint configuration", thisBinding.ResourcePath)
			}

			// The new resource's columns don't depend on those it replaces.
			if replacement, err := buildMappedBinding(endpointCfg, materializer, *req.Materialization, bindingIdx, nil); err != nil {
				return nil, err
			} else if deleteDesc, deleteAction, err := materializer.DeleteResource(ctx, thisBinding.ResourcePath); err != nil {
				return nil, fmt.Errorf("getting DeleteResource action to replace resource: %w", err)
			} else if createDesc, createAction, err := materializer.CreateResource(ctx, *replacement); err != nil {
				return nil, fmt.Errorf("getting CreateResource action to replace resource: %w", err)
			} else {
				destructiveBindings[bindingIdx] = true
				descs := make([]string, 2)
				if deleteAction != nil {
					descs = append(descs, deleteDesc)
				}
				if createAction != nil {
					descs = append(descs, createDesc)
				}
				desc := strings.Join(descs, "\n")
				addResourceAction(desc, func(ctx context.Context) error {
					if deleteAction != nil {
						if err := deleteAction(ctx); err != nil {
							return err
						}
					}
					if createAction != nil {
						if err := createAction(ctx); err != nil {
							return err
						}
					}
					return nil
				})
			}
		}
	}

	for bindingIdx, commonUpdates := range updates.updatedBindings {
		mb, err := buildMappedBinding(endpointCfg, materializer, *req.Materialization, bindingIdx, is.GetResource(req.Materialization.Bindings[bindingIdx].ResourcePath))
		if err != nil {
			return nil, err
		}

		update := BindingUpdate[EC, RC, MT]{
			Binding:             *mb,
			NewlyNullableFields: commonUpdates.newlyNullableFields,
			NewlyDeltaUpdates:   commonUpdates.newlyDeltaUpdates,
		}

		ps := mb.SelectedProjections()
		for _, p := range commonUpdates.newProjections {
			i := slices.IndexFunc(ps, func(pp MappedProjection[MT]) bool {
				return pp.Field == p.Field
			})
			update.NewProjections = append(update.NewProjections, ps[i])
		}

		existingResource := is.GetResource(mb.ResourcePath)
		// The root document column is migratable in the same way value columns
		// are (see mustRecreateTypeChange): e.g. disabling
		// objects_and_arrays_as_json converts its JSON column to text in place.
		// Keys are intentionally excluded, since a key type change requires a
		// backfill rather than an in-place migration.
		migratable := mb.Values
		if mb.Document != nil {
			migratable = append(slices.Clone(mb.Values), *mb.Document)
		}
		for _, p := range migratable {
			if existingField := existingResource.GetField(p.Field); existingField == nil {
				continue
			} else if !p.Mapped.Compatible(*existingField) && p.Mapped.CanMigrate(*existingField) {
				update.FieldsToMigrate = append(update.FieldsToMigrate, MigrateField[MT]{
					From: *existingField,
					To:   p,
				})
				// Observable log for fleet-wide aggregation of column migrations by type.
				log.WithFields(log.Fields{
					"observable":        true,
					"catalog_task_name": req.Materialization.Name.String(),
					"resource_path":     strings.Join(mb.ResourcePath, "."),
					"field":             p.Field,
					"fromType":          existingField.Type,
					"toType":            p.Mapped.String(),
				}).Info("migrating column type")
			} else if !p.Mapped.Compatible(*existingField) {
				// This is mostly a sanity check that some other process (user
				// modifications, perhaps) didn't change the type of a column in
				// a way that we can't deal with. There is also a scarce chance
				// that a specific sequence of events could occur during
				// existing field migrations if they use column renaming, where
				// the "old" column is dropped and before the "new" column can
				// be renamed (if these operations are not atomic) the source
				// field type is changed again in some way and a new column is
				// created with that source field type. This scenario would
				// involve one invoked Apply RPC racing with another, which is
				// not likely, but perhaps not totally impossible.
				log.WithFields(log.Fields{
					"resourcePath": mb.ResourcePath,
					"field":        p.Field,
					"existingType": existingField.Type,
					"mappedType":   p.Mapped.String(),
				}).Warn("existing field type mismatch without migration support")
			}
		}

		if desc, action, err := materializer.UpdateResource(ctx, mb.ResourcePath, *is.GetResource(mb.ResourcePath), update); err != nil {
			return nil, err
		} else {
			addResourceAction(desc, action)
			if (action != nil || update.NewlyDeltaUpdates || selectedFieldsChanged(req, bindingIdx)) && !destructiveBindings[bindingIdx] {
				// The binding's resource is being updated in-place, or its
				// selected fields are changing, so any transaction previously
				// staged against it must be committed before the update runs.
				drainBindings[bindingIdx] = true
			}
		}
	}

	// Post-commit apply connectors persist staged transactions in their
	// connector state and only commit them during Acknowledge. Work pending
	// for a binding of drainBindings was staged against the last-applied
	// specification's resource, so it must be committed before that resource
	// is altered. This is done by invoking the connector's own Acknowledge
	// restricted to the affected state keys, and returning its state update in
	// the Applied response WITHOUT running any of the computed actions: the
	// runtime durably persists the update and invokes Apply again, and only
	// that next invocation - finding no remaining pending work - performs the
	// actions. Running them in the same invocation as the drain would risk a
	// crash after the staged DML commits but before the state update persists,
	// re-running staged queries against an altered schema on the next attempt.
	//
	// Bindings of destructiveBindings are deliberately not drained: their
	// backfill rotates the binding's state key, so the pending entries become
	// inert, the truncated or re-created resource is re-materialized in full
	// anyway, and a user backfilling to recover from wedged pending work is
	// not blocked by a failing drain.
	if len(req.StateJson) > 0 && len(drainBindings) > 0 {
		var commitKeys []string
		for bindingIdx := range drainBindings {
			// Pending work was staged under the last-applied binding's state
			// key, which differs from the current binding's key when the
			// backfill counter is changing.
			if lastBinding := FindLastBinding(req.Materialization.Bindings[bindingIdx].ResourcePath, req.LastMaterialization); lastBinding != nil {
				commitKeys = append(commitKeys, lastBinding.StateKey)
			}
		}
		slices.Sort(commitKeys)

		if len(commitKeys) > 0 {
			if patch, err := drainPendingState(ctx, materializer, req, endpointCfg, is, commitKeys); err != nil {
				return nil, fmt.Errorf("committing pending transaction before applying schema updates: %w", err)
			} else if patch != nil {
				return &pm.Response_Applied{
					ActionDescription: fmt.Sprintf("committed previously staged transaction for state keys: %s", strings.Join(commitKeys, ", ")),
					State:             patch,
				}, nil
			}
		}
	}

	if err := runActions(ctx, truncationActions, truncationActionDescriptions, mCfg.ConcurrentApply); err != nil {
		return nil, err
	} else if err := runActions(ctx, resourceActions, resourceActionDescriptions, mCfg.ConcurrentApply); err != nil {
		return nil, err
	}

	if flusher, ok := materializer.(DDLFlusher); ok {
		if err := flusher.FlushDDL(ctx); err != nil {
			return nil, fmt.Errorf("flushing batched DDL: %w", err)
		}
	}

	allActions := append(namespaceActionDesciptions, setupActionDescriptions...)
	allActions = append(allActions, truncationActionDescriptions...)
	allActions = append(allActions, resourceActionDescriptions...)

	return &pm.Response_Applied{ActionDescription: strings.Join(allActions, "\n")}, nil
}

// selectedFieldsChanged reports whether the field selection of the given
// binding differs, in content or order, from that of the last-applied binding
// of the same resource.
func selectedFieldsChanged(req *pm.Request_Apply, bindingIdx int) bool {
	var next = req.Materialization.Bindings[bindingIdx]
	var last = FindLastBinding(next.ResourcePath, req.LastMaterialization)
	if last == nil {
		return false
	}

	return !slices.Equal(last.FieldSelection.Keys, next.FieldSelection.Keys) ||
		!slices.Equal(last.FieldSelection.Values, next.FieldSelection.Values) ||
		last.FieldSelection.Document != next.FieldSelection.Document
}

// pinFeatureFlags records the resolved value of any cutoff-gated flag that the
// endpoint config does not already mention, by emitting a configUpdate event
// restating the config with those flags made explicit. Failures are logged and
// otherwise ignored: the value is one the connector re-derives from the task's
// creation date on every RPC, so the config is a record of behavior rather than
// its source, and a task is unaffected by the write being late or lost.
func pinFeatureFlags[EC EndpointConfiger](
	endpointCfg EC,
	sealedConfig json.RawMessage,
	createdAt common.CreatedAt,
	openOpts openOptions,
) {
	rawFlags, defaultFlags := endpointCfg.FeatureFlags()
	toPin := common.PendingFlagPins(rawFlags, defaultFlags, createdAt)
	if len(toPin) == 0 {
		return
	}

	if len(sealedConfig) == 0 {
		// The sealed config is what a restatement of an encrypted config is
		// built from, and runtimes predating it send nothing.
		log.Debug("not recording feature flag defaults: runtime did not provide the sealed endpoint config")
		return
	}

	pinned, err := common.SetSealedConfigProperty(sealedConfig, openOpts.featureFlagsPath, common.PinnedFlagsString(rawFlags, toPin))
	if err != nil {
		log.WithError(err).Warn("failed to record feature flag defaults in endpoint config")
		return
	}

	common.EmitConfigUpdate("Recording default values for newly introduced settings in the endpoint config.", pinned)
}

// RunNewTransactor builds a transactor and Opened response from an Open
// request.
func RunNewTransactor[EC EndpointConfiger, FC FieldConfiger, RC Resourcer[RC, EC], MT MappedTyper](
	ctx context.Context,
	req pm.Request_Open,
	be *m.BindingEvents,
	newMaterializer NewMaterializerFn[EC, FC, RC, MT],
	opts ...OpenOption,
) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	if err := req.Validate(); err != nil {
		return nil, nil, nil, fmt.Errorf("validating request: %w", err)
	}

	var openOpts openOptions
	for _, opt := range opts {
		opt(&openOpts)
	}

	var epCfg EC
	if err := UnmarshalStrict(req.Materialization.ConfigJson, &epCfg); err != nil {
		return nil, nil, nil, err
	}

	createdAt, err := specCreatedAt(req.Materialization)
	if err != nil {
		return nil, nil, nil, err
	}
	featureFlags := resolveFlags(epCfg, createdAt)
	materializer, err := newMaterializer(ctx, req.Materialization.Name.String(), epCfg, featureFlags)
	if err != nil {
		return nil, nil, nil, err
	}
	mCfg := materializer.Config()

	// Columns are only looked up if a field's mapping depends on them, since
	// that can be slow for a materialization with many bindings.
	is := InitInfoSchema(mCfg)
	var paths [][]string
	for _, b := range req.Materialization.Bindings {
		if !mCfg.NoColumnTypes && selectsFormattedNumeric(b, req.Materialization.BindingCollection(b)) {
			paths = append(paths, b.ResourcePath)
		}
	}
	if len(paths) > 0 {
		if err := materializer.PopulateInfoSchema(ctx, is, paths); err != nil {
			return nil, nil, nil, fmt.Errorf("looking up existing columns: %w", err)
		}
	}

	mapped := make([]MappedBinding[EC, RC, MT], 0, len(req.Materialization.Bindings))
	for bindingIdx, b := range req.Materialization.Bindings {
		if m, err := buildMappedBinding(epCfg, materializer, *req.Materialization, bindingIdx, is.GetResource(b.ResourcePath)); err != nil {
			return nil, nil, nil, err
		} else {
			mapped = append(mapped, *m)
		}
	}

	if !mCfg.MultiShard {
		if err := RequireSingleShard(req); err != nil {
			return nil, nil, nil, err
		}
	}

	transactor, err := materializer.NewTransactor(ctx, req, mapped, be)
	if err != nil {
		return nil, nil, nil, err
	}

	checkpoint, err := transactor.RecoverCheckpoint(ctx, *req.Materialization, *req.Range)
	if err != nil {
		return nil, nil, nil, err
	}

	var cp *protocol.Checkpoint
	if len(checkpoint) > 0 {
		cp = new(protocol.Checkpoint)
		if err := cp.Unmarshal(checkpoint); err != nil {
			return nil, nil, nil, fmt.Errorf("unmarshalling checkpoint: %w", err)
		}
	}

	if openOpts.featureFlagsPath != nil {
		pinFeatureFlags(epCfg, req.SealedConfigJson, createdAt, openOpts)
	}

	return transactor, &pm.Response_Opened{
		RuntimeCheckpoint: cp,
		// retain_existing_data_on_backfill skips truncating a table on
		// backfill, but the runtime's per-binding load-key optimization is
		// reset by a backfill and would skip loads, causing backfills to
		// insert duplicate rows alongside the retained data instead of
		// merging with it. Disabling the load optimization forces loads so
		// that retained data is merged correctly.
		DisableLoadOptimization: featureFlags["allow_existing_tables_for_new_bindings"] ||
			featureFlags["retain_existing_data_on_backfill"],
	}, &mCfg.MaterializeOptions, nil
}

func InitInfoSchema(cfg MaterializeCfg) *InfoSchema {
	locatePath := func(rp []string) []string { return rp }
	translateNamespace := func(f string) string { return f }
	translateField := func(f string) string { return f }
	if cfg.Locate != nil {
		locatePath = cfg.Locate
	}
	if cfg.TranslateNamespace != nil {
		translateNamespace = cfg.TranslateNamespace
	}
	if cfg.TranslateField != nil {
		translateField = cfg.TranslateField
	}

	return NewInfoSchema(locatePath, translateNamespace, translateField, cfg.CaseInsensitiveFields, cfg.CaseInsensitiveResources)
}

// buildMappedBinding maps the selected fields of a binding. The existing
// resource is the one the binding will write to, or nil if it will be created.
func buildMappedBinding[EC EndpointConfiger, FC FieldConfiger, RC Resourcer[RC, EC], MT MappedTyper](
	endpointCfg EC,
	materializer Materializer[EC, FC, RC, MT],
	spec pf.MaterializationSpec,
	idx int,
	existing *ExistingResource,
) (*MappedBinding[EC, RC, MT], error) {
	binding := *spec.Bindings[idx]
	resolved := spec.BindingCollection(spec.Bindings[idx])
	if resolved == nil {
		return nil, fmt.Errorf("resolving collection of binding %d", idx)
	}
	binding.Collection = *resolved
	binding.CollectionIndex = 0
	if existing != nil {
		if err := keepStringColumns(materializer, &binding, *existing); err != nil {
			return nil, err
		}
	}

	var resCfg RC
	if err := UnmarshalStrict(binding.ResourceConfigJson, &resCfg); err != nil {
		return nil, fmt.Errorf("parsing resource config: %w", err)
	}

	mapped := &MappedBinding[EC, RC, MT]{
		MaterializationSpec_Binding: binding,
		Index:                       idx,
		Config:                      resCfg.WithDefaults(endpointCfg),
	}

	var do = func(dst *[]MappedProjection[MT], fields []string) error {
		for _, f := range fields {
			p := binding.Collection.GetProjection(f)

			var fieldCfg FC
			if raw := binding.FieldSelection.FieldConfigJsonMap[f]; raw != nil {
				if err := UnmarshalStrict(raw, &fieldCfg); err != nil {
					return fmt.Errorf("unmarshalling field config json: %w", err)
				}
			}

			mp := MapProjection(*p, fieldCfg)
			mt, converter := materializer.MapType(mp, fieldCfg)
			*dst = append(*dst, MappedProjection[MT]{
				Projection: mp,
				Comment:    commentForProjection(*p),
				Mapped:     mt,
			})
			mapped.converters = append(mapped.converters, converter)
		}
		return nil
	}

	if err := do(&mapped.Keys, binding.FieldSelection.Keys); err != nil {
		return nil, err
	} else if err := do(&mapped.Values, binding.FieldSelection.Values); err != nil {
		return nil, err
	}

	if field := binding.FieldSelection.Document; field != "" {
		var doc []MappedProjection[MT]
		if err := do(&doc, []string{field}); err != nil {
			return nil, err
		}
		mapped.Document = &doc[0]
	}

	return mapped, nil
}

func commentForProjection(p pf.Projection) string {
	var out string

	var source = "auto-generated"
	if p.Explicit {
		source = "user-provided"
	}

	if p.Ptr == "" {
		out = fmt.Sprintf("%s projection of the root document with inferred types: %s",
			source, p.Inference.Types)
	} else {
		out = fmt.Sprintf("%s projection of JSON at: %s with inferred types: %s",
			source, p.Ptr, p.Inference.Types)
	}

	if p.Inference.Description != "" {
		out = p.Inference.Description + "\n" + out
	}
	if p.Inference.Title != "" {
		out = p.Inference.Title + "\n" + out
	}

	return out
}

// constrainterAdapter is purely a shim between the new Materializer interface
// and the old Constrainter interface. Eventually these should be consolidated.
type constrainterAdapter[EC EndpointConfiger, FC FieldConfiger, RC Resourcer[RC, EC], MT MappedTyper] struct {
	m Materializer[EC, FC, RC, MT]
}

func (c *constrainterAdapter[EC, FC, RC, MT]) NewConstraints(p *pf.Projection, deltaUpdates bool, rawFieldConfig json.RawMessage) (*pm.Response_Validated_Constraint, error) {
	var fieldCfg FC
	if len(rawFieldConfig) > 0 {
		if err := UnmarshalStrict(rawFieldConfig, &fieldCfg); err != nil {
			return nil, err
		}
	}

	cc := c.m.NewConstraint(*p, deltaUpdates, fieldCfg)
	return &cc, nil
}

func (c *constrainterAdapter[EC, FC, RC, MT]) Compatible(existing ExistingField, p *pf.Projection, rawFieldConfig json.RawMessage) (bool, error) {
	var fieldCfg FC
	if len(rawFieldConfig) > 0 {
		if err := UnmarshalStrict(rawFieldConfig, &fieldCfg); err != nil {
			return false, err
		}
	}

	mt, _ := c.m.MapType(MapProjection(*p, fieldCfg), fieldCfg)
	if mustRecreateTypeChange(p, mt, existing) {
		return true, nil
	}

	kept, err := keepStringColumn(c.m, *p, rawFieldConfig, existing)
	return kept != nil, err
}

// mustRecreateTypeChange returns true if the proposed projection requires a
// drop & re-create of the target based on the existing materialized field.
// Generally this is true if there is a type change that can't be migrated.
func mustRecreateTypeChange[MT MappedTyper](p *pf.Projection, mt MT, existing ExistingField) bool {
	canMigrate := mt.CanMigrate(existing)
	if p.IsPrimaryKey {
		// It would theoretically be possible for a few systems to migrate
		// collection key columns, but for the most part this is not practical, so
		// a key type change still requires a backfill. The root document column,
		// by contrast, is migratable: e.g. disabling objects_and_arrays_as_json
		// converts its JSON column to text in place via the dialect's migration.
		canMigrate = false
	}

	return mt.Compatible(existing) || canMigrate
}

func (c *constrainterAdapter[EC, FC, RC, MT]) DescriptionForType(p *pf.Projection, rawFieldConfig json.RawMessage) (string, error) {
	var fieldCfg FC
	if len(rawFieldConfig) > 0 {
		if err := UnmarshalStrict(rawFieldConfig, &fieldCfg); err != nil {
			return "", err
		}
	}

	mt, _ := c.m.MapType(MapProjection(*p, fieldCfg), fieldCfg)
	return mt.String(), nil
}

// ResolveFlags returns the feature flags of the task described by spec, for
// connectors which implement the materialization RPCs themselves rather than
// through RunValidate, RunApply and RunNewTransactor.
//
// The spec is required: a date-gated default can only be resolved against the
// creation date the runtime stamped onto it, and resolving one without a spec
// would silently hand the task whichever behavior a brand-new task gets. Take it
// from `req.LastMaterialization` in Validate, and from `req.Materialization` in
// Apply and Open. Anywhere further from the RPC boundary, thread down the flags
// resolved there instead of re-resolving them.
func ResolveFlags[EC EndpointConfiger](cfg EC, spec *pf.MaterializationSpec) (map[string]bool, error) {
	createdAt, err := specCreatedAt(spec)
	if err != nil {
		return nil, err
	}

	return resolveFlags(cfg, createdAt), nil
}

// resolveFlags resolves the feature flags of a task created on createdAt. Since
// the creation date is carried by every task spec, all of Validate, Apply and
// Open resolve the same flags for a given task without persisting anything.
func resolveFlags(cfg EndpointConfiger, createdAt common.CreatedAt) map[string]bool {
	rawFlags, defaultFlags := cfg.FeatureFlags()
	parsedFlags := common.ResolveFlags(rawFlags, defaultFlags, createdAt)
	if rawFlags != "" {
		log.WithField("flags", parsedFlags).Info("parsed feature flags")
	}

	return parsedFlags
}

// specCreatedAt returns the validated date on which a task was created. A spec
// that is absent, or that predates the control plane stamping creation dates,
// yields a brand-new CreatedAt. A date that cannot be parsed is an error rather
// than something to resolve flags around: it would silently give the task the
// behavior of the wrong era.
func specCreatedAt(spec *pf.MaterializationSpec) (common.CreatedAt, error) {
	if spec == nil {
		return common.CreatedAt{}, nil
	}
	createdAt, err := common.ParseCreatedAt(spec.CreatedAt)
	if err != nil {
		return common.CreatedAt{}, fmt.Errorf("resolving feature flags: %w", err)
	}
	return createdAt, nil
}

func UnmarshalStrict[T pb.Validator](raw []byte, into *T) error {
	var d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()

	if err := d.Decode(into); err != nil {
		return err
	}

	return (*into).Validate()
}
