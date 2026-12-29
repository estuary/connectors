package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"time"

	google_auth "github.com/estuary/connectors/go/auth/google"
	"github.com/estuary/connectors/go/common"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/api/sheets/v4"
)

// Scopes required for OAuth authentication
var scopes = []string{sheets.SpreadsheetsScope}

var featureFlagDefaults = map[string]common.FlagDefault{
	"inferred_deletes": common.FlagEnabled,
}

// driver implements the pm.DriverServer interface.
type driver struct{}

type config struct {
	SpreadsheetURL string                        `json:"spreadsheetUrl" jsonschema:"title=Spreadsheet URL"`
	Credentials    *google_auth.CredentialConfig `json:"credentials" jsonschema:"title=Authentication"`

	Advanced advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`
}

type advancedConfig struct {
	FeatureFlags string `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
}

func (config) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "SpreadsheetURL":
		return "URL of the spreadsheet to materialize into."
	default:
		return ""
	}
}

// Validate returns an error if the config is not well-formed.
func (c config) Validate() error {
	if _, err := parseSheetsID(c.SpreadsheetURL); err != nil {
		return err
	}

	return c.Credentials.Validate()
}

func (c config) DefaultNamespace() string { return "" }

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

func (c config) spreadsheetID() string {
	var id, err = parseSheetsID(c.SpreadsheetURL)
	if err != nil {
		panic(err)
	}
	return id
}

func (c config) buildService(ctx context.Context) (*sheets.Service, error) {
	creds, err := c.Credentials.GoogleCredentials(ctx, scopes...)
	if err != nil {
		return nil, fmt.Errorf("building sheets service: %w", err)
	}

	client, err := sheets.NewService(ctx, option.WithCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("building sheets service: %w", err)
	}
	return client, nil
}

type resource struct {
	Sheet string `json:"sheet" jsonschema:"title=Sheet Name" jsonschema_extras:"x-collection-name=true"`
}

func (resource) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "Sheet":
		return "Name of the spreadsheet sheet to materialize into."
	default:
		return ""
	}
}

func (r resource) Validate() error {
	if r.Sheet == "" {
		return fmt.Errorf("missing required sheet name")
	}
	return nil
}

type driverCheckpoint struct {
	Round int64
}

func (c driverCheckpoint) Validate() error {
	return nil
}

func (driver) Spec(ctx context.Context, req *pm.Request_Spec) (*pm.Response_Spec, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}

	es := schemagen.GenerateSchema("Google Sheets Materialization", &config{})
	endpointSchema, err := es.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating endpoint schema: %w", err)
	}

	resourceSchema, err := schemagen.GenerateSchema("Google Sheets Materialization Binding", &resource{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating resource schema: %w", err)
	}

	return &pm.Response_Spec{
		ConfigSchemaJson:         json.RawMessage(endpointSchema),
		ResourceConfigSchemaJson: json.RawMessage(resourceSchema),
		DocumentationUrl:         "https://go.estuary.dev/materialize-google-sheets",
		Oauth2:                   google_auth.Spec(scopes...),
	}, nil
}

func (driver) Validate(ctx context.Context, req *pm.Request_Validate) (*pm.Response_Validated, error) {
	var cfg config
	if err := pf.UnmarshalStrict(req.ConfigJson, &cfg); err != nil {
		return nil, err
	}

	var svc, err = cfg.buildService(ctx)
	if err != nil {
		return nil, err
	} else if _, err = loadSheetIDMapping(svc, cfg.spreadsheetID()); err != nil {
		if googleErr, ok := errors.AsType[*googleapi.Error](err); ok {
			if googleErr.Code == http.StatusNotFound {
				return nil, cerrors.NewUserError(err, "configured sheet doesn't exist")
			} else if googleErr.Code == http.StatusForbidden {
				return nil, cerrors.NewUserError(err, "not authorized to view configured sheet")
			}
		}

		return nil, fmt.Errorf("verifying credentials: %w", err)
	}

	out, err := validateBindings(req)
	if err != nil {
		return nil, err
	}

	return &pm.Response_Validated{Bindings: out}, nil
}

// validateBindings returns the validated binding for each of req's bindings.
func validateBindings(req *pm.Request_Validate) ([]*pm.Response_Validated_Binding, error) {
	var out []*pm.Response_Validated_Binding
	for _, binding := range req.Bindings {

		var res resource
		if err := pf.UnmarshalStrict(binding.ResourceConfigJson, &res); err != nil {
			return nil, fmt.Errorf("parsing resource config: %w", err)
		}

		var constraints []*pm.Response_Validated_ProjectionConstraint
		for _, projection := range req.BindingCollection(binding).Projections {
			var constraint = new(pm.Response_Validated_Constraint)
			switch {
			case projection.IsRootDocumentProjection():
				constraint.Type = pm.Response_Validated_Constraint_LOCATION_REQUIRED
				constraint.Reason = "The root document must be materialized"
			case projection.IsPrimaryKey:
				constraint.Type = pm.Response_Validated_Constraint_LOCATION_REQUIRED
				constraint.Reason = "Components of the collection key must be materialized"
			case strings.HasPrefix(projection.Field, "_meta"):
				constraint.Type = pm.Response_Validated_Constraint_FIELD_OPTIONAL
				constraint.Reason = "Metadata fields are optional"
			case projection.Inference.IsSingleScalarType():
				constraint.Type = pm.Response_Validated_Constraint_LOCATION_RECOMMENDED
				constraint.Reason = "Scalar types are recommended for materialization"
			default:
				constraint.Type = pm.Response_Validated_Constraint_FIELD_OPTIONAL
				constraint.Reason = "Field is optional"
			}
			constraints = append(constraints, &pm.Response_Validated_ProjectionConstraint{
				Field:      projection.Field,
				Constraint: constraint,
			})
		}

		out = append(out, &pm.Response_Validated_Binding{
			CaseInsensitiveFields: false,
			ProjectionConstraints: constraints,
			DeltaUpdates:          false,
			ResourcePath:          []string{res.Sheet},
		})
	}

	return out, nil
}

func (driver) Apply(ctx context.Context, req *pm.Request_Apply) (*pm.Response_Applied, error) {
	var cfg config
	if err := pf.UnmarshalStrict(req.Materialization.ConfigJson, &cfg); err != nil {
		return nil, err
	}

	var svc, err = cfg.buildService(ctx)
	if err != nil {
		return nil, err
	}
	sheetIDs, err := loadSheetIDMapping(svc, cfg.spreadsheetID())
	if err != nil {
		return nil, err
	}

	var actions []*sheets.Request
	var description string
	var rand = rand.New(rand.NewSource(time.Now().UnixMicro()))

	for _, binding := range req.Materialization.Bindings {
		var res resource
		if err := pf.UnmarshalStrict(binding.ResourceConfigJson, &res); err != nil {
			return nil, fmt.Errorf("parsing resource config: %w", err)
		}
		var _, exists = sheetIDs[res.Sheet]

		if !exists {
			description += fmt.Sprintf("Created sheet %q.\n", res.Sheet)

			// Create a new sheet.
			var sheetID = int64(rand.Int31())
			actions = append(actions, &sheets.Request{
				AddSheet: &sheets.AddSheetRequest{
					Properties: &sheets.SheetProperties{
						Title:   res.Sheet,
						SheetId: sheetID,
					},
				},
			})
		}
	}

	// A repeated AddSheet fails, as the sheet already exists.
	if err = batchUpdate(ctx, requestRetry, svc, cfg.spreadsheetID(), actions); err != nil {
		return nil, fmt.Errorf("while updated sheets: %w", err)
	}

	return &pm.Response_Applied{ActionDescription: description}, nil
}

func (driver) NewTransactor(ctx context.Context, open pm.Request_Open, be *m.BindingEvents) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	if err := boilerplate.RequireSingleShard(open); err != nil {
		return nil, nil, nil, err
	}

	var cfg config
	if err := pf.UnmarshalStrict(open.Materialization.ConfigJson, &cfg); err != nil {
		return nil, nil, nil, fmt.Errorf("parsing endpoint config: %w", err)
	}

	flags, err := boilerplate.ResolveFlags(cfg, open.Materialization)
	if err != nil {
		return nil, nil, nil, err
	}

	var checkpoint driverCheckpoint
	if err := pf.UnmarshalStrict(open.StateJson, &checkpoint); err != nil {
		return nil, nil, nil, fmt.Errorf("parsing driver checkpoint: %w", err)
	}

	svc, err := cfg.buildService(ctx)
	if err != nil {
		return nil, nil, nil, err
	}

	states, err := loadSheetStates(
		open.Materialization.Bindings,
		svc,
		cfg.spreadsheetID(),
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("recovering sheet states: %w", err)
	}

	if err := writeSheetSentinels(ctx, svc, cfg.spreadsheetID(), states); err != nil {
		return nil, nil, nil, fmt.Errorf("writing sheet sentinels: %w", err)
	}

	bindings, err := buildTransactorBindings(
		open.Materialization,
		checkpoint.Round,
		states,
	)
	if err != nil {
		return nil, nil, nil, err
	}

	if err := writeSheetHeaders(ctx, svc, cfg.spreadsheetID(), bindings); err != nil {
		return nil, nil, nil, fmt.Errorf("writing sheet headers: %w", err)
	}

	var transactor = &transactor{
		bindings:               bindings,
		client:                 svc,
		round:                  checkpoint.Round,
		spreadsheetId:          cfg.spreadsheetID(),
		be:                     be,
		inferredDeletesEnabled: flags["inferred_deletes"],
	}
	return transactor, &pm.Response_Opened{}, nil, nil
}

func main() { boilerplate.RunMain(new(driver)) }
