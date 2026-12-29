package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	m "github.com/estuary/connectors/go/materialize"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	log "github.com/sirupsen/logrus"
)

// driver implements the pm.DriverServer interface.
//
// It materializes no collection. Its endpoint config names catalog prefixes,
// and the connector publishes those prefixes' lineage as OpenLineage events to
// a lineage catalog. A task has no bindings.
type driver struct{}

var _ boilerplate.Connector = &driver{}

func (driver) Spec(ctx context.Context, req *pm.Request_Spec) (*pm.Response_Spec, error) {
	endpointSchema, err := schemagen.GenerateSchema("OpenLineage", &config{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating endpoint schema: %w", err)
	}

	resource := schemagen.GenerateSchema("No Bindings", &resource{})
	resource.Description = resourceDescription
	resourceSchema, err := resource.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating resource schema: %w", err)
	}

	return &pm.Response_Spec{
		ConfigSchemaJson:         json.RawMessage(endpointSchema),
		ResourceConfigSchemaJson: json.RawMessage(resourceSchema),
		DocumentationUrl:         "https://go.estuary.dev/materialize-openlineage",
	}, nil
}

// errBindings is returned for a task that has been given a binding.
func errBindings(collection string) error {
	return fmt.Errorf("this connector takes no bindings, and was given one for collection %q: remove every binding from the materialization. It publishes the lineage of the catalog prefixes in its endpoint config, and reads nothing from a collection", collection)
}

// parseConfig reads and validates a task's endpoint config.
func parseConfig(raw json.RawMessage) (config, error) {
	var cfg config
	if err := pf.UnmarshalStrict(raw, &cfg); err != nil {
		return config{}, fmt.Errorf("parsing endpoint config: %w", err)
	}
	return cfg, cfg.Validate()
}

func (driver) Validate(ctx context.Context, req *pm.Request_Validate) (*pm.Response_Validated, error) {
	cfg, err := parseConfig(req.ConfigJson)
	if err != nil {
		return nil, err
	} else if len(req.Bindings) > 0 {
		return nil, errBindings(req.Bindings[0].Collection.Name.String())
	}

	if err := checkLive(ctx, cfg, req.Name.String()); err != nil {
		return nil, err
	}
	return &pm.Response_Validated{}, nil
}

// How long Validate waits on each system before giving up on checking it.
var liveCheckTimeout = 30 * time.Second

// checkLive tries the configuration against the control plane and the
// destination.
//
// Validate runs on every publication of the task, including the ones a
// controller makes on its own, and a failure here fails that publication. So
// only a definite refusal is an error: a rejected credential, a prefix the key
// cannot read, a destination with no warehouse to read lineage back with.
// Anything that could pass on a later attempt, such as a timeout, or that is
// legitimate while a catalog is being built, such as a prefix with nothing
// under it yet, is logged.
func checkLive(ctx context.Context, cfg config, task string) error {
	cp := newControlPlane(cfg.ControlPlane)
	cpCtx, cancel := context.WithTimeout(ctx, liveCheckTimeout)
	defer cancel()

	if len(cfg.Prefixes) == 0 {
		log.Warn("No catalog prefixes are configured: this task will publish no lineage, and will remove any it published earlier. Add a prefix to its endpoint config to publish the lineage of the tables materialized under it.")
	}
	var prefixErrors []error
	for _, p := range cfg.Prefixes {
		specs, err := cp.discover(cpCtx, p.Prefix)
		var denied deniedError
		if errors.As(err, &denied) {
			if denied.keyRejected {
				return err
			}
			prefixErrors = append(prefixErrors, fmt.Errorf("prefix %q: %w", p.Prefix, err))
		} else if err != nil {
			log.WithField("prefix", p.Prefix).
				Warnf("Could not check prefix `%s` against the Estuary control plane, skipping this check: %v", p.Prefix, err)
			if cpCtx.Err() != nil {
				break
			}
		} else if advisory := prefixAdvisory(p.Prefix, specs); advisory != "" {
			log.WithField("prefix", p.Prefix).Warn(advisory)
		}
	}
	if err := errors.Join(prefixErrors...); err != nil {
		return err
	}

	dest, err := cfg.Destination.open(task)
	if err != nil {
		return fmt.Errorf("configuring destination: %w", err)
	}
	destCtx, cancel := context.WithTimeout(ctx, liveCheckTimeout)
	defer cancel()

	var account accountError
	if err := dest.check(destCtx); errors.As(err, &account) {
		return fmt.Errorf("destination: %w", err)
	} else if err != nil {
		log.Warnf("Could not check the connection to %s, so this publication goes ahead without that check: %v", dest.describe(), err)
	}
	return nil
}

// Apply is a no-op: the destination creates lineage nodes from the events.
func (driver) Apply(ctx context.Context, req *pm.Request_Apply) (*pm.Response_Applied, error) {
	return &pm.Response_Applied{}, nil
}

func (driver) NewTransactor(ctx context.Context, open pm.Request_Open, _ *m.BindingEvents) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	cfg, err := parseConfig(open.Materialization.ConfigJson)
	if err != nil {
		return nil, nil, nil, err
	} else if bindings := open.Materialization.Bindings; len(bindings) > 0 {
		return nil, nil, nil, errBindings(bindings[0].Collection.Name.String())
	}

	interval, err := cfg.pollInterval()
	if err != nil {
		return nil, nil, nil, err
	}

	// The task's name is what marks the lineage it publishes as its own.
	dest, err := cfg.Destination.open(open.Materialization.Name.String())
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configuring destination: %w", err)
	}

	engine := newEngine(newControlPlane(cfg.ControlPlane), dest, cfg.scopes(), interval)
	return newTransactor(engine), &pm.Response_Opened{}, nil, nil
}

func main() { boilerplate.RunMain(new(driver)) }
