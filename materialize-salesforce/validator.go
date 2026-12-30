package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
)

type object struct {
	Name       string  `json:"name"`
	Createable bool    `json:"createable"`
	Updateable bool    `json:"updateable"`
	Fields     []field `json:"fields"`
}

type field struct {
	Name                  string   `json:"name"`
	Type                  string   `json:"type"`
	Createable            bool     `json:"createable"`
	Updateable            bool     `json:"updateable"`
	Calculated            bool     `json:"calculated"`
	Nillable              bool     `json:"nillable"`
	DefaultedOnCreate     bool     `json:"defaultedOnCreate"`
	Unique                bool     `json:"unique"`
	ExternalID            bool     `json:"externalId"`
	CaseSensitive         bool     `json:"caseSensitive"`
	RelationshipName      string   `json:"relationshipName"`
	ReferenceTo           []string `json:"referenceTo"`
	PolymorphicForeignKey bool     `json:"polymorphicForeignKey"`
	Scale                 int      `json:"scale"`
	parentKey             string
	parentError           string
}

func (f field) keyType() string {
	if f.Type == "double" {
		return pf.JsonTypeInteger
	}
	return pf.JsonTypeString
}

func (b *binding) writable(f field) bool {
	if f.Calculated || f.Name == "Id" {
		return false
	}
	if b.resource.UpdateOnly {
		return f.Updateable
	}
	return f.Createable
}

func (b *binding) required(f field) bool {
	// The connector always sends the Deleted Field.
	return !b.resource.UpdateOnly && f.Name != b.resource.DeletedField && f.Createable && !f.Calculated && !f.Nillable && !f.DefaultedOnCreate
}

func (f field) compatible(inference pf.Inference) bool {
	// A nullable projection still describes a scalar. Explicit nulls are
	// handled separately according to the binding's null policy.
	hasValue := false
	for _, t := range inference.Types {
		if t == pf.JsonTypeNull {
			continue
		}
		hasValue = true
		switch f.Type {
		case "boolean":
			if t != pf.JsonTypeBoolean {
				return false
			}
		case "int", "long":
			if t != pf.JsonTypeInteger {
				return false
			}
		case "double", "currency", "percent":
			if t != pf.JsonTypeInteger && t != pf.JsonTypeNumber {
				return false
			}
		case "string", "textarea", "email", "phone", "url", "encryptedstring", "picklist", "multipicklist", "combobox", "date", "datetime", "time", "reference":
			if t != pf.JsonTypeString {
				return false
			}
		default:
			return false
		}
	}
	return hasValue
}

type binding struct {
	resource resource
	key      field
	keyPtr   string
	fields   map[string]field
	parents  map[string]field
	values   []mappedField
}

func (c *client) describe(ctx context.Context, name string) (*object, error) {
	key := strings.ToLower(name)
	if obj := c.objects[key]; obj != nil {
		return obj, nil
	}
	var obj object
	if err := c.api(ctx, http.MethodGet, apiPath+"/sobjects/"+name+"/describe", nil, &obj); err != nil {
		return nil, fmt.Errorf("describing %s (check the object API name and permissions): %w", name, err)
	}
	if !apiName.MatchString(obj.Name) || !strings.EqualFold(name, obj.Name) {
		return nil, fmt.Errorf("Salesforce returned the wrong object for %s", name)
	}
	c.objects[key] = &obj
	return &obj, nil
}

func (o object) bind(r resource) (*binding, error) {
	r.Object = o.Name
	if !r.UpdateOnly && !o.Createable {
		return nil, fmt.Errorf("grant the integration user create and update access to %s", o.Name)
	}
	if !o.Updateable {
		return nil, fmt.Errorf("grant the integration user update access to %s", o.Name)
	}
	fields := make(map[string]field, len(o.Fields))
	for _, f := range o.Fields {
		if _, ok := fields[f.Name]; ok || !apiName.MatchString(f.Name) {
			return nil, fmt.Errorf("Salesforce returned invalid or duplicate field names for %s", o.Name)
		}
		fields[f.Name] = f
	}
	key := fields[r.ExternalIDField]
	if r.ExternalIDField == "Id" {
		if !r.UpdateOnly || key.Type != "id" {
			return nil, fmt.Errorf("matching on %s.Id requires an accessible Salesforce Id and 'update_only' set to true", o.Name)
		}
	} else {
		supported := key.Type == "string" || key.Type == "email" || key.Type == "double"
		if !supported || !key.Updateable || (!r.UpdateOnly && !key.Createable) || key.Calculated || !key.ExternalID || !key.Unique {
			return nil, r.invalidMatchField()
		}
		if key.Type == "double" && key.Scale != 0 {
			return nil, fmt.Errorf("use a whole-number field with zero decimal places for %s.%s", o.Name, key.Name)
		}
	}
	b := &binding{resource: r, key: key, fields: fields}
	if r.DeleteMode == "flag" {
		if f := fields[r.DeletedField]; f.Type != "boolean" || !f.Updateable || !b.writable(f) {
			return nil, fmt.Errorf("%s.%s cannot mark deleted records. Set 'deleted_field' to a checkbox that the integration user can see and edit", o.Name, r.DeletedField)
		}
	}
	return b, nil
}

// Resolve only relationships named by projections. The child reference controls
// permissions and nullability, while the parent External ID sets the value type.
func (b *binding) describeParents(ctx context.Context, c *client, collection *pf.CollectionSpec, selection *pf.FieldSelection) error {
	refs := make(map[string]field)
	for _, f := range b.fields {
		if f.Type == "reference" && f.RelationshipName != "" {
			refs[f.RelationshipName] = f
		}
	}
	b.parents = make(map[string]field)
	for _, p := range collection.Projections {
		rel, key, ok := strings.Cut(p.Field, ".")
		ref, exists := refs[rel]
		if !ok || !exists || !apiName.MatchString(rel) || !apiName.MatchString(key) || isMetadata(p.Ptr) || p.Ptr == "" {
			continue
		}
		if selection != nil && !slices.Contains(selection.Values, p.Field) {
			continue
		}
		// Forbid invalid mappings without blocking unrelated projections.
		switch {
		case ref.PolymorphicForeignKey || len(ref.ReferenceTo) > 1:
			ref.parentError = fmt.Sprintf("%s.%s is polymorphic. Map %s to a Salesforce Id instead", b.resource.Object, rel, ref.Name)
		case len(ref.ReferenceTo) != 1 || !apiName.MatchString(ref.ReferenceTo[0]):
			ref.parentError = fmt.Sprintf("Check the referenced object and permissions for %s.%s", b.resource.Object, rel)
		case b.writable(ref):
			name := ref.ReferenceTo[0]
			parent, err := c.describe(ctx, name)
			if err != nil {
				if _, unavailable := errors.AsType[*objectAccessError](err); !unavailable {
					return err
				}
				ref.parentError = err.Error()
				break
			}
			i := slices.IndexFunc(parent.Fields, func(f field) bool { return f.Name == key })
			if i < 0 || !parent.Fields[i].ExternalID {
				ref.parentError = fmt.Sprintf("Select an External ID on %s for %s.%s instead of %s", name, b.resource.Object, rel, key)
				if i < 0 {
					ref.parentError += " and check that the integration user can see it"
				}
			} else {
				ref.Type, ref.parentKey = parent.Fields[i].Type, key
			}
		}
		b.parents[p.Field] = ref
	}
	return nil
}

func (b *binding) projectionField(name string) (field, bool) {
	if ref, ok := b.parents[name]; ok {
		return ref, true
	}
	f, ok := b.fields[name]
	return f, ok
}

// Without a group-by, prefer Flow's implicit projection of the key. An explicit
// alias for the same location can then still be written as a business field.
func keyProjection(collection *pf.CollectionSpec, groupBy []string) (*pf.Projection, error) {
	if len(groupBy) == 1 {
		if p := collection.GetProjection(groupBy[0]); p != nil && p.Ptr != "" {
			return p, nil
		}
	} else if len(groupBy) == 0 && len(collection.Key) == 1 && collection.Key[0] != "" {
		var key *pf.Projection
		for i := range collection.Projections {
			p := &collection.Projections[i]
			if p.IsPrimaryKey && p.Ptr == collection.Key[0] {
				key = p
				if !p.Explicit {
					break
				}
			}
		}
		if key != nil {
			return key, nil
		}
	}
	return nil, fmt.Errorf("select exactly one key for %s", collection.Name)
}

// A retained backfill cannot move records from one key space to another.
// FindLastBinding includes bindings disabled in the previous publication.
func (b *binding) checkKey(last *pf.MaterializationSpec) error {
	old := boilerplate.FindLastBinding([]string{b.resource.Object}, last)
	if old == nil {
		return nil
	}
	prev, err := parseResource(old.ResourceConfigJson)
	if err != nil {
		return fmt.Errorf("checking the previous binding for %s: %w", b.resource.Object, err)
	}
	collection := last.BindingCollection(old)
	if collection == nil {
		return fmt.Errorf("cannot resolve the previous collection for %s", b.resource.Object)
	}
	key, err := keyProjection(collection, old.FieldSelection.Keys)
	if err != nil {
		return err
	}
	if key.Ptr != b.keyPtr || prev.ExternalIDField != b.key.Name {
		return fmt.Errorf("keep the published key and External ID field %s.%s to avoid matching different records. To use a different key or External ID field, create a new materialization.", b.resource.Object, prev.ExternalIDField)
	}
	return nil
}

type fieldConfig struct{}

func (fieldConfig) Validate() error { return nil }

func isMetadata(ptr string) bool {
	return ptr == "/_meta" || strings.HasPrefix(ptr, "/_meta/")
}

func (b *binding) rootProjection(collection *pf.CollectionSpec, last *pf.MaterializationSpec) string {
	if old := boilerplate.FindLastBinding([]string{b.resource.Object}, last); old != nil {
		if p := collection.GetProjection(old.FieldSelection.Document); p != nil && p.IsRootDocumentProjection() {
			return p.Field
		}
	}
	// Flow sorts projections by field name.
	for _, p := range collection.Projections {
		if p.IsRootDocumentProjection() {
			return p.Field
		}
	}
	return ""
}

// projectionConstraints is also used by Apply and Open to check the selected fields
// against current permissions and types.
func (b *binding) projectionConstraints(collection *pf.CollectionSpec, groupBy []string, configs map[string]json.RawMessage, last *pf.MaterializationSpec) (map[string][]*pm.Response_Validated_Constraint, error) {
	key, err := keyProjection(collection, groupBy)
	if err != nil {
		return nil, err
	}
	if isMetadata(key.Ptr) {
		return nil, fmt.Errorf("select a key outside /_meta for %s.%s", b.resource.Object, b.key.Name)
	}
	// Flow doesn't pass on deletes marked by reduction annotations in delta updates. They
	// would look like writes and clear the Deleted Field.
	if b.resource.DeleteMode == "flag" && !slices.ContainsFunc(collection.Projections, func(p pf.Projection) bool { return p.Ptr == "/_meta/op" }) {
		return nil, fmt.Errorf("%s has no /_meta/op in its schema, so the connector cannot tell which documents are deletions. Set 'delete_mode' to 'ignore' and remove 'deleted_field' for %s, or use a collection where /_meta/op is \"d\" on deletions", collection.Name, b.resource.Object)
	}
	b.keyPtr = key.Ptr
	if err := b.checkKey(last); err != nil {
		return nil, err
	}
	out := make(map[string][]*pm.Response_Validated_Constraint)
	root := b.rootProjection(collection, last)
	if root == "" {
		return nil, fmt.Errorf("include a root document and a key projection for %s", collection.Name)
	}
	for _, p := range collection.Projections {
		if raw := configs[p.Field]; raw != nil {
			if err := boilerplate.UnmarshalStrict(raw, &fieldConfig{}); err != nil {
				return nil, fmt.Errorf("parsing field config for %s: %w", p.Field, err)
			}
		}
		c := &pm.Response_Validated_Constraint{FoldedField: p.Field}
		f, exists := b.projectionField(p.Field)
		if exists {
			c.FoldedField = f.Name
		}
		switch {
		case p.Field == root:
			c.Type = pm.Response_Validated_Constraint_FIELD_REQUIRED
			c.Reason = "The root document distinguishes omitted fields from nulls and identifies deletions"
		case p.IsRootDocumentProjection():
			c.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			c.Reason = "The root document is already selected as " + root
		case p.Field == key.Field:
			if p.Inference.Exists != pf.Inference_MUST || !slices.Equal(p.Inference.Types, []string{b.key.keyType()}) {
				return nil, fmt.Errorf("select a required, non-null %s key for %s.%s", b.key.keyType(), b.resource.Object, b.key.Name)
			}
			c.Type = pm.Response_Validated_Constraint_LOCATION_REQUIRED
			c.Reason = "The collection key matches records by " + b.key.Name
			c.FoldedField = b.key.Name
		case !exists || isMetadata(p.Ptr):
			c.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			c.Reason = "Select a business field with the exact Salesforce API name on " + b.resource.Object
			if !exists && !isMetadata(p.Ptr) {
				c.Reason += " and check that the integration user can see it"
			}
		case f.Name == b.key.Name:
			c.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			c.Reason = "The collection key already supplies this match field"
		case f.Name == b.resource.DeletedField:
			c.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			c.Reason = "The connector sets this checkbox when a document is deleted or written again"
		case f.parentError != "":
			c.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			c.Reason = f.parentError
		case !b.writable(f):
			c.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			c.Reason = "Salesforce must allow setting this field on create. Check the integration user's edit access to it"
			if b.resource.UpdateOnly {
				c.Reason = "Salesforce must allow updating this field with update_only enabled. Check the integration user's edit access to it"
			}
		case !f.compatible(p.Inference):
			c.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			c.Reason = "The projection cannot be written to a Salesforce " + f.Type + " field"
		default:
			c.Type = pm.Response_Validated_Constraint_FIELD_OPTIONAL
			c.Reason = "This field can be written to " + b.resource.Object
		}
		out[p.Field] = []*pm.Response_Validated_Constraint{c}
	}
	return out, nil
}

func (b *binding) constraints(collection *pf.CollectionSpec, groupBy []string, configs map[string]json.RawMessage, last *pf.MaterializationSpec) (map[string][]*pm.Response_Validated_Constraint, error) {
	out, err := b.projectionConstraints(collection, groupBy, configs, last)
	if err != nil {
		return nil, err
	}
	// A direct Id and a parent External ID supply the same reference. Apply
	// and Open allow at most one projection for an optional reference.
	values := make(map[string][]string)
	for name, cs := range out {
		if cs[0].Type == pm.Response_Validated_Constraint_FIELD_OPTIONAL {
			values[cs[0].FoldedField] = append(values[cs[0].FoldedField], name)
		}
	}
	old := boilerplate.FindLastBinding([]string{b.resource.Object}, last)
	if old != nil && b.resource.DeletedField != "" {
		for _, name := range old.FieldSelection.Values {
			if cs := out[name]; len(cs) != 0 && cs[0].FoldedField == b.resource.DeletedField {
				return nil, fmt.Errorf("your collection already fills %s.%s. Set 'deleted_field' to another checkbox. To use this one, first set 'delete_mode' to 'ignore', remove 'deleted_field', exclude %s with fields.exclude and publish with the task and binding enabled. Then set 'delete_mode' to 'flag' and 'deleted_field' to %s, and publish again", b.resource.Object, b.resource.DeletedField, name, b.resource.DeletedField)
			}
		}
	}
	for _, f := range b.fields {
		if f.Name == b.key.Name || !b.required(f) {
			continue
		}
		names := values[f.Name]
		if len(names) == 0 {
			for _, ref := range b.parents {
				if ref.Name == f.Name && ref.parentError != "" {
					return nil, fmt.Errorf("%s.%s requires a parent on create. %s", b.resource.Object, f.Name, ref.parentError)
				}
			}
			return nil, fmt.Errorf("project a compatible value for %s.%s, which Salesforce requires on create", b.resource.Object, f.Name)
		}
		slices.Sort(names)
		name := requiredProjection(f, names, configs, old)
		if name == "" {
			return nil, fmt.Errorf("Salesforce requires %s.%s on create. Use fields.include to require one of the projections %s", b.resource.Object, f.Name, strings.Join(names, ", "))
		}
		if !slices.Contains(names, name) {
			reason := "The projection is no longer in the collection"
			if cs := out[name]; len(cs) != 0 {
				reason = cs[0].Reason
			}
			return nil, fmt.Errorf("previously selected projection %s for %s.%s is unavailable. %s. To switch, use fields.include to require %s", name, b.resource.Object, f.Name, reason, strings.Join(names, " or "))
		}
		out[name][0].Type = pm.Response_Validated_Constraint_FIELD_REQUIRED
		out[name][0].Reason = "Salesforce requires this field to create records"
	}
	if codes := values["CurrencyIsoCode"]; len(codes) != 0 {
		code := out[codes[0]][0]
		if name := b.unmappedAmount(out); name != "" {
			if code.Type == pm.Response_Validated_Constraint_FIELD_REQUIRED {
				return nil, fmt.Errorf("project a compatible amount for %s.%s because Salesforce requires CurrencyIsoCode", b.resource.Object, name)
			}
			code.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			code.Reason = fmt.Sprintf("Project a compatible amount for %s.%s to use CurrencyIsoCode", b.resource.Object, name)
		}
	}
	if old != nil {
		b.keepSelectedValues(collection, old.FieldSelection.Values, configs, out)
	}
	return out, nil
}

// Flow drops forbidden values on republish. Keep them for Apply only after
// checking required fields and amounts against writable projections. Leave the
// fields the customer listed forbidden, because Flow then refuses to publish.
func (b *binding) keepSelectedValues(collection *pf.CollectionSpec, names []string, configs map[string]json.RawMessage, out map[string][]*pm.Response_Validated_Constraint) {
	for _, name := range names {
		if _, listed := configs[name]; listed {
			continue
		}
		cs := out[name]
		if len(cs) == 0 || cs[0].Type != pm.Response_Validated_Constraint_FIELD_FORBIDDEN || cs[0].FoldedField == b.key.Name {
			continue
		}
		p := collection.GetProjection(name)
		if p != nil && !p.IsRootDocumentProjection() && !isMetadata(p.Ptr) {
			cs[0].Type = pm.Response_Validated_Constraint_FIELD_OPTIONAL
		}
	}
}

// unmappedAmount names a writable amount without a usable projection. Salesforce may
// convert it when CurrencyIsoCode changes.
func (b *binding) unmappedAmount(constraints map[string][]*pm.Response_Validated_Constraint) string {
	mapped := make(map[string]bool)
	for _, cs := range constraints {
		if len(cs) != 0 && cs[0].Type != pm.Response_Validated_Constraint_FIELD_FORBIDDEN {
			mapped[cs[0].FoldedField] = true
		}
	}
	for _, f := range b.fields {
		if f.Type == "currency" && b.writable(f) && !mapped[f.Name] {
			return f.Name
		}
	}
	return ""
}

// checkCurrency refuses selected amounts if the collection has a currency code that isn't
// selected. Salesforce would store them in another currency than the collection says.
// Validate can't check this, because Flow doesn't tell it what is excluded.
func (b *binding) checkCurrency(constraints map[string][]*pm.Response_Validated_Constraint, selected map[string]bool) error {
	cs := constraints["CurrencyIsoCode"]
	i := slices.IndexFunc(b.values, func(m mappedField) bool { return m.field.Type == "currency" })
	if i < 0 || len(cs) == 0 || selected["CurrencyIsoCode"] || b.resource.MissingCurrency {
		return nil
	}
	amount := b.values[i].field.Name
	if cs[0].Type == pm.Response_Validated_Constraint_FIELD_FORBIDDEN {
		return b.currencyNotWritable(cs[0].Reason, amount)
	}
	if name := b.unmappedAmount(constraints); name != "" {
		return b.currencyNotWritable(fmt.Sprintf("Project a compatible amount for %s.%s", b.resource.Object, name), amount)
	}
	problem := fmt.Sprintf("%s.%s is selected without its currency code. Without it, %s", b.resource.Object, amount, b.withoutCurrency())
	// The code is only accepted together with every writable amount.
	names := []string{"CurrencyIsoCode"}
	for _, f := range b.fields {
		if f.Type == "currency" && b.writable(f) && !selected[f.Name] {
			names = append(names, f.Name)
		}
	}
	slices.Sort(names[1:])
	list := strings.Join(names, " and ")
	if b.createOnly("CurrencyIsoCode") {
		return fmt.Errorf("%s. Salesforce accepts the code only when it creates a record. To create records in the right currency, select %s with fields.include, but the task then stops at records that already exist. To update existing records, %s. To accept the currencies above, only set 'allow_missing_currency' to true",
			problem, list, b.updateWithoutCurrency())
	}
	return fmt.Errorf("%s. Select %s with fields.include, or set 'allow_missing_currency' to true for %s to accept this",
		problem, list, b.resource.Object)
}

// currencyNotWritable names both steps of the way out. If the code was selected before,
// Flow keeps it selected until it is excluded, so the setting alone isn't enough.
func (b *binding) currencyNotWritable(reason, amount string) error {
	if b.isLineItem() {
		reason = "Salesforce doesn't let anyone set it"
	}
	return fmt.Errorf("cannot write %s.CurrencyIsoCode, the currency of %s.%s. %s. Otherwise, exclude CurrencyIsoCode with fields.exclude and set 'allow_missing_currency' to true, or exclude it together with the amounts. Without the code, %s",
		b.resource.Object, b.resource.Object, amount, reason, b.withoutCurrency())
}

func (b *binding) isLineItem() bool {
	switch strings.ToLower(b.resource.Object) {
	case "opportunitylineitem", "quotelineitem", "orderitem":
		return true
	}
	return false
}

// withoutCurrency says which currency amounts get, as measured on a real org.
func (b *binding) withoutCurrency() string {
	switch {
	case b.isLineItem():
		return "line items use the currency of their opportunity, quote or order"
	case b.resource.UpdateOnly:
		return "records keep the currency they have"
	default:
		return "new records get the integration user's default currency and existing records keep theirs"
	}
}

func (b *binding) createOnly(name string) bool {
	f := b.fields[name]
	return f.Createable && !f.Updateable
}

// updateWithoutCurrency is the setup that updates amounts on an object whose currency code
// can only be set on create, such as PricebookEntry.
func (b *binding) updateWithoutCurrency() string {
	names := []string{"CurrencyIsoCode"}
	for _, m := range b.values {
		name := m.field.Name
		if m.field.parentKey != "" {
			name = m.field.RelationshipName + "." + m.field.parentKey
		}
		if m.field.Createable && !m.field.Updateable && name != "CurrencyIsoCode" {
			names = append(names, name)
		}
	}
	slices.Sort(names[1:])
	list := names[0]
	if last := len(names) - 1; last > 0 {
		list = strings.Join(names[:last], ", ") + " and " + names[last]
	}
	return "set 'update_only' and 'allow_missing_currency' to true and exclude " + list + " with fields.exclude. Existing records keep the currency they have, and no records are created"
}

func requiredProjection(f field, names []string, configs map[string]json.RawMessage, old *pf.MaterializationSpec_Binding) string {
	var included string
	for _, name := range names {
		if _, ok := configs[name]; ok {
			if included != "" {
				return ""
			}
			included = name
		}
	}
	if included != "" {
		return included
	}
	// A forbidden or removed projection still identifies the published mapping.
	if old != nil && f.Type == "reference" {
		for _, name := range old.FieldSelection.Values {
			if name == f.Name || (f.RelationshipName != "" && strings.HasPrefix(name, f.RelationshipName+".")) {
				return name
			}
		}
	}
	if len(names) == 1 {
		return names[0]
	}
	return ""
}

func (b *binding) selectFields(collection *pf.CollectionSpec, selection pf.FieldSelection, last *pf.MaterializationSpec) error {
	doc := collection.GetProjection(selection.Document)
	if doc == nil || !doc.IsRootDocumentProjection() || len(selection.Keys) != 1 {
		return fmt.Errorf("select the root document and one %s key for %s", b.key.keyType(), b.resource.Object)
	}
	constraints, err := b.projectionConstraints(collection, selection.Keys, selection.FieldConfigJsonMap, last)
	if err != nil {
		return err
	}
	selected := make(map[string]bool)
	for _, name := range selection.Values {
		if len(constraints[name]) == 0 {
			return fmt.Errorf("select an existing projection for %s.%s", b.resource.Object, name)
		}
		c := constraints[name][0]
		p := collection.GetProjection(name)
		if p.IsRootDocumentProjection() || isMetadata(p.Ptr) || c.FoldedField == b.key.Name {
			return fmt.Errorf("remove %s.%s from the selected values: %s", b.resource.Object, name, c.Reason)
		}
		if c.Type == pm.Response_Validated_Constraint_FIELD_FORBIDDEN {
			for _, value := range selection.Values {
				if f, _ := b.projectionField(value); c.FoldedField == "CurrencyIsoCode" && f.Type == "currency" {
					return b.currencyNotWritable(c.Reason, f.Name)
				}
			}
			return fmt.Errorf("cannot write %s.%s. %s. Restore access or correct the mapping, or exclude the field with fields.exclude", b.resource.Object, name, c.Reason)
		}
		f, _ := b.projectionField(name)
		if selected[f.Name] {
			return fmt.Errorf("map %s.%s only once", b.resource.Object, f.Name)
		}
		selected[f.Name] = true
		b.values = append(b.values, mappedField{ptr: p.Ptr, field: f})
	}
	for _, f := range b.fields {
		if b.required(f) && f.Name != b.key.Name && !selected[f.Name] {
			return fmt.Errorf("select %s.%s, which Salesforce requires on create", b.resource.Object, f.Name)
		}
		if selected["CurrencyIsoCode"] && b.writable(f) && f.Type == "currency" && !selected[f.Name] {
			return fmt.Errorf("select %s.%s along with CurrencyIsoCode to avoid converting existing amounts. Otherwise, exclude CurrencyIsoCode with fields.exclude and set 'allow_missing_currency' to true. Without the code, %s", b.resource.Object, f.Name, b.withoutCurrency())
		}
	}
	return b.checkCurrency(constraints, selected)
}

type mappedField struct {
	ptr   string
	field field
}
