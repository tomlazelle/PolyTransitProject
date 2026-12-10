package polytransit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

var (
	nameRE    = regexp.MustCompile(`^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$`)
	versionRE = regexp.MustCompile(`^\d+(\.\d+)+$`)
)

// ContractIdentity is "name:version" (protocol section 1).
type ContractIdentity struct{ Name, Version string }

// NewContractIdentity checks both parts.
func NewContractIdentity(name, version string) (ContractIdentity, error) {
	if !nameRE.MatchString(name) {
		return ContractIdentity{}, fmt.Errorf("invalid contract name '%s': use lowercase dotted segments, e.g. orders.order-submitted", name)
	}
	if !versionRE.MatchString(version) {
		return ContractIdentity{}, fmt.Errorf("invalid contract version '%s': use dotted numbers, e.g. 1.0", version)
	}
	return ContractIdentity{name, version}, nil
}

// ParseContract reads "name:version".
func ParseContract(text string) (ContractIdentity, error) {
	name, version, ok := strings.Cut(text, ":")
	if !ok {
		return ContractIdentity{}, fmt.Errorf("contract '%s' must be written name:version", text)
	}
	return NewContractIdentity(name, version)
}

func (i ContractIdentity) String() string { return i.Name + ":" + i.Version }

// SchemaValidator validates JSON against a JSON Schema 2020-12 contract with `format` asserted (uuid, date-time, ...).
type SchemaValidator struct{ schema *jsonschema.Schema }

// NewSchemaValidator compiles a schema document.
func NewSchemaValidator(schema []byte) (*SchemaValidator, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schema))
	if err != nil {
		return nil, fmt.Errorf("invalid JSON Schema: %w", err)
	}
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft2020)
	c.AssertFormat()
	// A private compiler and a synthetic location per contract: the schema's own $id ("name:version") is not a fetchable URL.
	const location = "polytransit:contract"
	if err := c.AddResource(location, doc); err != nil {
		return nil, fmt.Errorf("invalid JSON Schema: %w", err)
	}
	s, err := c.Compile(location)
	if err != nil {
		return nil, fmt.Errorf("invalid JSON Schema: %w", err)
	}
	return &SchemaValidator{s}, nil
}

// ValidateJSON validates raw JSON text. The error is for text that is not JSON at all.
func (v *SchemaValidator) ValidateJSON(raw []byte) ([]ValidationError, error) {
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	return v.Validate(inst), nil
}

// Validate validates a value produced by jsonschema.UnmarshalJSON.
func (v *SchemaValidator) Validate(instance any) []ValidationError {
	if v.schema == nil {
		return nil // an unvalidated contract: any JSON is acceptable
	}
	err := v.schema.Validate(instance)
	if err == nil {
		return nil
	}
	verr, ok := err.(*jsonschema.ValidationError)
	if !ok {
		return []ValidationError{{Path: "$", Message: err.Error()}}
	}
	printer := message.NewPrinter(language.English)
	var out []ValidationError
	seen := map[ValidationError]bool{}
	var walk func(e *jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if len(e.Causes) == 0 {
			item := ValidationError{Path: jsonPath(e.InstanceLocation), Message: e.ErrorKind.LocalizedString(printer)}
			if !seen[item] {
				seen[item] = true
				out = append(out, item)
			}
			return
		}
		for _, c := range e.Causes {
			walk(c)
		}
	}
	walk(verr)
	return out
}

func jsonPath(parts []string) string {
	var b strings.Builder
	b.WriteByte('$')
	for _, p := range parts {
		if _, err := strconv.Atoi(p); err == nil {
			b.WriteString("[" + p + "]")
		} else {
			b.WriteString("." + p)
		}
	}
	return b.String()
}

// NewAcceptAnyValidator returns the validator of an Unvalidated() contract: every JSON value is acceptable.
func NewAcceptAnyValidator() *SchemaValidator { return &SchemaValidator{} }

// Contract is a contract loaded from the registry.
type Contract struct {
	Identity  ContractIdentity
	Hash      string
	Validator *SchemaValidator
}

// marshalJSON writes v as compact JSON without HTML escaping, so what is validated and sent is what the caller meant.
func marshalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}
