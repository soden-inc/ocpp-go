package ocpp2_test

// Schema conformance check for all OCPP 2.0.1 message definitions.
//
// The test reads the official OCPP 2.0.1 JSON schemas (published by the Open Charge Alliance, not
// part of this repository) from the directory named by the OCPP201_SCHEMA_DIR environment variable
// and is skipped when the variable is unset. For every request and response type it generates
// schema-valid instances (required fields only, all fields set, boundary lengths and sizes, every
// enum value, zero values) and checks decode -> validate -> encode -> schema-validate and a
// field-for-field round trip. It also generates schema-invalid instances and checks that they are
// rejected, walks the Go types for JSON names that the schema does not define and checks that every
// enum constant declared in the package is allowed by the schema.
//
// Deviations that are known and intentionally not changed are listed in testdata/schema_deviations.txt.
// The test fails on any deviation not in that list and on list entries that no longer occur.

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/ioutil"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lorenzodonini/ocpp-go/ocpp"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/authorization"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/availability"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/data"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/diagnostics"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/display"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/firmware"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/iso15118"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/localauth"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/meter"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/provisioning"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/remotecontrol"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/reservation"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/security"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/smartcharging"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/tariffcost"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/transactions"
	"github.com/lorenzodonini/ocpp-go/ocpp2.0.1/types"
)

const schemaDirEnv = "OCPP201_SCHEMA_DIR"

// ---------------------------------------------------------------------------------------------
// Minimal JSON schema model (the subset of draft-06 used by the OCPP 2.0.1 schemas).

type jsonSchema struct {
	Ref                  string                 `json:"$ref"`
	Type                 string                 `json:"type"`
	Properties           map[string]*jsonSchema `json:"properties"`
	Required             []string               `json:"required"`
	Enum                 []string               `json:"enum"`
	MaxLength            *int                   `json:"maxLength"`
	MinItems             *int                   `json:"minItems"`
	MaxItems             *int                   `json:"maxItems"`
	Minimum              *float64               `json:"minimum"`
	Maximum              *float64               `json:"maximum"`
	Items                *jsonSchema            `json:"items"`
	Format               string                 `json:"format"`
	AdditionalProperties *bool                  `json:"additionalProperties"`
	Definitions          map[string]*jsonSchema `json:"definitions"`
}

type schemaDoc struct {
	name string
	root *jsonSchema
}

func (d *schemaDoc) resolve(s *jsonSchema) *jsonSchema {
	for s != nil && s.Ref != "" {
		s = d.root.Definitions[strings.TrimPrefix(s.Ref, "#/definitions/")]
	}
	return s
}

func (s *jsonSchema) isRequired(name string) bool {
	for _, r := range s.Required {
		if r == name {
			return true
		}
	}
	return false
}

func sortedKeys(m map[string]*jsonSchema) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

const schemaTimestamp = "2026-01-02T03:04:05Z"

// validate returns the first schema violation in v, or "" if v is valid.
func (d *schemaDoc) validate(s *jsonSchema, v interface{}, path string) string {
	s = d.resolve(s)
	switch s.Type {
	case "object":
		obj, ok := v.(map[string]interface{})
		if !ok {
			return fmt.Sprintf("%v: expected object, got %T", path, v)
		}
		for _, r := range s.Required {
			if _, ok := obj[r]; !ok {
				return fmt.Sprintf("%v: required property missing", joinPath(path, r))
			}
		}
		keys := make([]string, 0, len(obj))
		for k := range obj {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			p, ok := s.Properties[k]
			if !ok {
				if s.AdditionalProperties != nil && !*s.AdditionalProperties {
					return fmt.Sprintf("%v: property not defined by the schema", joinPath(path, k))
				}
				continue
			}
			if msg := d.validate(p, obj[k], joinPath(path, k)); msg != "" {
				return msg
			}
		}
	case "array":
		arr, ok := v.([]interface{})
		if !ok {
			return fmt.Sprintf("%v: expected array, got %T", path, v)
		}
		if s.MinItems != nil && len(arr) < *s.MinItems {
			return fmt.Sprintf("%v: %v items, minItems %v", path, len(arr), *s.MinItems)
		}
		if s.MaxItems != nil && len(arr) > *s.MaxItems {
			return fmt.Sprintf("%v: %v items, maxItems %v", path, len(arr), *s.MaxItems)
		}
		for _, e := range arr {
			if msg := d.validate(s.Items, e, path+"[]"); msg != "" {
				return msg
			}
		}
	case "string":
		str, ok := v.(string)
		if !ok {
			return fmt.Sprintf("%v: expected string, got %T", path, v)
		}
		if s.MaxLength != nil && len([]rune(str)) > *s.MaxLength {
			return fmt.Sprintf("%v: length %v, maxLength %v", path, len([]rune(str)), *s.MaxLength)
		}
		if len(s.Enum) > 0 && !containsString(s.Enum, str) {
			return fmt.Sprintf("%v: %q not in enum", path, str)
		}
		if s.Format == "date-time" {
			if _, err := time.Parse(time.RFC3339, str); err != nil {
				return fmt.Sprintf("%v: %q is not a date-time", path, str)
			}
		}
	case "integer", "number":
		f, ok := v.(float64)
		if !ok {
			return fmt.Sprintf("%v: expected number, got %T", path, v)
		}
		if s.Type == "integer" && f != math.Trunc(f) {
			return fmt.Sprintf("%v: %v is not an integer", path, f)
		}
		if s.Minimum != nil && f < *s.Minimum {
			return fmt.Sprintf("%v: %v below minimum %v", path, f, *s.Minimum)
		}
		if s.Maximum != nil && f > *s.Maximum {
			return fmt.Sprintf("%v: %v above maximum %v", path, f, *s.Maximum)
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			return fmt.Sprintf("%v: expected boolean, got %T", path, v)
		}
	}
	return ""
}

func containsString(list []string, s string) bool {
	for _, e := range list {
		if e == s {
			return true
		}
	}
	return false
}

func joinPath(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

// ---------------------------------------------------------------------------------------------
// Instance generation.

type genMode int

const (
	genMinimal genMode = iota // required properties only, typical values
	genMaximal                // all properties except customData, maximum string lengths
)

type genOptions struct {
	mode genMode
	// overrides replaces the value generated at a path ("a.b[].c"). A nil value removes the property.
	overrides map[string]interface{}
	// arrayLen forces the number of elements of the array at a path.
	arrayLen map[string]int
}

func (d *schemaDoc) generate(s *jsonSchema, path string, opt *genOptions) interface{} {
	s = d.resolve(s)
	if v, ok := opt.overrides[path]; ok && v != nil && path != "" {
		return v
	}
	switch s.Type {
	case "object":
		obj := map[string]interface{}{}
		for _, k := range sortedKeys(s.Properties) {
			p := joinPath(path, k)
			if v, ok := opt.overrides[p]; ok {
				if v != nil {
					obj[k] = v
				}
				continue
			}
			if k == "customData" {
				continue
			}
			_, forced := opt.arrayLen[p]
			include := s.isRequired(k) || opt.mode == genMaximal || forced || opt.forcesBelow(p)
			if include {
				obj[k] = d.generate(s.Properties[k], p, opt)
			}
		}
		return obj
	case "array":
		n := 1
		if s.MinItems != nil && n < *s.MinItems {
			n = *s.MinItems
		}
		if opt.mode == genMaximal && s.MaxItems != nil && *s.MaxItems <= 4 {
			n = *s.MaxItems
		} else if opt.mode == genMaximal && n < 2 {
			n = 2
		}
		if l, ok := opt.arrayLen[path]; ok {
			n = l
		}
		arr := make([]interface{}, n)
		for i := range arr {
			arr[i] = d.generate(s.Items, path+"[]", opt)
		}
		return arr
	case "string":
		if len(s.Enum) > 0 {
			if opt.mode == genMaximal {
				return s.Enum[len(s.Enum)-1]
			}
			return s.Enum[0]
		}
		if s.Format == "date-time" {
			return schemaTimestamp
		}
		if opt.mode == genMaximal {
			if s.MaxLength != nil {
				return strings.Repeat("a", *s.MaxLength)
			}
			return "abcdefghijklmnopqrstuvwxyz"
		}
		return "a"
	case "integer", "number":
		f := 1.0
		if opt.mode == genMaximal {
			f = 3 // inside the value ranges some field descriptions give (e.g. -3..3, 1..3)
		}
		if s.Type == "number" {
			f += 0.5
		}
		if s.Minimum != nil && f < *s.Minimum {
			f = *s.Minimum
		}
		if s.Maximum != nil && f > *s.Maximum {
			f = *s.Maximum
		}
		return f
	case "boolean":
		return true
	case "":
		// no type constraint (DataTransfer data): any JSON value
		if opt.mode == genMaximal {
			return map[string]interface{}{"key": []interface{}{1.5, "x", true}}
		}
		return "a"
	}
	panic(fmt.Sprintf("%v: unsupported schema type %q at %v", d.name, s.Type, path))
}

// forcesBelow reports whether an override or array length targets a path below p,
// so that optional parents of overridden properties are generated.
func (opt *genOptions) forcesBelow(p string) bool {
	for k := range opt.overrides {
		if strings.HasPrefix(k, p+".") || strings.HasPrefix(k, p+"[]") {
			return true
		}
	}
	for k := range opt.arrayLen {
		if strings.HasPrefix(k, p+".") || strings.HasPrefix(k, p+"[]") {
			return true
		}
	}
	return false
}

// schemaPath is a location in the schema with its (resolved) node and whether it is required in its parent.
type schemaPath struct {
	path     string
	node     *jsonSchema
	required bool
}

func (d *schemaDoc) walk(s *jsonSchema, path string, required bool, out *[]schemaPath, depth int) {
	s = d.resolve(s)
	if depth > 12 {
		return
	}
	if path != "" {
		*out = append(*out, schemaPath{path: path, node: s, required: required})
	}
	switch s.Type {
	case "object":
		for _, k := range sortedKeys(s.Properties) {
			if k == "customData" {
				continue
			}
			d.walk(s.Properties[k], joinPath(path, k), s.isRequired(k), out, depth+1)
		}
	case "array":
		d.walk(s.Items, path+"[]", true, out, depth+1)
	}
}

// ---------------------------------------------------------------------------------------------
// Round trip through the library.

type messageUnderTest struct {
	name   string // schema name, e.g. "AuthorizeRequest"
	goType reflect.Type
	doc    *schemaDoc
	// minimalRejection is the reason the minimal instance was rejected, if it was.
	minimalRejection string
}

// decodeValidate mirrors what ocppj does with an incoming payload: decode into the message type
// and validate it. It returns the decoded value and a non-empty reason on rejection.
func (m *messageUnderTest) decodeValidate(instance interface{}) (interface{}, string) {
	raw, err := json.Marshal(instance)
	if err != nil {
		panic(err)
	}
	value := reflect.New(m.goType).Interface()
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, "decode: " + err.Error()
	}
	if err := types.Validate.Struct(value); err != nil {
		return nil, "validate: " + strings.ReplaceAll(err.Error(), "\n", "; ")
	}
	return value, ""
}

func encodeToGeneric(v interface{}) interface{} {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	var out interface{}
	if err := json.Unmarshal(raw, &out); err != nil {
		panic(err)
	}
	return out
}

// diffValues lists the differences between the sent instance and the re-encoded value.
func diffValues(sent, got interface{}, path string, out *[]string) {
	switch s := sent.(type) {
	case map[string]interface{}:
		g, ok := got.(map[string]interface{})
		if !ok {
			*out = append(*out, fmt.Sprintf("changed %v", path))
			return
		}
		for _, k := range sortedMapKeys(s) {
			gv, ok := g[k]
			if !ok {
				*out = append(*out, fmt.Sprintf("dropped %v", joinPath(path, k)))
				continue
			}
			diffValues(s[k], gv, joinPath(path, k), out)
		}
		for _, k := range sortedMapKeys(g) {
			if _, ok := s[k]; !ok {
				*out = append(*out, fmt.Sprintf("added %v", joinPath(path, k)))
			}
		}
	case []interface{}:
		g, ok := got.([]interface{})
		if !ok || len(g) != len(s) {
			*out = append(*out, fmt.Sprintf("changed %v", path))
			return
		}
		before := len(*out)
		for i := range s {
			diffValues(s[i], g[i], path+"[]", out)
			if len(*out) > before {
				return // report the first element only
			}
		}
	case string:
		g, ok := got.(string)
		if ok && g == s {
			return
		}
		if ok {
			t1, err1 := time.Parse(time.RFC3339, s)
			t2, err2 := time.Parse(time.RFC3339, g)
			if err1 == nil && err2 == nil && t1.Equal(t2) {
				return
			}
		}
		*out = append(*out, fmt.Sprintf("changed %v", path))
	default:
		if !reflect.DeepEqual(sent, got) {
			*out = append(*out, fmt.Sprintf("changed %v", path))
		}
	}
}

func sortedMapKeys(m map[string]interface{}) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ---------------------------------------------------------------------------------------------
// Deviation collection.

type deviationSet map[string]string // key -> detail

func (ds deviationSet) add(key, detail string) {
	if _, ok := ds[key]; !ok {
		ds[key] = detail
	}
}

// checkValid runs a schema-valid instance through the library and records deviations under the label.
func (m *messageUnderTest) checkValid(t *testing.T, ds deviationSet, label string, instance interface{}) {
	root := m.doc.root
	if msg := m.doc.validate(root, instance, ""); msg != "" {
		t.Fatalf("%v %v: generated instance is not schema-valid: %v", m.name, label, msg)
	}
	value, reason := m.decodeValidate(instance)
	if label == "minimal" {
		m.minimalRejection = reason
	}
	if reason != "" {
		if label == "minimal" || reason != m.minimalRejection {
			ds.add(fmt.Sprintf("%v: rejects valid %v", m.name, label), reason)
		}
		return
	}
	encoded := encodeToGeneric(value)
	if msg := m.doc.validate(root, encoded, ""); msg != "" {
		ds.add(fmt.Sprintf("%v: sends invalid: %v", m.name, msg), label)
	}
	var diffs []string
	diffValues(instance, encoded, "", &diffs)
	for _, d := range diffs {
		if strings.HasSuffix(label, " zero") && d == "dropped "+strings.TrimSuffix(label, " zero") {
			// an optional property set to its zero value is omitted (non-pointer field with omitempty)
			d = "omits zero-valued optional " + strings.TrimSuffix(label, " zero")
		}
		ds.add(fmt.Sprintf("%v: %v", m.name, d), label)
	}
}

// checkInvalid runs a schema-invalid instance through the library and records it if accepted.
func (m *messageUnderTest) checkInvalid(t *testing.T, ds deviationSet, label string, instance interface{}) {
	if msg := m.doc.validate(m.doc.root, instance, ""); msg == "" {
		t.Fatalf("%v %v: generated instance is unexpectedly schema-valid", m.name, label)
	}
	if _, reason := m.decodeValidate(instance); reason == "" {
		ds.add(fmt.Sprintf("%v: accepts invalid %v", m.name, label), "")
	}
}

func (m *messageUnderTest) run(t *testing.T, ds deviationSet) {
	doc := m.doc
	root := doc.root
	m.checkValid(t, ds, "minimal", doc.generate(root, "", &genOptions{mode: genMinimal}))
	m.checkValid(t, ds, "maximal", doc.generate(root, "", &genOptions{mode: genMaximal}))
	// customData is allowed on every object; check the top level only.
	withCustomData := doc.generate(root, "", &genOptions{mode: genMinimal}).(map[string]interface{})
	withCustomData["customData"] = map[string]interface{}{"vendorId": "com.example", "extra": "x"}
	m.checkValid(t, ds, "customData", withCustomData)

	var paths []schemaPath
	doc.walk(root, "", true, &paths, 0)
	for _, p := range paths {
		n := p.node
		// zero values: empty strings and arrays, zero (or minimum) numbers, false
		var zero interface{}
		switch {
		case n.Type == "string" && len(n.Enum) == 0 && n.Format == "":
			zero = ""
		case n.Type == "integer" || n.Type == "number":
			zero = 0.0
			if n.Minimum != nil {
				zero = *n.Minimum
			}
		case n.Type == "boolean":
			zero = false
		case n.Type == "array" && (n.MinItems == nil || *n.MinItems == 0):
			zero = []interface{}{}
		}
		if zero != nil {
			inst := doc.generate(root, "", &genOptions{mode: genMinimal, overrides: map[string]interface{}{p.path: zero}})
			m.checkValid(t, ds, fmt.Sprintf("%v zero", p.path), inst)
		}
		switch n.Type {
		case "string":
			for _, e := range n.Enum {
				inst := doc.generate(root, "", &genOptions{mode: genMinimal, overrides: map[string]interface{}{p.path: e}})
				m.checkValid(t, ds, fmt.Sprintf("%v=%v", p.path, e), inst)
			}
			if n.MaxLength != nil && len(n.Enum) == 0 && n.Format == "" {
				inst := doc.generate(root, "", &genOptions{mode: genMinimal, overrides: map[string]interface{}{p.path: strings.Repeat("a", *n.MaxLength)}})
				m.checkValid(t, ds, fmt.Sprintf("%v maxLength", p.path), inst)
				inst = doc.generate(root, "", &genOptions{mode: genMinimal, overrides: map[string]interface{}{p.path: strings.Repeat("a", *n.MaxLength+1)}})
				m.checkInvalid(t, ds, fmt.Sprintf("%v maxLength+1", p.path), inst)
			}
			if len(n.Enum) > 0 {
				inst := doc.generate(root, "", &genOptions{mode: genMinimal, overrides: map[string]interface{}{p.path: "NotAnEnumValue"}})
				m.checkInvalid(t, ds, fmt.Sprintf("%v not in enum", p.path), inst)
			}
		case "array":
			if n.MaxItems != nil {
				inst := doc.generate(root, "", &genOptions{mode: genMinimal, arrayLen: map[string]int{p.path: *n.MaxItems}})
				m.checkValid(t, ds, fmt.Sprintf("%v maxItems", p.path), inst)
				inst = doc.generate(root, "", &genOptions{mode: genMinimal, arrayLen: map[string]int{p.path: *n.MaxItems + 1}})
				m.checkInvalid(t, ds, fmt.Sprintf("%v maxItems+1", p.path), inst)
			}
			if n.MinItems != nil && *n.MinItems > 0 {
				inst := doc.generate(root, "", &genOptions{mode: genMinimal, arrayLen: map[string]int{p.path: *n.MinItems - 1}})
				m.checkInvalid(t, ds, fmt.Sprintf("%v minItems-1", p.path), inst)
			}
		case "integer", "number":
			if n.Minimum != nil {
				inst := doc.generate(root, "", &genOptions{mode: genMinimal, overrides: map[string]interface{}{p.path: *n.Minimum - 1}})
				m.checkInvalid(t, ds, fmt.Sprintf("%v below minimum", p.path), inst)
			}
			if n.Maximum != nil {
				inst := doc.generate(root, "", &genOptions{mode: genMinimal, overrides: map[string]interface{}{p.path: *n.Maximum + 1}})
				m.checkInvalid(t, ds, fmt.Sprintf("%v above maximum", p.path), inst)
			}
		}
		// A required property that is missing must be rejected. Optional ancestors are generated
		// because the override targets a path below them.
		if p.required && !strings.HasSuffix(p.path, "[]") {
			inst := doc.generate(root, "", &genOptions{mode: genMinimal, overrides: map[string]interface{}{p.path: nil}})
			if msg := doc.validate(root, inst, ""); msg != "" {
				m.checkInvalid(t, ds, fmt.Sprintf("%v missing", p.path), inst)
			}
		}
	}
	m.checkGoType(ds)
}

// checkGoType walks the Go type along the schema and records JSON field names the schema does not define.
func (m *messageUnderTest) checkGoType(ds deviationSet) {
	var walk func(t reflect.Type, s *jsonSchema, path string, depth int)
	walk = func(t reflect.Type, s *jsonSchema, path string, depth int) {
		s = m.doc.resolve(s)
		for t.Kind() == reflect.Ptr || t.Kind() == reflect.Slice {
			t = t.Elem()
		}
		if depth > 12 || t.Kind() != reflect.Struct || t == reflect.TypeOf(types.DateTime{}) || t == reflect.TypeOf(types.CustomData{}) {
			return
		}
		if s.Type == "array" {
			s = m.doc.resolve(s.Items)
		}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			name := strings.Split(f.Tag.Get("json"), ",")[0]
			if name == "-" || f.PkgPath != "" {
				continue
			}
			if name == "" {
				name = f.Name
			}
			p, ok := s.Properties[name]
			if !ok {
				ds.add(fmt.Sprintf("%v: field %v not defined by the schema", m.name, joinPath(path, name)), f.Type.String())
				continue
			}
			if s.isRequired(name) && (f.Type.Kind() == reflect.Ptr || strings.Contains(f.Tag.Get("json"), ",omitempty")) {
				// a message built without this field is sent without a required property
				ds.add(fmt.Sprintf("%v: may omit required %v", m.name, joinPath(path, name)), f.Type.String())
			}
			walk(f.Type, p, joinPath(path, name), depth+1)
		}
	}
	walk(m.goType, m.doc.root, "", 0)
}

// collectEnumTypes maps Go string types used by fields to the enum values the schema allows for them.
func (m *messageUnderTest) collectEnumTypes(out map[reflect.Type]map[string]string) {
	var walk func(t reflect.Type, s *jsonSchema, path string, depth int)
	walk = func(t reflect.Type, s *jsonSchema, path string, depth int) {
		s = m.doc.resolve(s)
		for t.Kind() == reflect.Ptr || t.Kind() == reflect.Slice {
			t = t.Elem()
			if s.Type == "array" {
				s = m.doc.resolve(s.Items)
			}
		}
		if depth > 12 {
			return
		}
		if t.Kind() == reflect.String && t.Name() != "string" && len(s.Enum) > 0 {
			if out[t] == nil {
				out[t] = map[string]string{}
			}
			for _, e := range s.Enum {
				out[t][e] = m.name + "." + path
			}
			return
		}
		if t.Kind() != reflect.Struct || t == reflect.TypeOf(types.DateTime{}) {
			return
		}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			name := strings.Split(f.Tag.Get("json"), ",")[0]
			if p, ok := s.Properties[name]; ok {
				walk(f.Type, p, joinPath(path, name), depth+1)
			}
		}
	}
	walk(m.goType, m.doc.root, "", 0)
}

// declaredStringConstants parses the package sources and returns the typed string constants per
// "<package dir>.<type name>".
func declaredStringConstants(t *testing.T) map[string]map[string]string {
	result := map[string]map[string]string{}
	dirs, err := filepath.Glob("*")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range dirs {
		if fi, err := os.Stat(dir); err != nil || !fi.IsDir() {
			continue
		}
		fset := token.NewFileSet()
		pkgs, err := parser.ParseDir(fset, dir, func(fi os.FileInfo) bool { return !strings.HasSuffix(fi.Name(), "_test.go") }, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, pkg := range pkgs {
			for _, file := range pkg.Files {
				for _, decl := range file.Decls {
					gd, ok := decl.(*ast.GenDecl)
					if !ok || gd.Tok != token.CONST {
						continue
					}
					for _, spec := range gd.Specs {
						vs := spec.(*ast.ValueSpec)
						ident, ok := vs.Type.(*ast.Ident)
						if !ok {
							continue
						}
						for i, name := range vs.Names {
							if i >= len(vs.Values) || !name.IsExported() {
								continue
							}
							lit, ok := vs.Values[i].(*ast.BasicLit)
							if !ok || lit.Kind != token.STRING {
								continue
							}
							value, _ := strconv.Unquote(lit.Value)
							key := dir + "." + ident.Name
							if result[key] == nil {
								result[key] = map[string]string{}
							}
							result[key][name.Name] = value
						}
					}
				}
			}
		}
	}
	return result
}

func allProfiles() []*ocpp.Profile {
	return []*ocpp.Profile{authorization.Profile, availability.Profile, data.Profile, diagnostics.Profile, display.Profile, firmware.Profile, iso15118.Profile, localauth.Profile, meter.Profile, provisioning.Profile, remotecontrol.Profile, reservation.Profile, security.Profile, smartcharging.Profile, tariffcost.Profile, transactions.Profile}
}

func loadSchema(t *testing.T, dir, name string) *schemaDoc {
	raw, err := ioutil.ReadFile(filepath.Join(dir, name+".json"))
	if err != nil {
		t.Fatalf("schema %v: %v", name, err)
	}
	var root jsonSchema
	if err := json.Unmarshal(raw, &root); err != nil {
		t.Fatalf("schema %v: %v", name, err)
	}
	return &schemaDoc{name: name, root: &root}
}

func TestMessagesConformToOfficialSchemas(t *testing.T) {
	dir := os.Getenv(schemaDirEnv)
	if dir == "" {
		t.Skipf("set %v to the directory holding the official OCPP 2.0.1 JSON schemas (*Request.json, *Response.json)", schemaDirEnv)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no schemas in %v: %v", dir, err)
	}
	schemaNames := map[string]bool{}
	for _, f := range files {
		schemaNames[strings.TrimSuffix(filepath.Base(f), ".json")] = true
	}
	var messages []*messageUnderTest
	for _, profile := range allProfiles() {
		for name, feature := range profile.Features {
			for suffix, goType := range map[string]reflect.Type{"Request": feature.GetRequestType(), "Response": feature.GetResponseType()} {
				schemaName := name + suffix
				if !schemaNames[schemaName] {
					t.Errorf("no official schema for %v (%v)", schemaName, goType)
					continue
				}
				delete(schemaNames, schemaName)
				messages = append(messages, &messageUnderTest{name: schemaName, goType: goType, doc: loadSchema(t, dir, schemaName)})
			}
		}
	}
	for name := range schemaNames {
		t.Errorf("official schema %v has no message type", name)
	}
	sort.Slice(messages, func(i, j int) bool { return messages[i].name < messages[j].name })

	ds := deviationSet{}
	enumTypes := map[reflect.Type]map[string]string{}
	for _, m := range messages {
		m.run(t, ds)
		m.collectEnumTypes(enumTypes)
	}
	// Every declared constant of a Go enum type must be a value the schema allows for that type.
	constants := declaredStringConstants(t)
	for goType, allowed := range enumTypes {
		key := filepath.Base(goType.PkgPath()) + "." + goType.Name()
		for constName, value := range constants[key] {
			if _, ok := allowed[value]; !ok {
				ds.add(fmt.Sprintf("constant %v.%v = %q is not a schema value", filepath.Base(goType.PkgPath()), constName, value), "")
			}
		}
	}

	keys := make([]string, 0, len(ds))
	for k := range ds {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if out := os.Getenv("OCPP201_SCHEMA_REPORT"); out != "" {
		var b strings.Builder
		for _, k := range keys {
			fmt.Fprintf(&b, "%v\t%v\n", k, ds[k])
		}
		_ = ioutil.WriteFile(out, []byte(b.String()), 0644)
	}
	known := loadKnownSchemaDeviations(t)
	for _, k := range keys {
		if !known[k] {
			t.Errorf("%v (%v)", k, ds[k])
		}
	}
	for k := range known {
		if _, ok := ds[k]; !ok {
			t.Errorf("listed deviation no longer occurs, remove it from testdata/schema_deviations.txt: %v", k)
		}
	}
}

// loadKnownSchemaDeviations reads testdata/schema_deviations.txt: one deviation per line, # starts a comment.
func loadKnownSchemaDeviations(t *testing.T) map[string]bool {
	raw, err := ioutil.ReadFile(filepath.Join("testdata", "schema_deviations.txt"))
	if err != nil {
		t.Fatal(err)
	}
	known := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			known[line] = true
		}
	}
	return known
}
