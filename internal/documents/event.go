package documents

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/din/internal/convert"
	"github.com/google/uuid"
)

const (
	// TypeThingDefinition is a car's details: its name and, optionally, make,
	// model, year, VIN and device definition id. The latest one for a subject
	// is the car's current details.
	TypeThingDefinition = "dimo.document.thing.definition"
	// MaxBodyBytes caps a /v2/documents request body, the whole CloudEvent.
	MaxBodyBytes = 16 << 10
)

var (
	// documentType is the dimo.document.* family: dot-separated segments
	// with nothing a NATS subject or a reader would trip on.
	documentType = regexp.MustCompile(`^dimo\.document(\.[A-Za-z0-9_-]+)+$`)
	// didDIMO is a did:dimo DID: 24 lowercase base32 characters, as the
	// directory derives them from a genesis operation.
	didDIMO = regexp.MustCompile(`^did:dimo:[a-z2-7]{24}$`)
)

// Check checks body, one CloudEvent, against tok, a token Authenticate
// returned, and gives back the event to store: source and producer are the
// token's subject, and din keeps no signature or extension attribute it did
// not check. Errors wrap ErrForbidden when the token does not cover
// documents:write on the event's subject, or convert.ErrValidation for an
// event din does not take.
func Check(tok *Token, body []byte) (cloudevent.RawEvent, error) {
	var ev cloudevent.RawEvent
	if !json.Valid(body) || !utf8.Valid(body) {
		return ev, fmt.Errorf("%w: the body is not JSON", convert.ErrValidation)
	}
	if err := json.Unmarshal(body, &ev); err != nil {
		return ev, fmt.Errorf("%w: not a CloudEvent: %w", convert.ErrValidation, err)
	}
	if ev.Subject == "" {
		return ev, fmt.Errorf("%w: subject is required", convert.ErrValidation)
	}

	// What the token allows: documents:write on this subject.
	if !tok.Covers(ev.Subject) {
		return ev, fmt.Errorf("%w: the token is not for %s", ErrForbidden, ev.Subject)
	}
	if !tok.Holds(ev.Subject, AbilityWrite) {
		return ev, fmt.Errorf("%w: the token does not hold %s on %s", ErrForbidden, AbilityWrite, ev.Subject)
	}

	// The event.
	if !documentType.MatchString(ev.Type) {
		return ev, fmt.Errorf("%w: type %q is not a dimo.document.* type", convert.ErrValidation, ev.Type)
	}
	// Only the thing definition has an owner on this path for now: another
	// document type written by a car's controller (a registration, say) would
	// read to apps holding documents:read as if an issuer had attested it.
	if ev.Type != TypeThingDefinition {
		return ev, fmt.Errorf("%w: type %q is not accepted here; only %s", convert.ErrValidation, ev.Type, TypeThingDefinition)
	}
	if !didDIMO.MatchString(ev.Subject) {
		return ev, fmt.Errorf("%w: subject must be a did:dimo car", convert.ErrValidation)
	}
	if err := checkHeader(body, &ev); err != nil {
		return ev, err
	}
	isBase64 := ev.DataBase64 != ""
	if ev.Type == TypeThingDefinition {
		if isBase64 {
			return ev, fmt.Errorf("%w: a thing definition's data is JSON, not data_base64", convert.ErrValidation)
		}
		if err := checkThingDefinition(ev.Data); err != nil {
			return ev, fmt.Errorf("%w: %w", convert.ErrValidation, err)
		}
	} else if !isBase64 && (len(ev.Data) == 0 || string(ev.Data) == "null") {
		return ev, fmt.Errorf("%w: data is required", convert.ErrValidation)
	}

	// din, not the caller, says who wrote it.
	ev.Producer = tok.Subject
	ev.Signature = ""
	ev.Extras = nil
	if err := convert.ValidateHeadersAndSetDefaults(&ev.CloudEventHeader, tok.Subject, "", isBase64); err != nil {
		return ev, err
	}
	return ev, nil
}

// checkHeader requires what din would otherwise fill in: specversion 1.0
// (which the decoder does not read), a UUID v4 id, and a time that is not in
// the future.
func checkHeader(body []byte, ev *cloudevent.RawEvent) error {
	var wire struct {
		SpecVersion *string `json:"specversion"`
	}
	if err := json.Unmarshal(body, &wire); err != nil || wire.SpecVersion == nil || *wire.SpecVersion != "1.0" {
		return fmt.Errorf("%w: specversion must be 1.0", convert.ErrValidation)
	}
	if id, err := uuid.Parse(ev.ID); err != nil || len(ev.ID) != 36 || id.Version() != 4 || id.Variant() != uuid.RFC4122 {
		return fmt.Errorf("%w: id must be a UUID v4", convert.ErrValidation)
	}
	if ev.Time.IsZero() {
		return fmt.Errorf("%w: time is required", convert.ErrValidation)
	}
	if convert.IsFutureTimestamp(ev.Time) {
		return fmt.Errorf("%w: time %s is in the future", convert.ErrValidation, ev.Time)
	}
	return nil
}

// thingMembers are the members a thing definition's data may have.
var thingMembers = map[string]bool{"name": true, "make": true, "model": true, "year": true, "vin": true, "definitionId": true}

// checkThingDefinition checks data against
// {name: string (1–100 characters), make?: string, model?: string,
// year?: integer 1900–2100, vin?: string, definitionId?: string}.
// An optional member may be null, which reads as absent.
func checkThingDefinition(data json.RawMessage) error {
	data = bytes.TrimSpace(data)
	var members map[string]json.RawMessage
	if len(data) == 0 || data[0] != '{' || json.Unmarshal(data, &members) != nil {
		return fmt.Errorf("data must be a JSON object")
	}
	for k := range members {
		if !thingMembers[k] {
			return fmt.Errorf("data.%s is not a thing definition member", k)
		}
	}

	name, ok, err := stringMember(members, "name")
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("data.name is required")
	}
	if n := utf8.RuneCountInString(name); n < 1 || n > 100 || strings.TrimSpace(name) == "" {
		return fmt.Errorf("data.name must be 1 to 100 characters")
	}
	for _, k := range []string{"make", "model", "definitionId"} {
		if _, _, err := stringMember(members, k); err != nil {
			return err
		}
	}
	if raw, ok := members["year"]; ok && !isNull(raw) {
		year, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil || year < 1900 || year > 2100 {
			return fmt.Errorf("data.year must be an integer from 1900 to 2100")
		}
	}
	vin, ok, err := stringMember(members, "vin")
	if err != nil {
		return err
	}
	if ok && !ValidVIN(vin) {
		return fmt.Errorf("data.vin is not a valid VIN")
	}
	return nil
}

// stringMember reads an optional string member; null reads as absent.
func stringMember(members map[string]json.RawMessage, key string) (string, bool, error) {
	raw, ok := members[key]
	if !ok || isNull(raw) {
		return "", false, nil
	}
	var s string
	if raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		return "", false, fmt.Errorf("data.%s must be a string", key)
	}
	return s, true, nil
}

func isNull(raw json.RawMessage) bool { return string(raw) == "null" }

// vinValues and vinWeights are ISO 3779's check digit transliteration and
// position weights.
var (
	vinValues = map[byte]int{
		'A': 1, 'B': 2, 'C': 3, 'D': 4, 'E': 5, 'F': 6, 'G': 7, 'H': 8,
		'J': 1, 'K': 2, 'L': 3, 'M': 4, 'N': 5, 'P': 7, 'R': 9,
		'S': 2, 'T': 3, 'U': 4, 'V': 5, 'W': 6, 'X': 7, 'Y': 8, 'Z': 9,
	}
	vinWeights = [17]int{8, 7, 6, 5, 4, 3, 2, 10, 0, 9, 8, 7, 6, 5, 4, 3, 2}
)

// ValidVIN reports whether vin is 17 characters of digits and capitals other
// than I, O and Q, with a correct check digit (the ninth character) when the
// VIN is North American, its first character 1 to 5: the region whose VINs
// carry one.
func ValidVIN(vin string) bool {
	if len(vin) != 17 {
		return false
	}
	sum := 0
	for i := 0; i < len(vin); i++ {
		c := vin[i]
		v, ok := vinValues[c]
		if c >= '0' && c <= '9' {
			v, ok = int(c-'0'), true
		}
		if !ok {
			return false
		}
		sum += v * vinWeights[i]
	}
	if vin[0] < '1' || vin[0] > '5' {
		return true
	}
	want := byte('0' + sum%11)
	if sum%11 == 10 {
		want = 'X'
	}
	return vin[8] == want
}
