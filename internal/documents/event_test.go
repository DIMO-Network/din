package documents_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/DIMO-Network/din/internal/convert"
	"github.com/DIMO-Network/din/internal/documents"
	dt "github.com/DIMO-Network/din/internal/documents/documentstest"
	"github.com/golang-jwt/jwt/v5"
)

// token is the token Authenticate returns for the person as the car's
// controller.
func token() *documents.Token {
	return &documents.Token{
		RegisteredClaims: jwt.RegisteredClaims{Subject: dt.Person},
		Confirmation:     &documents.Confirmation{JKT: "jkt"},
		Grants:           []documents.Grant{{Subject: dt.Car, Abilities: []string{documents.AbilityWrite}}},
	}
}

// event is a valid thing.definition document about the car, as a map so a
// case can change or drop any member.
func event() map[string]any {
	return map[string]any{
		"specversion":     "1.0",
		"id":              "6f1c1a0e-8a8b-4c1e-9c3e-2d8f2b9b7a10",
		"subject":         dt.Car,
		"type":            documents.TypeThingDefinition,
		"time":            time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano),
		"datacontenttype": "application/json",
		"data": map[string]any{
			"name":         "My F-150",
			"make":         "Ford",
			"model":        "F-150",
			"year":         2021,
			"vin":          "1FTFW1E51MFA00000",
			"definitionId": "ford_f-150_2021",
		},
	}
}

func body(t *testing.T, ev any) []byte {
	t.Helper()
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCheck_Valid(t *testing.T) {
	ev := event()
	// The caller does not choose source or producer, and din keeps no
	// signature or extension it did not check.
	ev["source"] = "did:dimo:someoneelseaaaaaaaaaaaa"
	ev["producer"] = "0x0000000000000000000000000000000000000001"
	ev["signature"] = "0xdeadbeef"
	ev["grant"] = "at://forged"

	got, err := documents.Check(token(), body(t, ev))
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if got.Source != dt.Person || got.Producer != dt.Person {
		t.Fatalf("source, producer = %q, %q; want the token's subject %q", got.Source, got.Producer, dt.Person)
	}
	if got.Subject != dt.Car || got.Type != documents.TypeThingDefinition || got.ID != ev["id"] {
		t.Fatalf("header changed: %+v", got.CloudEventHeader)
	}
	if got.Signature != "" || len(got.Extras) != 0 {
		t.Fatalf("signature %q and extras %v should be dropped", got.Signature, got.Extras)
	}
	if got.DataContentType != "application/json" {
		t.Fatalf("datacontenttype = %q", got.DataContentType)
	}
	var data map[string]any
	if err := json.Unmarshal(got.Data, &data); err != nil || data["name"] != "My F-150" {
		t.Fatalf("data = %s (%v)", got.Data, err)
	}
}

func TestCheck_ValidVariants(t *testing.T) {
	cases := map[string]func(map[string]any){
		"name only": func(ev map[string]any) {
			ev["data"] = map[string]any{"name": "Car"}
		},
		"optional members null": func(ev map[string]any) {
			ev["data"] = map[string]any{"name": "Car", "make": nil, "model": nil, "year": nil, "vin": nil, "definitionId": nil}
		},
		"name of 100 characters": func(ev map[string]any) {
			ev["data"] = map[string]any{"name": strings.Repeat("é", 100)}
		},
		"datacontenttype omitted": func(ev map[string]any) { delete(ev, "datacontenttype") },
		"VIN with an X check digit": func(ev map[string]any) {
			ev["data"].(map[string]any)["vin"] = "1M8GDM9AXKP042788"
		},
		"VIN outside North America skips the check digit": func(ev map[string]any) {
			ev["data"].(map[string]any)["vin"] = "WVWZZZ3CZWE123456"
		},
		"year bounds": func(ev map[string]any) {
			ev["data"].(map[string]any)["year"] = 1900
		},
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			ev := event()
			edit(ev)
			if _, err := documents.Check(token(), body(t, ev)); err != nil {
				t.Fatalf("Check: %v", err)
			}
		})
	}
}

// A token that is not for the event's subject, or does not hold
// documents:write on it, is a 403-class ErrForbidden.
func TestCheck_Forbidden(t *testing.T) {
	t.Run("subject is not the token's vehicle", func(t *testing.T) {
		ev := event()
		ev["subject"] = dt.OtherCar
		if _, err := documents.Check(token(), body(t, ev)); !errors.Is(err, documents.ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
	})
	t.Run("no documents:write", func(t *testing.T) {
		tok := token()
		tok.Grants = []documents.Grant{{Subject: dt.Car, Abilities: []string{"documents:read"}}}
		if _, err := documents.Check(tok, body(t, event())); !errors.Is(err, documents.ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
	})
	t.Run("documents:write on another vehicle", func(t *testing.T) {
		tok := token()
		tok.Grants = []documents.Grant{
			{Subject: dt.Car, Abilities: []string{"documents:read"}},
			{Subject: dt.OtherCar, Abilities: []string{documents.AbilityWrite}},
		}
		if _, err := documents.Check(tok, body(t, event())); !errors.Is(err, documents.ErrForbidden) {
			t.Fatalf("err = %v, want ErrForbidden", err)
		}
	})
}

// An event din cannot take is a 400-class convert.ErrValidation.
func TestCheck_Invalid(t *testing.T) {
	data := func(edit func(map[string]any)) func(map[string]any) {
		return func(ev map[string]any) { edit(ev["data"].(map[string]any)) }
	}
	cases := map[string]func(map[string]any){
		"wrong type": func(ev map[string]any) { ev["type"] = "dimo.status" },
		// Only the thing definition has an owner on the v2 path: a car's
		// controller must not write a registration or other document that apps
		// holding documents:read would take as authoritative.
		"another document type": func(ev map[string]any) {
			ev["type"] = "dimo.document.vehicle.registration"
			ev["data"] = map[string]any{"anything": true}
		},
		"another document type, base64": func(ev map[string]any) {
			ev["type"] = "dimo.document.vehicle.registration"
			ev["datacontenttype"] = "application/pdf"
			delete(ev, "data")
			ev["data_base64"] = "JVBERi0xLjQK"
		},
		"bare document prefix":  func(ev map[string]any) { ev["type"] = "dimo.document." },
		"document type invalid": func(ev map[string]any) { ev["type"] = "dimo.document.a*b" },
		"no type":               func(ev map[string]any) { delete(ev, "type") },
		"no subject":            func(ev map[string]any) { delete(ev, "subject") },
		"no specversion":        func(ev map[string]any) { delete(ev, "specversion") },
		"specversion 0.3":       func(ev map[string]any) { ev["specversion"] = "0.3" },
		"no id":                 func(ev map[string]any) { delete(ev, "id") },
		"id not a UUID":         func(ev map[string]any) { ev["id"] = "doc-1" },
		"id a UUID v1":          func(ev map[string]any) { ev["id"] = "6f1c1a0e-8a8b-1c1e-9c3e-2d8f2b9b7a10" },
		"id in braces":          func(ev map[string]any) { ev["id"] = "{6f1c1a0e-8a8b-4c1e-9c3e-2d8f2b9b7a10}" },
		"no time":               func(ev map[string]any) { delete(ev, "time") },
		"time in the future": func(ev map[string]any) {
			ev["time"] = time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339)
		},
		"datacontenttype not JSON": func(ev map[string]any) { ev["datacontenttype"] = "text/plain" },
		"base64 data":              func(ev map[string]any) { delete(ev, "data"); ev["data_base64"] = "e30=" },
		"no data":                  func(ev map[string]any) { delete(ev, "data") },
		"data not an object":       func(ev map[string]any) { ev["data"] = []any{"name"} },
		"no name":                  data(func(d map[string]any) { delete(d, "name") }),
		"name null":                data(func(d map[string]any) { d["name"] = nil }),
		"name empty":               data(func(d map[string]any) { d["name"] = "" }),
		"name blank":               data(func(d map[string]any) { d["name"] = "   " }),
		"name too long":            data(func(d map[string]any) { d["name"] = strings.Repeat("a", 101) }),
		"name not a string":        data(func(d map[string]any) { d["name"] = 7 }),
		"make not a string":        data(func(d map[string]any) { d["make"] = 7 }),
		"model not a string":       data(func(d map[string]any) { d["model"] = []string{"F-150"} }),
		"definitionId not a string": data(func(d map[string]any) {
			d["definitionId"] = map[string]any{"id": "x"}
		}),
		"year a string":          data(func(d map[string]any) { d["year"] = "2021" }),
		"year a fraction":        data(func(d map[string]any) { d["year"] = 2021.5 }),
		"year too early":         data(func(d map[string]any) { d["year"] = 1899 }),
		"year too late":          data(func(d map[string]any) { d["year"] = 2101 }),
		"VIN too short":          data(func(d map[string]any) { d["vin"] = "1FTFW1E51MFA0000" }),
		"VIN lowercase":          data(func(d map[string]any) { d["vin"] = "1ftfw1e51mfa00000" }),
		"VIN with an O":          data(func(d map[string]any) { d["vin"] = "1FTFW1E50MFO00000" }),
		"VIN bad check digit":    data(func(d map[string]any) { d["vin"] = "1FTFW1E50MFA00000" }),
		"VIN not a string":       data(func(d map[string]any) { d["vin"] = 12345678901234567 }),
		"unknown data member":    data(func(d map[string]any) { d["color"] = "blue" }),
		"subject not did:dimo":   func(ev map[string]any) { ev["subject"] = "did:erc721:137:0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF:1" },
		"subject did:dimo short": func(ev map[string]any) { ev["subject"] = "did:dimo:abc" },
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			ev := event()
			edit(ev)
			tok := token()
			// The subject checks come first; cover whatever subject the case
			// sends so each case fails on the check it names.
			if s, ok := ev["subject"].(string); ok {
				tok.Grants = append(tok.Grants, documents.Grant{Subject: s, Abilities: []string{documents.AbilityWrite}})
			}
			_, err := documents.Check(tok, body(t, ev))
			t.Log(err)
			if !errors.Is(err, convert.ErrValidation) {
				t.Fatalf("err = %v, want convert.ErrValidation", err)
			}
		})
	}
}

func TestCheck_NotAnEvent(t *testing.T) {
	for name, b := range map[string]string{
		"empty":       "",
		"not JSON":    "name=car",
		"an array":    "[" + string(body(t, event())) + "]",
		"invalid UTF": "{\"specversion\":\"1.0\",\"data\":{\"name\":\"\xff\"}}",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := documents.Check(token(), []byte(b)); !errors.Is(err, convert.ErrValidation) {
				t.Fatalf("err = %v, want convert.ErrValidation", err)
			}
		})
	}
}

func TestVINCheckDigit(t *testing.T) {
	for vin, want := range map[string]bool{
		"1HGCM82633A004352": true,
		"1M8GDM9AXKP042788": true,
		"5YJ3E1EA2KF317000": true,
		"1HGCM82634A004352": false,
		"1M8GDM9A1KP042788": false,
	} {
		if got := documents.ValidVIN(vin); got != want {
			t.Errorf("ValidVIN(%q) = %v, want %v", vin, got, want)
		}
	}
}
