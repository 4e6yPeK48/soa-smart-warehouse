package apidocs

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"soa-smart-warehouse/internal/events"
)

func TestSwaggerUsesLocalAssetsAndValidRequests(t *testing.T) {
	mux := http.NewServeMux()
	Register(mux)
	for _, asset := range []struct{ path, mediaType string }{
		{"/swagger/", "text/html"},
		{"/swagger/swagger-ui.css", "text/css"},
		{"/swagger/swagger-ui-bundle.js", "text/javascript"},
	} {
		result := httptest.NewRecorder()
		mux.ServeHTTP(result, httptest.NewRequest(http.MethodGet, asset.path, nil))
		if result.Code != http.StatusOK || !strings.HasPrefix(result.Header().Get("Content-Type"), asset.mediaType) {
			t.Fatalf("%s returned %d and %s", asset.path, result.Code, result.Header().Get("Content-Type"))
		}
		if asset.path == "/swagger/" && !bytes.Contains(result.Body.Bytes(), []byte(`url: "/openapi.json"`)) {
			t.Fatal("Swagger UI must load the same-origin OpenAPI document")
		}
	}

	result := httptest.NewRecorder()
	mux.ServeHTTP(result, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	if result.Code != http.StatusOK || !strings.HasPrefix(result.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("OpenAPI: HTTP %d %s", result.Code, result.Header().Get("Content-Type"))
	}
	var document struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					MaxLength   int
					Description string
				}
			}
		}
		Paths map[string]map[string]struct {
			RequestBody struct {
				Content map[string]struct {
					Examples map[string]struct{ Value json.RawMessage }
				}
			}
		}
	}
	if err := json.Unmarshal(result.Body.Bytes(), &document); err != nil {
		t.Fatal(err)
	}
	for name, schema := range document.Components.Schemas {
		for field, property := range schema.Properties {
			if property.MaxLength == 64 && !strings.Contains(property.Description, "64 UTF-8 bytes") {
				t.Errorf("%s.%s does not document the UTF-8 byte limit", name, field)
			}
		}
	}
	examples := document.Paths["/v1/events"]["post"].RequestBody.Content["application/json"].Examples
	versions := make(map[int]bool)
	kinds := make(map[string]bool)
	var invalidShipment bool
	for name, example := range examples {
		event, err := events.ReadJSON(bytes.NewReader(example.Value))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		kinds[event.Type] = true
		if event.Type == events.ProductReceived {
			versions[event.SchemaVersion] = true
		}
		invalidShipment = invalidShipment || (event.Type == events.ProductShipped && event.Quantity == -5)
	}
	if len(kinds) != len(events.Types) || !versions[1] || !versions[2] || !invalidShipment {
		t.Fatalf("examples covered kinds=%v, received versions=%v, invalid shipment=%t", kinds, versions, invalidShipment)
	}
}
