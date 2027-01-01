package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/VictoriaMetrics/VictoriaLogs/lib/logstorage"
)

func TestWriteJSONObjectPreservesBackslashes(t *testing.T) {
	fields := []logstorage.Field{
		{Name: `key\u0026<&>`, Value: `value\u003c\u003e\u0026 <&>`},
	}

	f := func(mode outputMode, want string) {
		t.Helper()

		var b bytes.Buffer
		if err := getOutputFormatter(mode)(&b, fields); err != nil {
			t.Fatalf("cannot format JSON: %s", err)
		}
		if got := b.String(); got != want {
			t.Fatalf("unexpected formatted JSON; got %q; want %q", got, want)
		}

		var decoded map[string]string
		if err := json.Unmarshal(b.Bytes(), &decoded); err != nil {
			t.Fatalf("cannot decode formatted JSON: %s", err)
		}
		wantDecoded := map[string]string{fields[0].Name: fields[0].Value}
		if !reflect.DeepEqual(decoded, wantDecoded) {
			t.Fatalf("unexpected decoded JSON; got %q; want %q", decoded, wantDecoded)
		}
	}

	f(outputModeJSONSingleline, "{\"key\\\\u0026<&>\":\"value\\\\u003c\\\\u003e\\\\u0026 <&>\"}\n")
	f(outputModeJSONMultiline, "{\n  \"key\\\\u0026<&>\": \"value\\\\u003c\\\\u003e\\\\u0026 <&>\"\n}\n")
}
