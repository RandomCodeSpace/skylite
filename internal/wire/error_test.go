package wire

import (
	"errors"
	"strings"
	"testing"
	"unsafe"
)

func TestCutMessageRetention(t *testing.T) {
	sharesStart := func(a, b string) bool {
		return unsafe.StringData(a) == unsafe.StringData(b) //nolint:gosec // Only compare addresses to detect a retained prefix.
	}
	msg := strings.Repeat("x", 1<<20)
	cut := CutMessage(msg, maxErrorMessageBytes)
	if len(cut) != maxErrorMessageBytes-2 || sharesStart(cut, msg) {
		t.Fatalf("cut to %d bytes, still sharing the original allocation: %t", len(cut), sharesStart(cut, msg))
	}
	if again := CutMessage(cut, maxErrorMessageBytes); !sharesStart(again, cut) {
		t.Fatal("copied a message that already fits")
	}
}

func TestRequestErrorNameBounds(t *testing.T) {
	name := strings.Repeat("x", 1<<20)
	check := func(err error, prefix string) {
		t.Helper()
		var e *Error
		if !errors.As(err, &e) || e == nil || e.Code != CodeInvalidRequest {
			t.Fatalf("%s: expected invalid_request, got %T", prefix, err)
		}
		// Only a bounded part of the name should be formatted. All of the
		// prefix that could appear on the wire must still be there.
		want := CutMessage(prefix+name[:maxErrorMessageBytes], maxErrorMessageBytes)
		if len(e.Message) > 2*maxErrorMessageBytes || CutMessage(e.Message, maxErrorMessageBytes) != want {
			t.Errorf("%s: formatted %d bytes starting with %.32q", prefix, len(e.Message), e.Message)
		}
	}

	r, bad := Parse(KindChannel, []byte(`{"channel":"c","seq":1,"op":"ping","`+name+`":1}`), 1)
	if bad != nil {
		t.Fatal(bad)
	}
	check(r.Validate(), `unknown field "`)
	_, err := bind(t, `"named":{"`+name+`":1}`, nil)
	check(err, `no parameter is named "`)
	_, err = bind(t, `"named":{}`, []string{":" + name, "@" + name})
	check(err, "parameters @")
}
