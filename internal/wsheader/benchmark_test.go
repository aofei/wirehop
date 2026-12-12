package wsheader

import (
	"bytes"
	"net/http"
	"net/url"
	"testing"

	"github.com/aofei/wirehop/internal/protocol"
)

func BenchmarkAdmission(b *testing.B) {
	for _, tt := range []struct {
		name string
		mode protocol.HelloMode
	}{
		{name: "Create", mode: protocol.HelloCreate},
		{name: "Join", mode: protocol.HelloJoin},
	} {
		b.Run(tt.name, func(b *testing.B) {
			hello := admissionHello(tt.mode)
			hello.UnixSeconds = 1_700_000_000
			key := []byte("benchmark authentication key")
			request := &http.Request{
				Method: http.MethodGet,
				URL:    &url.URL{Path: "/_wirehop"},
			}
			b.ReportAllocs()
			for b.Loop() {
				headers, err := Headers(request.URL.Path, hello, key)
				if err != nil {
					b.Fatal(err)
				}
				request.Header = headers
				parsed, err := Parse(request)
				if err != nil {
					b.Fatal(err)
				}
				if err := Verify(request, parsed, key); err != nil {
					b.Fatal(err)
				}
			}
			var encoded bytes.Buffer
			if err := request.Header.Write(&encoded); err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(encoded.Len()), "header-bytes/op")
		})
	}
}
