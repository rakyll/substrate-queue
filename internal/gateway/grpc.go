package gateway

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
)

// isGRPC reports whether r is a gRPC call.
func isGRPC(r *http.Request) bool {
	ct := r.Header.Get("Content-Type")
	return r.ProtoMajor == 2 && (ct == "application/grpc" || strings.HasPrefix(ct, "application/grpc+") || strings.HasPrefix(ct, "application/grpc;"))
}

// grpcCode is the gRPC status a client gets where an HTTP client would get
// the given HTTP status.
func grpcCode(httpStatus int) codes.Code {
	switch httpStatus {
	case http.StatusBadRequest:
		return codes.InvalidArgument
	case http.StatusNotFound:
		return codes.NotFound
	case http.StatusConflict:
		return codes.Aborted
	case http.StatusRequestEntityTooLarge, http.StatusTooManyRequests:
		return codes.ResourceExhausted
	case statusClientClosedRequest:
		return codes.Canceled
	case http.StatusNotImplemented:
		return codes.Unimplemented
	case http.StatusBadGateway, http.StatusServiceUnavailable:
		return codes.Unavailable
	case http.StatusGatewayTimeout:
		return codes.DeadlineExceeded
	default:
		return codes.Internal
	}
}

// fail answers a request the queue could not hand to its actor. A gRPC call
// gets a trailers-only gRPC status, which is what gRPC clients act on; any
// other request gets the HTTP status.
func fail(w http.ResponseWriter, r *http.Request, status int, msg string) {
	if !isGRPC(r) {
		if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "1")
		}
		http.Error(w, msg, status)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/grpc")
	h.Set("Grpc-Status", strconv.Itoa(int(grpcCode(status))))
	h.Set("Grpc-Message", encodeGRPCMessage(msg))
	w.WriteHeader(http.StatusOK)
}

// encodeGRPCMessage percent-encodes msg as the grpc-message header requires.
func encodeGRPCMessage(msg string) string {
	var b strings.Builder
	for i := 0; i < len(msg); i++ {
		c := msg[i]
		if c >= ' ' && c <= '~' && c != '%' {
			b.WriteByte(c)
			continue
		}
		const hex = "0123456789ABCDEF"
		b.WriteByte('%')
		b.WriteByte(hex[c>>4])
		b.WriteByte(hex[c&15])
	}
	return b.String()
}

// parseGRPCTimeout decodes a grpc-timeout header: up to 8 digits and a unit.
func parseGRPCTimeout(v string) (time.Duration, bool) {
	if len(v) < 2 || len(v) > 9 {
		return 0, false
	}
	n, err := strconv.ParseInt(v[:len(v)-1], 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	var unit time.Duration
	switch v[len(v)-1] {
	case 'H':
		unit = time.Hour
	case 'M':
		unit = time.Minute
	case 'S':
		unit = time.Second
	case 'm':
		unit = time.Millisecond
	case 'u':
		unit = time.Microsecond
	case 'n':
		unit = time.Nanosecond
	default:
		return 0, false
	}
	return time.Duration(n) * unit, true
}

// formatGRPCTimeout encodes d, rounding up so that a positive duration never
// becomes zero.
func formatGRPCTimeout(d time.Duration) string {
	if d <= 0 {
		return "0n"
	}
	ms := (d + time.Millisecond - 1) / time.Millisecond
	if ms < 100_000_000 {
		return strconv.FormatInt(int64(ms), 10) + "m"
	}
	return strconv.FormatInt(int64(d/time.Second), 10) + "S"
}

// grpcStatusToTrailers rewrites a gRPC response that carries its status in
// the response headers, which is how a server answers when it has no messages
// to send. That form is only valid if the headers also end the stream, and
// the proxy flushes headers as soon as it has them, so the status would reach
// the client in a frame that does not end the stream and be rejected. Sent as
// trailers, the status is valid however the frames fall.
func grpcStatusToTrailers(res *http.Response) error {
	if !strings.HasPrefix(res.Header.Get("Content-Type"), "application/grpc") {
		return nil
	}
	if _, ok := res.Header["Grpc-Status"]; !ok {
		return nil
	}
	if res.Trailer == nil {
		res.Trailer = http.Header{}
	}
	for _, k := range []string{"Grpc-Status", "Grpc-Message", "Grpc-Status-Details-Bin"} {
		if v, ok := res.Header[k]; ok {
			res.Trailer[k] = v
			delete(res.Header, k)
		}
	}
	return nil
}

type useHTTP2Key struct{}

// withHTTP2 marks a request that must travel to the router over HTTP/2.
func withHTTP2(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), useHTTP2Key{}, true))
}

// routerTransport carries requests to the router. gRPC calls need HTTP/2 end
// to end for their trailers and streams, and over a cleartext connection Go
// only speaks HTTP/2 when told to, so those requests take a dedicated
// transport. Everything else goes over HTTP/1.1, or whatever TLS negotiates.
type routerTransport struct {
	plain http.RoundTripper
	h2    http.RoundTripper
}

func newRouterTransport(router *url.URL) *routerTransport {
	base := func() *http.Transport {
		return &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:          1024,
			MaxIdleConnsPerHost:   1024,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ExpectContinueTimeout: time.Second,
			ForceAttemptHTTP2:     true,
		}
	}
	h2 := base()
	h2.Protocols = new(http.Protocols)
	if router.Scheme == "https" {
		h2.Protocols.SetHTTP2(true)
		h2.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		h2.Protocols.SetUnencryptedHTTP2(true)
	}
	return &routerTransport{plain: base(), h2: h2}
}

func (t *routerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Context().Value(useHTTP2Key{}) != nil {
		return t.h2.RoundTrip(r)
	}
	return t.plain.RoundTrip(r)
}

// ServerProtocols is what the actor-facing listener should speak: HTTP/1.1
// and HTTP/2, the latter also without TLS so that in-cluster gRPC clients
// can connect in the clear.
func ServerProtocols() *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP1(true)
	p.SetHTTP2(true)
	p.SetUnencryptedHTTP2(true)
	return p
}
