package jsonrpc

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Chaintable/nodex-proxy/jsonrpc"
	"github.com/Chaintable/nodex-proxy/lib/log"
	"github.com/Chaintable/nodex-proxy/types"
	nJson "github.com/bytedance/sonic"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/stretchr/testify/require"
)

func makeNestedError256KiBResponse() []byte {
	pad := strings.Repeat("ab", 128*1024)
	return []byte(`{"jsonrpc":"2.0","id":1,"result":{"error":"execution reverted","failed":false,"reverted":true,"trace":"0x` + pad + `"}}`)
}

func TestNestedErrorTokenGuard(t *testing.T) {
	for _, tc := range []struct {
		value string
		fast  bool
	}{
		{"true", true},
		{"false", true},
		{"null", true},
		{`"1e309"`, true},
		{strings.Repeat("9", 20), true},
		{strings.Repeat("9", 21), false},
		{"1e309", false},
		{"-2.0E+308", false},
		{`"\q"`, false},
		{"[true,]", false},
		{`{"failed":false,}`, false},
		{`{"error":"nested" "failed":true}`, false},
	} {
		body := []byte(`{"jsonrpc":"2.0","id":1,"result":{"error":"nested","v":` + tc.value + `}}`)
		require.Equal(t, tc.fast, isValidSuccessWithoutTopLevelError(body), "value %s", tc.value)
	}
}

func TestParseJRPCResponseBodyHertzPhase1(t *testing.T) {
	log.InitLogger("error")
	parse := parseJRPCResponseBodyHertz()

	t.Run("256KiB success with nested error skips unmarshal with low allocs", func(t *testing.T) {
		body := makeNestedError256KiBResponse()
		c := app.NewContext(0)
		c.Response.Header.SetContentType("application/json")
		c.Response.SetBody(body)
		p := &types.RequestContext{}

		parse(c, p)

		require.Nil(t, p.ResponseBody)
		require.NoError(t, p.Error)
		require.Equal(t, len(body), p.ResponseBodySize)

		if !raceDetectorEnabled && sonicNativeValidZeroAlloc() {
			prevProcs := runtime.GOMAXPROCS(1)
			defer runtime.GOMAXPROCS(prevProcs)

			var mem0, mem1 runtime.MemStats
			// Warm once on single P so Sonic's parser pool does not expand mid-run.
			parse(c, &types.RequestContext{})
			runtime.ReadMemStats(&mem0)
			const runs = 50
			for range runs {
				var rc types.RequestContext
				parse(c, &rc)
				if rc.ResponseBody != nil || rc.Error != nil || rc.ResponseBodySize != len(body) {
					t.Fatal("unexpected parse result")
				}
			}
			runtime.ReadMemStats(&mem1)
			bytesPerOp := (mem1.TotalAlloc - mem0.TotalAlloc) / runs
			require.Less(t, bytesPerOp, uint64(1024),
				"nested-error 256KiB response must skip sonic.Unmarshal and allocate < 1 KiB (got %d B/op)", bytesPerOp)
		}
	})

	t.Run("top-level error case variations", func(t *testing.T) {
		cases := []struct {
			name string
			body []byte
		}{
			{
				name: "error",
				body: []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"boom"}}`),
			},
			{
				name: "Error",
				body: []byte(`{"jsonrpc":"2.0","id":1,"Error":{"code":-32000,"message":"boom"}}`),
			},
			{
				// ContainsErrorKey intentionally prefilters on "error"/"Error"; when a nested
				// "error" passes the prefilter, isValidSuccessWithoutTopLevelError must still
				// detect a top-level "ERROR" case-insensitively and fall back to unmarshal.
				name: "ERROR with nested error literal",
				body: []byte(`{"jsonrpc":"2.0","id":1,"result":{"error":"nested"},"ERROR":{"code":-32000,"message":"boom"}}`),
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				require.False(t, isValidSuccessWithoutTopLevelError(tc.body))
				c := app.NewContext(0)
				c.Response.Header.SetContentType("application/json")
				c.Response.SetBody(tc.body)
				p := &types.RequestContext{}

				parse(c, p)

				require.Equal(t, len(tc.body), p.ResponseBodySize)
				require.NotNil(t, p.ResponseBody)
				require.NotNil(t, p.ResponseBody.Error)
				require.Equal(t, jsonrpc.ErrorCode(-32000), p.ResponseBody.Error.Code)
				require.Equal(t, jsonrpc.ErrorMsg("boom"), p.ResponseBody.Error.Message)
				require.Equal(t, p.ResponseBody.Error, p.Error)
			})
		}
		require.False(t, isValidSuccessWithoutTopLevelError([]byte(`{"jsonrpc":"2.0","id":1,"ERROR":{"code":-32000,"message":"boom"}}`)))
	})

	t.Run("escaped top-level error key with nested error literal triggers fallback unmarshal", func(t *testing.T) {
		body := []byte(`{"jsonrpc":"2.0","id":1,"result":{"error":"nested"},"err\u006fr":{"code":-32000,"message":"escaped boom"}}`)
		c := app.NewContext(0)
		c.Response.Header.SetContentType("application/json")
		c.Response.SetBody(body)
		p := &types.RequestContext{}

		parse(c, p)

		require.Equal(t, len(body), p.ResponseBodySize)
		require.NotNil(t, p.ResponseBody)
		require.NotNil(t, p.ResponseBody.Error)
		require.Equal(t, jsonrpc.ErrorCode(-32000), p.ResponseBody.Error.Code)
		require.Equal(t, jsonrpc.ErrorMsg("escaped boom"), p.ResponseBody.Error.Message)
		require.Equal(t, p.ResponseBody.Error, p.Error)
	})

	t.Run("malformed JSON or edge-case tokens decline fast path and match sonic.Unmarshal", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			body       string
			mustErrAll bool
		}{
			{
				name:       "truncated error object",
				body:       `{"jsonrpc":"2.0","error":{"code":`,
				mustErrAll: true,
			},
			{
				name:       "numeric jsonrpc version",
				body:       `{"jsonrpc":2.0,"id":1,"result":{"error":"reverted"}}`,
				mustErrAll: true,
			},
			{
				name:       "case-folded numeric JSONRPC version",
				body:       `{"JSONRPC":2.0,"id":1,"result":{"error":"reverted"}}`,
				mustErrAll: true,
			},
			{
				name:       "trailing comma after a nested boolean",
				body:       `{"jsonrpc":"2.0","id":1,"result":{"error":"revert","failed":false,}}`,
				mustErrAll: true,
			},
			{
				name:       "second value after valid root",
				body:       `{"jsonrpc":"2.0","id":1,"result":{"error":"revert","failed":false}} {}`,
				mustErrAll: true,
			},
			{
				name: "invalid string escape inside nested result",
				body: `{"jsonrpc":"2.0","id":1,"result":{"error":"\q"}}`,
			},
			{
				name: "exponent float overflow inside nested result",
				body: `{"jsonrpc":"2.0","id":1,"result":{"error":"nested","n":1e309}}`,
			},
			{
				name: "310-digit integer overflow inside nested result",
				body: `{"jsonrpc":"2.0","id":1,"result":{"error":"nested","n":` + strings.Repeat("9", 310) + `}}`,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				require.False(t, isValidSuccessWithoutTopLevelError([]byte(tc.body)))
				var ref jsonrpc.RawResponseObject
				refErr := nJson.Unmarshal([]byte(tc.body), &ref)
				if tc.mustErrAll {
					require.Error(t, refErr)
				}

				c := app.NewContext(0)
				c.Response.Header.SetContentType("application/json")
				c.Response.SetBodyString(tc.body)
				p := &types.RequestContext{Method: "debug_traceTransaction"}

				parse(c, p)

				require.Equal(t, len(tc.body), p.ResponseBodySize)
				require.Equal(t, refErr != nil, p.Error != nil, "parse parity with sonic.Unmarshal for %s (refErr=%v, got=%v)", tc.name, refErr, p.Error)
				if refErr != nil {
					require.Nil(t, p.ResponseBody)
				}
				require.Equal(t, tc.body, string(c.Response.Body()))
			})
		}
	})

	t.Run("chunked Transfer-Encoding is skipped", func(t *testing.T) {
		cases := []struct {
			name   string
			setHdr func(*app.RequestContext)
		}{
			{
				name: "SetContentLength(-1) chunked",
				setHdr: func(c *app.RequestContext) {
					c.Response.Header.SetContentLength(-1)
				},
			},
			{
				name: "wire CHUNKED",
				setHdr: func(c *app.RequestContext) {
					c.Response.Header.AddArgBytes([]byte("Transfer-Encoding"), []byte("CHUNKED"), protocol.ArgsHasValue)
				},
			},
			{
				name: "wire gzip, Chunked",
				setHdr: func(c *app.RequestContext) {
					c.Response.Header.AddArgBytes([]byte("Transfer-Encoding"), []byte("gzip, Chunked"), protocol.ArgsHasValue)
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				body := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"boom"}}`)
				c := app.NewContext(0)
				c.Response.Header.SetContentType("application/json")
				tc.setHdr(c)
				require.NotEmpty(t, c.Response.Header.Peek("Transfer-Encoding"))
				c.Response.SetBody(body)
				p := &types.RequestContext{}

				parse(c, p)

				require.Zero(t, p.ResponseBodySize)
				require.Nil(t, p.ResponseBody)
				require.NoError(t, p.Error)
			})
		}
	})

	t.Run("uppercase Content-Type APPLICATION/JSON is parsed", func(t *testing.T) {
		body := []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"upper ct"}}`)
		c := app.NewContext(0)
		c.Response.Header.SetContentType("APPLICATION/JSON; charset=utf-8")
		c.Response.SetBody(body)
		p := &types.RequestContext{}

		parse(c, p)

		require.Equal(t, len(body), p.ResponseBodySize)
		require.NotNil(t, p.ResponseBody)
		require.NotNil(t, p.ResponseBody.Error)
		require.Equal(t, jsonrpc.ErrorMsg("upper ct"), p.ResponseBody.Error.Message)
		require.Equal(t, p.ResponseBody.Error, p.Error)
	})

	t.Run("pre-existing Error preserves legacy unmarshal behavior", func(t *testing.T) {
		body := []byte(`{"jsonrpc":"2.0","id":1,"result":{"error":"nested"}}`)
		c := app.NewContext(0)
		c.Response.Header.SetContentType("application/json")
		c.Response.SetBody(body)
		p := &types.RequestContext{
			Error: errors.New("pre-existing error"),
		}

		parse(c, p)

		require.Equal(t, len(body), p.ResponseBodySize)
		require.NotNil(t, p.ResponseBody, "pre-existing Error must not take fast-path skip")
		require.NoError(t, p.Error, "valid JSON without top-level error overwrites pre-existing Error like legacy unmarshal")
	})
}

func legacyClassifyFailureReason(code jsonrpc.ErrorCode, msg jsonrpc.ErrorMsg, data interface{}, fallbackErr error) string {
	rawData := strings.ToLower(extractErrorDataString(data))
	rawMsg := strings.ToLower(string(msg))
	rawErr := ""
	if fallbackErr != nil {
		rawErr = strings.ToLower(fallbackErr.Error())
	}

	switch code {
	case jsonrpc.ExtTooManyRequests:
		return "rate_limited"
	case jsonrpc.ExtMethodNotAllowed:
		return "method_not_allowed"
	case jsonrpc.InvalidParamsCode:
		return "invalid_params"
	case jsonrpc.InvalidRequestCode:
		return "invalid_request"
	case jsonrpc.ParseErrorCode:
		return "parse_error"
	case jsonrpc.InvalidResponseCode:
		if strings.Contains(rawErr, "unmarshal") {
			return "response_unmarshal_failed"
		}
		if strings.Contains(rawErr, "timeout") {
			return "response_parse_timeout"
		}
		return "invalid_response"
	case jsonrpc.ExtWaitingTargetResponseTimeout:
		return "upstream_gateway_timeout"
	case jsonrpc.InternalErrorCode:
		if strings.Contains(rawData, "no native backends available") {
			return "no_native_backends_available"
		}
		if strings.Contains(rawData, "no backends available") {
			return "no_backends_available"
		}
		if strings.Contains(rawData, "reverse proxy bad gateway") {
			return "upstream_bad_gateway"
		}
		if strings.Contains(rawData, "reverse proxy gateway timeout") {
			return "upstream_gateway_timeout"
		}
		if strings.Contains(rawData, "marshal") {
			return "request_transform_failed"
		}
		if strings.Contains(rawMsg, "server error") {
			return "server_error_other"
		}
		return "internal_error_other"
	default:
		if strings.Contains(rawErr, "timeout") || strings.Contains(rawData, "timeout") {
			return "timeout_other"
		}
		return "rpc_error_other"
	}
}

func TestClassifyFailureReasonDifferential(t *testing.T) {
	codes := []jsonrpc.ErrorCode{
		jsonrpc.ExtTooManyRequests,
		jsonrpc.ExtMethodNotAllowed,
		jsonrpc.InvalidParamsCode,
		jsonrpc.InvalidRequestCode,
		jsonrpc.ParseErrorCode,
		jsonrpc.InvalidResponseCode,
		jsonrpc.ExtWaitingTargetResponseTimeout,
		jsonrpc.InternalErrorCode,
		jsonrpc.MethodNotFoundCode,
		jsonrpc.MethodExistsCode,
		jsonrpc.ErrorCode(-39006),
		jsonrpc.ErrorCode(0),
	}
	messages := []jsonrpc.ErrorMsg{
		"",
		"server error",
		"Server Error",
		"INTERNAL SERVER ERROR",
		"execution reverted",
	}
	datas := []interface{}{
		nil,
		"",
		"no native backends available",
		"No Backends Available",
		"Reverse Proxy Bad Gateway",
		"reverse proxy gateway timeout",
		"failed to MARSHAL request",
		"upstream TIMEOUT reached",
		[]byte("NO NATIVE BACKENDS AVAILABLE"),
		[]byte("context timeout"),
		[]byte("plain bytes"),
		42,
	}
	fallbackErrs := []error{
		nil,
		errors.New("unmarshal error"),
		errors.New("JSON UNMARSHAL failed"),
		errors.New("context timeout"),
		errors.New("READ TIMEOUT"),
		errors.New("unmarshal timeout"),
		errors.New("connection refused"),
	}

	for _, code := range codes {
		for _, msg := range messages {
			for _, data := range datas {
				for _, fallbackErr := range fallbackErrs {
					want := legacyClassifyFailureReason(code, msg, data, fallbackErr)
					got := classifyFailureReason(code, msg, data, fallbackErr)
					require.Equal(t, want, got,
						"code=%d msg=%q data=%#v err=%v", code, msg, data, fallbackErr)
				}
			}
		}
	}
}

func sonicNativeValidZeroAlloc() bool {
	sample := []byte(`{"jsonrpc":"2.0","id":1,"result":"` + strings.Repeat("a", 4096) + `"}`)
	_ = nJson.Valid(sample)
	return testing.AllocsPerRun(20, func() {
		_ = nJson.Valid(sample)
	}) == 0
}

func TestObservabilityLogDurationPreMeasured(t *testing.T) {
	if os.Getenv("NODEX_OBS_DURATION_HELPER") == "1" {
		c := app.NewContext(0)
		largeBatch := `[` + strings.Repeat(`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[]},`, 20000) + `{"jsonrpc":"2.0","id":2,"method":"eth_call","params":[]}]`
		c.Request.SetBodyString(largeBatch)
		_, reqs, n, err := jsonrpc.ParseRequest(&c.Request)
		require.NoError(t, err)

		obs := observabilityLogHertz(types.ObservabilityLogProcessorConfig{
			Enable: true,
			SlowThreshold: types.SlowLogThresholdConfig{
				Default: 50,
			},
		})
		p := &types.RequestContext{
			Method:          "eth_call",
			Host:            "rpc.example.local",
			RequestBody:     reqs,
			RequestBodySize: n,
			Start:           time.Now().Add(-100 * time.Millisecond),
		}
		obs(c, p)
		return
	}

	// Run in a subprocess so zap's stderr JSON entry can be parsed directly and
	// checked for tight agreement between entry ts-Start and logged duration.
	cmd := exec.Command(os.Args[0], "-test.run=^TestObservabilityLogDurationPreMeasured$")
	cmd.Env = append(os.Environ(), "NODEX_OBS_DURATION_HELPER=1")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))

	var matched bool
	for _, line := range bytes.Split(out, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var entry struct {
			Msg        string            `json:"msg"`
			TS         float64           `json:"ts"`
			Attributes map[string]string `json:"Attributes"`
		}
		if json.Unmarshal(line, &entry) != nil || entry.Msg != "observability log" {
			continue
		}
		startNs, err := strconv.ParseInt(entry.Attributes["Start"], 10, 64)
		require.NoError(t, err)
		durMs, err := strconv.ParseFloat(entry.Attributes["duration"], 64)
		require.NoError(t, err)
		tsElapsedMs := entry.TS*1000 - float64(startNs)/1e6
		require.InDelta(t, tsElapsedMs, durMs, 5.0,
			"logged duration (%v ms) must match pre-serialization timestamp elapsed (%v ms)", durMs, tsElapsedMs)
		matched = true
	}
	require.True(t, matched, "expected observability log JSON entry in stderr output")
}

func BenchmarkParseJRPCResponseNestedError(b *testing.B) {
	parse := parseJRPCResponseBodyHertz()
	body := makeNestedError256KiBResponse()
	c := app.NewContext(0)
	c.Response.Header.SetContentType("application/json")
	c.Response.SetBody(body)

	b.Run("nestedError256KiB", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var p types.RequestContext
			parse(c, &p)
		}
	})
}
