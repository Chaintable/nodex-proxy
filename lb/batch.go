package lb

import (
	"bytes"
	"compress/gzip"
	stdjson "encoding/json"
	"io"
	"strconv"
	"strings"

	"github.com/Chaintable/nodex-proxy/internal/jsonscan"
	ejrpc "github.com/Chaintable/nodex-proxy/jsonrpc"
	"github.com/Chaintable/nodex-proxy/types"
	"github.com/bytedance/sonic"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

const (
	// maxInvalidBatchElements caps per-element error expansion for batches that
	// contain at least one invalid entry so a small request like [{},{},...] cannot
	// amplify into a huge proxy-synthesized response. Fully valid batches are never
	// restricted by this cap and take the zero-allocation fast path.
	maxInvalidBatchElements = 1024

	// maxPartialBatchDecompressedBytes caps gzip decompression when splicing a
	// partial batch response from an upstream that compressed despite identity.
	maxPartialBatchDecompressedBytes = 32 << 20
)

var jsonNullBytes = []byte("null")

type batchSlotKind uint8

const (
	batchSlotInvalid batchSlotKind = iota
	batchSlotValidCall
	batchSlotValidNotification
)

type partialBatchSlot struct {
	kind        batchSlotKind
	errResp     *ejrpc.ResponseObject
	normID      string
	rawID       []byte
	rawReq      []byte
	resolvedRaw []byte
	lastErrRaw  []byte
	lastErrCode int
	hasLastErr  bool
}

type partialBatchPlan struct {
	validBatchPayload []byte
	slots             []partialBatchSlot
	validCallCount    int
}

// canonicalizeJSONNumber converts a validated JSON number token into a compact
// O(len(num)) canonical key without expanding exponents (so "1e999999" stays a
// ~12-byte key while "1", "1.0", and "1e0" all map to "n:+1e0").
func canonicalizeJSONNumber(num []byte) string {
	i := 0
	neg := false
	if i < len(num) && num[i] == '-' {
		neg = true
		i++
	}
	intStart := i
	for i < len(num) && num[i] >= '0' && num[i] <= '9' {
		i++
	}
	intPart := num[intStart:i]

	var fracPart []byte
	if i < len(num) && num[i] == '.' {
		i++
		fracStart := i
		for i < len(num) && num[i] >= '0' && num[i] <= '9' {
			i++
		}
		fracPart = num[fracStart:i]
	}

	var exp int64
	if i < len(num) && (num[i] == 'e' || num[i] == 'E') {
		i++
		parsedExp, err := strconv.ParseInt(string(num[i:]), 10, 64)
		if err != nil {
			return "raw:" + string(num)
		}
		exp = parsedExp
	}

	// Collect significant digits without leading or trailing zeros.
	sig := make([]byte, 0, len(intPart)+len(fracPart))
	sig = append(sig, intPart...)
	sig = append(sig, fracPart...)

	lead := 0
	for lead < len(sig) && sig[lead] == '0' {
		lead++
	}
	if lead == len(sig) {
		return "n:0"
	}
	trail := len(sig)
	for trail > lead && sig[trail-1] == '0' {
		trail--
	}
	sig = sig[lead:trail]

	// Value is 0.<sig> * 10^(len(intPart) - lead + exp); normalize to
	// <d0>.<rest> * 10^sciExp where sciExp = len(intPart) - lead - 1 + exp.
	baseOffset := int64(len(intPart) - lead - 1)
	if (exp > 0 && baseOffset > (1<<62)-exp) || (exp < 0 && baseOffset < -(1<<62)-exp) {
		return "raw:" + string(num)
	}
	sciExp := baseOffset + exp

	sign := "+"
	if neg {
		sign = "-"
	}
	return "n:" + sign + string(sig) + "e" + strconv.FormatInt(sciExp, 10)
}

func normalizeJSONRPCIDKey(trimmed []byte) string {
	if bytes.Equal(trimmed, jsonNullBytes) {
		return "null"
	}
	if len(trimmed) >= 2 && trimmed[0] == '"' {
		if bytes.IndexByte(trimmed, '\\') >= 0 {
			var s string
			if err := stdjson.Unmarshal(trimmed, &s); err == nil {
				return "s:" + s
			}
		}
		return "s:" + string(trimmed[1:len(trimmed)-1])
	}
	return canonicalizeJSONNumber(trimmed)
}

// classifyJSONRPCID validates raw against JSON-RPC 2.0 §4 ("id" must be a
// String, Number, or NULL when present). raw must come from validated JSON.
func classifyJSONRPCID(raw []byte) (trimmed []byte, present bool, valid bool) {
	trimmed = bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, false, true
	}
	if bytes.Equal(trimmed, jsonNullBytes) {
		return trimmed, true, true
	}
	switch trimmed[0] {
	case '"', '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return trimmed, true, true
	default:
		return nil, true, false
	}
}

// validateBatchElement performs zero-allocation validation of a single parsed
// batch item. Callers that retain rawID across a body rewrite or response
// must clone it (see cloneRespID).
func validateBatchElement(req *ejrpc.RequestObject) (errData string, rawID []byte, isNotification bool, ok bool) {
	if req == nil {
		return "request must not be nil", nil, false, false
	}
	trimmedID, hasID, idValid := classifyJSONRPCID(req.ID)
	if !idValid {
		return "invalid request id", nil, false, false
	}
	if req.Jsonrpc != "2.0" {
		return "protocol must be exactly 2.0", trimmedID, false, false
	}
	if req.Method == "" {
		return "method must not empty", trimmedID, false, false
	}
	if pTrim := bytes.TrimSpace(req.Params); len(pTrim) > 0 && pTrim[0] != '[' && pTrim[0] != '{' && !bytes.Equal(pTrim, jsonNullBytes) {
		return "params must be an array or object", trimmedID, false, false
	}
	return "", trimmedID, !hasID, true
}

func cloneRespID(trimmedID []byte) []byte {
	if len(trimmedID) == 0 {
		return bytes.Clone(jsonNullBytes)
	}
	return bytes.Clone(trimmedID)
}

// extractRawObjectID recovers a valid JSON-RPC "id" member from a JSON object
// element that failed typed RequestObject decoding (e.g. non-string "method" or
// "jsonrpc" field). Uses encoding/json so arm64 Sonic optdec float64 overflow on
// huge exponents (e.g. 1e999999) never drops a valid RFC 8259 numeric ID.
func extractRawObjectID(elem []byte) []byte {
	var idHolder struct {
		ID stdjson.RawMessage `json:"id"`
	}
	if err := stdjson.Unmarshal(elem, &idHolder); err != nil {
		return nil
	}
	trimmedID, hasID, valid := classifyJSONRPCID(idHolder.ID)
	if !hasID || !valid {
		return nil
	}
	return bytes.Clone(trimmedID)
}

func decodeRawBatchObject(elem []byte) *ejrpc.RequestObject {
	var stdReq struct {
		Jsonrpc string             `json:"jsonrpc"`
		Method  ejrpc.RPCMethod    `json:"method"`
		Params  stdjson.RawMessage `json:"params"`
		ID      stdjson.RawMessage `json:"id"`
	}
	if err := stdjson.Unmarshal(elem, &stdReq); err != nil {
		return nil
	}
	var params, id sonic.NoCopyRawMessage
	if stdReq.Params != nil {
		params = sonic.NoCopyRawMessage(stdReq.Params)
	}
	if stdReq.ID != nil {
		id = sonic.NoCopyRawMessage(stdReq.ID)
	}
	return &ejrpc.RequestObject{
		Jsonrpc: stdReq.Jsonrpc,
		Method:  stdReq.Method,
		Params:  params,
		ID:      id,
	}
}

func newInvalidBatchErrorResp(data string, id []byte) *ejrpc.ResponseObject {
	if len(id) == 0 {
		id = bytes.Clone(jsonNullBytes)
	}
	return &ejrpc.ResponseObject{
		Jsonrpc: "2.0",
		Error: &ejrpc.ErrorObject{
			Code:    ejrpc.InvalidRequestCode,
			Message: ejrpc.InvalidRequestMsg,
			Data:    data,
		},
		ID: id,
	}
}

func setOversizedInvalidBatchError(requestContext *types.RequestContext) {
	invalidErr := &ejrpc.ErrorObject{
		Code:    ejrpc.InvalidRequestCode,
		Message: ejrpc.InvalidRequestMsg,
		Data:    "invalid batch exceeds maximum size",
	}
	requestContext.ResponseBody = &ejrpc.ResponseObject{
		Jsonrpc: "2.0",
		Error:   invalidErr,
		ID:      bytes.Clone(jsonNullBytes),
	}
	requestContext.Error = invalidErr
}

// prepareParsedBatch validates a batch that ejrpc.ParseRequest decoded into
// []*ejrpc.RequestObject. Fully valid batches return immediately with zero
// allocations; batches with invalid elements either fail fast if larger than
// maxInvalidBatchElements, return a per-element error array if all invalid, or
// attach a partialBatchPlan to forward only the valid elements upstream.
func (lb *LoadBalancer) prepareParsedBatch(requestContext *types.RequestContext) {
	reqs := requestContext.RequestBody
	hasInvalid := false
	for _, req := range reqs {
		if _, _, _, ok := validateBatchElement(req); !ok {
			hasInvalid = true
			break
		}
	}
	if !hasInvalid {
		return
	}
	rawBody := requestContext.RawRequestBody
	if !stdjson.Valid(rawBody) {
		requestContext.ResponseBody, requestContext.Error = ejrpc.BadRequest(ejrpc.ErrParseBatch)
		return
	}
	if len(reqs) > maxInvalidBatchElements {
		setOversizedInvalidBatchError(requestContext)
		return
	}
	rawStr := borrowString(rawBody)
	start := jsonscan.SkipSpace(rawStr, 0)
	elemBounds := make([][2]int, 0, len(reqs))
	_, ok := jsonscan.ScanArray(rawStr, start, func(_ int, vs, ve int) bool {
		elemBounds = append(elemBounds, [2]int{vs, ve})
		return true
	})
	if !ok || len(elemBounds) != len(reqs) {
		// Fallback: reject whole batch as invalid if raw slicing fails.
		batchResp := make([]*ejrpc.ResponseObject, 0, len(reqs))
		for _, req := range reqs {
			errData, rawID, _, elemOK := validateBatchElement(req)
			if elemOK {
				errData = "invalid batch request"
			}
			batchResp = append(batchResp, newInvalidBatchErrorResp(errData, cloneRespID(rawID)))
		}
		requestContext.BatchResponseBody = batchResp
		requestContext.Error = batchResp[0].Error
		return
	}

	lb.buildBatchOutcome(requestContext, rawBody, reqs, elemBounds)
}

// prepareRawBatch classifies a valid JSON array whose elements caused
// ejrpc.ParseRequest to return ErrParseBatch (e.g. non-object JSON primitives
// such as [1], objects with wrong field types such as [{"jsonrpc":"2.0","method":42,"id":9}],
// or numbers exceeding float64 on arm64 Sonic optdec such as 1e999999).
func (lb *LoadBalancer) prepareRawBatch(requestContext *types.RequestContext) {
	rawBody := requestContext.RawRequestBody
	rawStr := borrowString(rawBody)
	start := jsonscan.SkipSpace(rawStr, 0)

	var (
		elemBounds [][2]int
		reqs       []*ejrpc.RequestObject
		hasInvalid bool
		oversized  bool
	)
	_, ok := jsonscan.ScanArray(rawStr, start, func(idx, vs, ve int) bool {
		elem := rawBody[vs:ve]
		var req *ejrpc.RequestObject
		if len(elem) > 0 && elem[0] == '{' {
			req = decodeRawBatchObject(elem)
		}
		if _, _, _, validElem := validateBatchElement(req); !validElem {
			hasInvalid = true
		}
		if hasInvalid && idx >= maxInvalidBatchElements {
			oversized = true
			return false
		}
		elemBounds = append(elemBounds, [2]int{vs, ve})
		reqs = append(reqs, req)
		return true
	})
	if oversized || (hasInvalid && len(elemBounds) > maxInvalidBatchElements) {
		setOversizedInvalidBatchError(requestContext)
		return
	}
	if !ok || len(elemBounds) == 0 {
		invalidErr := &ejrpc.ErrorObject{
			Code:    ejrpc.InvalidRequestCode,
			Message: ejrpc.InvalidRequestMsg,
			Data:    "request batch must not be empty",
		}
		requestContext.ResponseBody = &ejrpc.ResponseObject{
			Jsonrpc: "2.0",
			Error:   invalidErr,
			ID:      bytes.Clone(jsonNullBytes),
		}
		requestContext.Error = invalidErr
		return
	}
	if !hasInvalid {
		requestContext.RequestBody = reqs
		requestContext.SetBlockContextFn(func() *types.BlockContext {
			return lb.ParseBlockContext(reqs)
		})
		return
	}

	lb.buildBatchOutcome(requestContext, rawBody, reqs, elemBounds)
}

func (lb *LoadBalancer) buildBatchOutcome(
	requestContext *types.RequestContext,
	rawBody []byte,
	reqs []*ejrpc.RequestObject,
	elemBounds [][2]int,
) {
	slots := make([]partialBatchSlot, len(reqs))
	validReqs := make([]*ejrpc.RequestObject, 0, len(reqs))
	validIndices := make([]int, 0, len(reqs))
	validBytes := 0
	validCallCount := 0
	var firstErr error

	for i, req := range reqs {
		errData, rawID, isNotification, ok := validateBatchElement(req)
		if !ok {
			respID := cloneRespID(rawID)
			if req == nil && len(elemBounds[i]) == 2 {
				elem := rawBody[elemBounds[i][0]:elemBounds[i][1]]
				if len(elem) > 0 && elem[0] == '{' {
					errData = "invalid batch request"
					if extractedID := extractRawObjectID(elem); len(extractedID) > 0 {
						respID = extractedID
					}
				} else if !bytes.Equal(elem, jsonNullBytes) {
					errData = "invalid batch request"
				}
			}
			errResp := newInvalidBatchErrorResp(errData, respID)
			slots[i] = partialBatchSlot{
				kind:    batchSlotInvalid,
				errResp: errResp,
			}
			if firstErr == nil {
				firstErr = errResp.Error
			}
			continue
		}
		validReqs = append(validReqs, req)
		validIndices = append(validIndices, i)
		validBytes += elemBounds[i][1] - elemBounds[i][0]
		if isNotification {
			slots[i] = partialBatchSlot{kind: batchSlotValidNotification}
		} else {
			validCallCount++
			clonedID := cloneRespID(rawID)
			b := elemBounds[i]
			slots[i] = partialBatchSlot{
				kind:   batchSlotValidCall,
				normID: normalizeJSONRPCIDKey(clonedID),
				rawID:  clonedID,
				rawReq: bytes.Clone(rawBody[b[0]:b[1]]),
			}
		}
	}

	if len(validReqs) == 0 {
		batchResp := make([]*ejrpc.ResponseObject, len(slots))
		for i, slot := range slots {
			batchResp[i] = slot.errResp
		}
		requestContext.BatchResponseBody = batchResp
		requestContext.Error = firstErr
		return
	}

	// Partially valid batch: assemble validPayload from exact raw element slices
	// so omitted params and notifications are preserved verbatim.
	var payload bytes.Buffer
	payload.Grow(validBytes + len(validIndices) + 1)
	payload.WriteByte('[')
	for idx, origIdx := range validIndices {
		if idx > 0 {
			payload.WriteByte(',')
		}
		b := elemBounds[origIdx]
		payload.Write(rawBody[b[0]:b[1]])
	}
	payload.WriteByte(']')
	validPayload := payload.Bytes()

	// Mirror only the validated subset so rejected elements (including ones
	// carrying denied methods with invalid IDs) never leak to mirror targets.
	requestContext.RawRequestBody = validPayload
	ejrpc.OwnRequests(validReqs)
	requestContext.RequestBody = validReqs
	requestContext.PartialBatch = &partialBatchPlan{
		validBatchPayload: validPayload,
		slots:             slots,
		validCallCount:    validCallCount,
	}
	requestContext.SetBlockContextFn(func() *types.BlockContext {
		return lb.ParseBlockContext(validReqs)
	})
}

func clearReplacedRepresentationHeaders(c *app.RequestContext) {
	c.Response.Header.Del("Transfer-Encoding")
	c.Response.Header.Del("Content-Encoding")
	c.Response.Header.Del("ETag")
	c.Response.Header.Del("Content-MD5")
	c.Response.Header.Del("Content-Digest")
	c.Response.Header.Del("Repr-Digest")
	c.Response.Header.Del("Last-Modified")
}

func setReplacedJSONResponse(c *app.RequestContext, rc *types.RequestContext, status int, body []byte) {
	rc.ResetResponseErrorKey()
	c.Response.SetStatusCode(status)
	clearReplacedRepresentationHeaders(c)
	c.Response.SetBody(body)
	c.Response.Header.SetContentLength(len(body))
	c.Response.Header.SetContentType("application/json; charset=utf-8")
}

func buildPartialBatchFailurePayload(plan *partialBatchPlan, callErr *ejrpc.ErrorObject, failedTargetErrCode int) ([]byte, bool) {
	out := make([][]byte, 0, len(plan.slots))
	for _, slot := range plan.slots {
		switch slot.kind {
		case batchSlotInvalid:
			b, err := sonic.Marshal(slot.errResp)
			if err != nil {
				return nil, false
			}
			out = append(out, b)
		case batchSlotValidNotification:
			continue
		case batchSlotValidCall:
			if len(slot.resolvedRaw) > 0 {
				out = append(out, slot.resolvedRaw)
				continue
			}
			if failedTargetErrCode != 0 && slot.hasLastErr && slot.lastErrCode != failedTargetErrCode && len(slot.lastErrRaw) > 0 {
				out = append(out, slot.lastErrRaw)
				continue
			}
			b, err := sonic.Marshal(&ejrpc.ResponseObject{
				Jsonrpc: "2.0",
				Error:   callErr,
				ID:      slot.rawID,
			})
			if err != nil {
				return nil, false
			}
			out = append(out, b)
		}
	}
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, elem := range out {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(elem)
	}
	buf.WriteByte(']')
	return buf.Bytes(), true
}

func writePartialBatchFailure(c *app.RequestContext, rc *types.RequestContext, plan *partialBatchPlan, status int, callErr *ejrpc.ErrorObject, failedTargetErrCode int) {
	merged, ok := buildPartialBatchFailurePayload(plan, callErr, failedTargetErrCode)
	if !ok {
		return
	}
	// If any valid call already resolved on an earlier attempt, return HTTP 200
	// so JSON-RPC batch clients receive the completed results alongside errors.
	anyResolved := false
	for _, slot := range plan.slots {
		if slot.kind == batchSlotValidCall && len(slot.resolvedRaw) > 0 {
			anyResolved = true
			break
		}
	}
	if anyResolved {
		status = consts.StatusOK
	} else {
		status = normalizePartialBatchFailureStatus(status)
	}
	setReplacedJSONResponse(c, rc, status, merged)
}

// buildPartialBatchRetryPayload constructs a sub-batch containing only the
// unresolved valid calls whose previous attempt failed with retryCode.
func buildPartialBatchRetryPayload(plan *partialBatchPlan, retryCode int) ([]byte, int) {
	var buf bytes.Buffer
	buf.WriteByte('[')
	count := 0
	for i := range plan.slots {
		slot := &plan.slots[i]
		if slot.kind != batchSlotValidCall || len(slot.resolvedRaw) > 0 {
			continue
		}
		if !slot.hasLastErr || slot.lastErrCode != retryCode {
			continue
		}
		if count > 0 {
			buf.WriteByte(',')
		}
		buf.Write(slot.rawReq)
		count++
	}
	buf.WriteByte(']')
	if count == 0 {
		return nil, 0
	}
	return buf.Bytes(), count
}

func normalizePartialBatchFailureStatus(status int) int {
	if status == 0 {
		return consts.StatusOK
	}
	if status < consts.StatusOK ||
		status == consts.StatusNoContent ||
		status == consts.StatusResetContent ||
		status == consts.StatusNotModified {
		return consts.StatusBadGateway
	}
	return status
}

func partialBatchCallError(rc *types.RequestContext, defaultData string) *ejrpc.ErrorObject {
	if rc != nil && rc.ResponseBody != nil && rc.ResponseBody.Error != nil {
		return rc.ResponseBody.Error
	}
	if rc != nil {
		if errObj, ok := rc.Error.(*ejrpc.ErrorObject); ok && errObj != nil {
			return errObj
		}
	}
	return &ejrpc.ErrorObject{
		Code:    ejrpc.InternalErrorCode,
		Message: ejrpc.ServerErrorMsg,
		Data:    defaultData,
	}
}

func decodePartialBatchAttemptEncoding(c *app.RequestContext, rc *types.RequestContext) {
	ce := strings.ToLower(strings.TrimSpace(c.Response.Header.Get("Content-Encoding")))
	if ce == "" || ce == "identity" {
		return
	}
	if ce != "gzip" {
		return
	}
	gz, err := gzip.NewReader(bytes.NewReader(c.Response.Body()))
	if err != nil {
		c.Response.Header.Set("Content-Encoding", "x-invalid-gzip")
		return
	}
	decompressed, readErr := io.ReadAll(io.LimitReader(gz, maxPartialBatchDecompressedBytes+1))
	closeErr := gz.Close()
	if readErr != nil || closeErr != nil || len(decompressed) > maxPartialBatchDecompressedBytes {
		c.Response.Header.Set("Content-Encoding", "x-invalid-gzip")
		return
	}
	rc.ResetResponseErrorKey()
	c.Response.Header.Del("Content-Encoding")
	c.Response.Header.Del("Transfer-Encoding")
	c.Response.SetBody(decompressed)
	c.Response.Header.SetContentLength(len(decompressed))
}

func decodeJSONKey(rawKey string, escaped bool) (string, bool) {
	if !escaped {
		return rawKey, true
	}
	var decoded string
	if err := stdjson.Unmarshal([]byte(`"`+rawKey+`"`), &decoded); err != nil {
		return "", false
	}
	return decoded, true
}

func parseStrictJSONInt(raw []byte) (int, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.IndexAny(trimmed, ".eE+") >= 0 {
		return 0, false
	}
	v, err := strconv.Atoi(string(trimmed))
	if err != nil {
		return 0, false
	}
	return v, true
}

func validateUpstreamErrorObject(errBytes []byte) (code int, ok bool) {
	s := borrowString(errBytes)
	i := jsonscan.SkipSpace(s, 0)
	if i >= len(s) || s[i] != '{' {
		return 0, false
	}
	var (
		hasCode    bool
		hasMessage bool
		parsedCode int
		bad        bool
	)
	_, scanned := jsonscan.ScanObject(s, i, func(rawKey string, keyEscaped bool, vs, ve int) bool {
		key, keyOK := decodeJSONKey(rawKey, keyEscaped)
		if !keyOK {
			bad = true
			return false
		}
		switch key {
		case "code":
			c, cOK := parseStrictJSONInt(errBytes[vs:ve])
			if !cOK {
				bad = true
				return false
			}
			hasCode = true
			parsedCode = c
		case "message":
			val := bytes.TrimSpace(errBytes[vs:ve])
			if len(val) < 2 || val[0] != '"' {
				bad = true
				return false
			}
			hasMessage = true
		}
		return true
	})
	if !scanned || bad || !hasCode || !hasMessage {
		return 0, false
	}
	return parsedCode, true
}

func validateUpstreamBatchItem(item []byte) (normKey string, errCode int, hasErr bool, ok bool) {
	s := borrowString(item)
	i := jsonscan.SkipSpace(s, 0)
	if i >= len(s) || s[i] != '{' {
		return "", 0, false, false
	}
	var (
		seenVersion bool
		versionOK   bool
		seenResult  bool
		seenError   bool
		seenID      bool
		idBytes     []byte
		parsedCode  int
		bad         bool
	)
	_, scanned := jsonscan.ScanObject(s, i, func(rawKey string, keyEscaped bool, vs, ve int) bool {
		key, keyOK := decodeJSONKey(rawKey, keyEscaped)
		if !keyOK {
			bad = true
			return false
		}
		val := item[vs:ve]
		switch key {
		case "jsonrpc":
			seenVersion = true
			var v string
			if err := stdjson.Unmarshal(val, &v); err != nil || v != "2.0" {
				bad = true
				return false
			}
			versionOK = true
		case "result":
			if seenResult {
				bad = true
				return false
			}
			seenResult = true
		case "error":
			if seenError {
				bad = true
				return false
			}
			c, errOK := validateUpstreamErrorObject(val)
			if !errOK {
				bad = true
				return false
			}
			seenError = true
			parsedCode = c
		case "id":
			if seenID {
				bad = true
				return false
			}
			seenID = true
			idBytes = val
		}
		return true
	})
	if !scanned || bad || !seenVersion || !versionOK || !seenID || (seenResult == seenError) {
		return "", 0, false, false
	}
	normID, present, valid := classifyJSONRPCID(idBytes)
	if !present || !valid {
		return "", 0, false, false
	}
	return normalizeJSONRPCIDKey(normID), parsedCode, seenError, true
}

// mergePartialBatchResponse validates and merges an upstream response into
// plan. targetErrCode == 0 denotes the initial attempt (all valid calls were
// sent); targetErrCode != 0 denotes a retry attempt where only unresolved calls
// matching targetErrCode were sent. Calls that succeed or return non-retryable
// errors are locked into slot.resolvedRaw so subsequent retries preserve them.
func mergePartialBatchResponse(plan *partialBatchPlan, upstreamBody []byte, contentEncoding string, targetErrCode int, activeCallCount int) ([]byte, rpcErrorCodes, bool) {
	if plan == nil {
		return nil, nil, false
	}

	if activeCallCount == 0 {
		invalidResps := make([]*ejrpc.ResponseObject, 0, len(plan.slots))
		for _, slot := range plan.slots {
			if slot.kind == batchSlotInvalid {
				invalidResps = append(invalidResps, slot.errResp)
			}
		}
		merged, err := sonic.Marshal(invalidResps)
		if err != nil {
			return nil, nil, false
		}
		return merged, nil, true
	}

	body := upstreamBody
	switch strings.ToLower(strings.TrimSpace(contentEncoding)) {
	case "", "identity":
	case "gzip":
		gz, err := gzip.NewReader(bytes.NewReader(upstreamBody))
		if err != nil {
			return nil, nil, false
		}
		decompressed, readErr := io.ReadAll(io.LimitReader(gz, maxPartialBatchDecompressedBytes+1))
		closeErr := gz.Close()
		if readErr != nil || closeErr != nil || len(decompressed) > maxPartialBatchDecompressedBytes {
			return nil, nil, false
		}
		body = decompressed
	default:
		return nil, nil, false
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || !stdjson.Valid(trimmed) {
		return nil, nil, false
	}

	var elemBounds [][2]int
	switch trimmed[0] {
	case '[':
		rawStr := borrowString(trimmed)
		var badElem bool
		_, scanned := jsonscan.ScanArray(rawStr, 0, func(idx, vs, ve int) bool {
			if idx >= maxInvalidBatchElements || trimmed[vs] != '{' {
				badElem = true
				return false
			}
			elemBounds = append(elemBounds, [2]int{vs, ve})
			return true
		})
		if !scanned || badElem {
			return nil, nil, false
		}
	case '{':
		if activeCallCount != 1 {
			return nil, nil, false
		}
		elemBounds = [][2]int{{0, len(trimmed)}}
	default:
		return nil, nil, false
	}

	type parsedUpstreamItem struct {
		raw     []byte
		errCode int
		hasErr  bool
	}
	upstreamItems := make([]parsedUpstreamItem, len(elemBounds))
	byID := make(map[string][]int, len(elemBounds))
	for idx, b := range elemBounds {
		item := trimmed[b[0]:b[1]]
		key, code, hasErr, valid := validateUpstreamBatchItem(item)
		if !valid {
			return nil, nil, false
		}
		upstreamItems[idx] = parsedUpstreamItem{
			raw:     item,
			errCode: code,
			hasErr:  hasErr,
		}
		byID[key] = append(byID[key], idx)
	}

	codes := rpcErrorCodes{}
	out := make([][]byte, 0, len(plan.slots))
	for i := range plan.slots {
		slot := &plan.slots[i]
		switch slot.kind {
		case batchSlotInvalid:
			b, err := sonic.Marshal(slot.errResp)
			if err != nil {
				return nil, nil, false
			}
			out = append(out, b)
		case batchSlotValidNotification:
			continue
		case batchSlotValidCall:
			if len(slot.resolvedRaw) > 0 {
				out = append(out, slot.resolvedRaw)
				continue
			}
			wasSent := targetErrCode == 0 || (slot.hasLastErr && slot.lastErrCode == targetErrCode)
			if !wasSent {
				if slot.hasLastErr {
					codes[slot.lastErrCode] = struct{}{}
				}
				if len(slot.lastErrRaw) > 0 {
					out = append(out, slot.lastErrRaw)
				}
				continue
			}
			candidates := byID[slot.normID]
			if len(candidates) > 0 {
				matchedIdx := candidates[0]
				byID[slot.normID] = candidates[1:]
				matched := upstreamItems[matchedIdx]
				clonedRaw := bytes.Clone(matched.raw)
				retryableArchive := matched.hasErr && matched.errCode == types.StateBlockNotFound && targetErrCode != types.StateBlockNotFound && targetErrCode != types.CosmosPrecompile
				retryableNative := matched.hasErr && matched.errCode == types.CosmosPrecompile && targetErrCode != types.CosmosPrecompile
				if retryableArchive || retryableNative {
					slot.lastErrCode = matched.errCode
					slot.lastErrRaw = clonedRaw
					slot.hasLastErr = true
					codes[matched.errCode] = struct{}{}
					out = append(out, clonedRaw)
				} else {
					slot.resolvedRaw = clonedRaw
					slot.lastErrRaw = nil
					slot.hasLastErr = false
					if matched.hasErr {
						codes[matched.errCode] = struct{}{}
					}
					out = append(out, clonedRaw)
				}
				continue
			}
			missingResp := &ejrpc.ResponseObject{
				Jsonrpc: "2.0",
				Error: &ejrpc.ErrorObject{
					Code:    ejrpc.InternalErrorCode,
					Message: ejrpc.ServerErrorMsg,
					Data:    "missing upstream batch response",
				},
				ID: slot.rawID,
			}
			b, err := sonic.Marshal(missingResp)
			if err != nil {
				return nil, nil, false
			}
			slot.resolvedRaw = b
			slot.lastErrRaw = nil
			slot.hasLastErr = false
			out = append(out, b)
		}
	}

	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, elem := range out {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(elem)
	}
	buf.WriteByte(']')
	return buf.Bytes(), codes, true
}
