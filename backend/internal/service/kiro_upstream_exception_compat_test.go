//go:build unit

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	kiropkg "github.com/Wei-Shaw/sub2api/internal/pkg/kiro"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// forwardKiroCompatWithUpstreamFrames 让 Kiro 上游回一段事件流，经 Chat Completions /
// Responses（含 compact）入口走完整的转换链路。
func forwardKiroCompatWithUpstreamFrames(t *testing.T, endpoint string, stream bool, frames ...[]byte) (*ForwardResult, error, *httptest.ResponseRecorder, *stubKiroCooldownStore, *queuedHTTPUpstream) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	streamFlag := strconv.FormatBool(stream)
	var path, reqBody string
	switch endpoint {
	case "chat_completions":
		path = "/v1/chat/completions"
		reqBody = `{"model":"claude-sonnet-4-6","stream":` + streamFlag + `,"messages":[{"role":"user","content":"hi"}]}`
	case "responses":
		path = "/v1/responses"
		reqBody = `{"model":"claude-sonnet-4-6","stream":` + streamFlag + `,"input":[{"role":"user","content":"hi"}]}`
	case "responses_compact":
		path = "/v1/responses"
		reqBody = `{"model":"claude-sonnet-4-6","stream":` + streamFlag + `,"input":[{"role":"user","content":"hi"},{"type":"compaction_trigger"}]}`
	default:
		t.Fatalf("unknown endpoint %q", endpoint)
	}

	upstreamBody := bytes.NewBuffer(nil)
	for _, f := range frames {
		_, _ = upstreamBody.Write(f)
	}
	upstream := &queuedHTTPUpstream{responses: []*http.Response{{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/vnd.amazon.eventstream"}},
		Body:       io.NopCloser(upstreamBody),
	}}}
	cooldown := &stubKiroCooldownStore{}
	svc := &GatewayService{
		httpUpstream:        upstream,
		kiroCooldownStore:   cooldown,
		tlsFPProfileService: &TLSFingerprintProfileService{},
		cfg:                 &config.Config{Gateway: config.GatewayConfig{MaxLineSize: defaultMaxLineSize}},
		rateLimitService:    &RateLimitService{},
	}
	account := &Account{
		ID: 32, Name: "kiro-compat-exception", Platform: PlatformKiro, Type: AccountTypeOAuth,
		Status: StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{
			"access_token": "kiro-access-token",
			"profile_arn":  "arn:aws:codewhisperer:us-east-1:000000000000:profile/TEST",
		},
	}
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(reqBody)))
	c.Request.Header.Set("Content-Type", "application/json")

	parsed := &ParsedRequest{Group: kiroCacheGroup(1)}
	var result *ForwardResult
	var err error
	if endpoint == "chat_completions" {
		result, err = svc.ForwardAsChatCompletions(context.Background(), c, account, []byte(reqBody), parsed)
	} else {
		result, err = svc.ForwardAsResponses(context.Background(), c, account, []byte(reqBody), parsed)
	}
	return result, err, rec, cooldown, upstream
}

// Chat Completions / Responses 与 /v1/messages 一致：输出前的 Kiro 流内异常按对应 HTTP 错误处理。
func TestKiroCompatEndpointsHandleInStreamExceptions(t *testing.T) {
	for _, endpoint := range []string{"chat_completions", "responses"} {
		errTypePath := "error.type"
		if endpoint == "responses" {
			errTypePath = "error.code"
		}
		for _, stream := range []bool{true, false} {
			name := fmt.Sprintf("%s/stream=%v", endpoint, stream)

			t.Run(name+"/input_too_long_returns_400", func(t *testing.T) {
				result, err, rec, _, upstream := forwardKiroCompatWithUpstreamFrames(t, endpoint, stream,
					buildKiroExceptionFrame(t, "ValidationException", `{"message":"Input is too long."}`))
				require.Error(t, err)
				require.Nil(t, result, "a failed request must not be billed")
				var failoverErr *UpstreamFailoverError
				require.NotErrorAs(t, err, &failoverErr, "a request-level error must not fail over")
				require.Equal(t, http.StatusBadRequest, rec.Code)
				require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
				require.Equal(t, kiroInputTooLongMessage, gjson.Get(rec.Body.String(), "error.message").String())
				require.Equal(t, "invalid_request_error", gjson.Get(rec.Body.String(), errTypePath).String())
				require.Len(t, upstream.requests, 1)
			})

			t.Run(name+"/throttling_fails_over_with_cooldown", func(t *testing.T) {
				result, err, rec, cooldown, _ := forwardKiroCompatWithUpstreamFrames(t, endpoint, stream,
					buildKiroExceptionFrame(t, "ThrottlingException", `{"message":"Rate exceeded"}`))
				require.Nil(t, result)
				var failoverErr *UpstreamFailoverError
				require.ErrorAs(t, err, &failoverErr)
				require.Equal(t, http.StatusTooManyRequests, failoverErr.StatusCode)
				require.Len(t, cooldown.mark429Keys, 1, "in-stream throttling must cool the account down")
				require.Zero(t, rec.Body.Len(), "failover must not write a response")
			})
		}
	}
}

func TestKiroResponsesCompactionHandlesInStreamExceptions(t *testing.T) {
	for _, stream := range []bool{true, false} {
		t.Run(fmt.Sprintf("stream=%v/throttling_fails_over", stream), func(t *testing.T) {
			result, err, rec, cooldown, _ := forwardKiroCompatWithUpstreamFrames(t, "responses_compact", stream,
				buildKiroExceptionFrame(t, "ThrottlingException", `{"message":"Rate exceeded"}`))
			require.Nil(t, result)
			var failoverErr *UpstreamFailoverError
			require.ErrorAs(t, err, &failoverErr)
			require.Equal(t, http.StatusTooManyRequests, failoverErr.StatusCode)
			require.Len(t, cooldown.mark429Keys, 1)
			require.Zero(t, rec.Body.Len())
		})

		t.Run(fmt.Sprintf("stream=%v/input_too_long_without_tool_outputs_fails_as_context_length", stream), func(t *testing.T) {
			result, err, rec, _, upstream := forwardKiroCompatWithUpstreamFrames(t, "responses_compact", stream,
				buildKiroExceptionFrame(t, "ValidationException", `{"message":"Input is too long."}`))
			require.Error(t, err)
			require.Nil(t, result)
			var failoverErr *UpstreamFailoverError
			require.NotErrorAs(t, err, &failoverErr)
			require.Len(t, upstream.requests, 1, "no tool outputs to trim, so no retry")
			require.Contains(t, rec.Body.String(), `"context_length_exceeded"`)
			require.NotContains(t, rec.Body.String(), `"type":"compaction"`)
		})
	}
}

// anthropicPartialSSE 是只有开头、没有结束事件的 Anthropic 流。
func anthropicPartialSSE(text string) string {
	block, _ := json.Marshal(text)
	return strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_cmp","type":"message","role":"assistant","content":[],"model":"claude-sonnet-4.5","usage":{"input_tokens":1000,"output_tokens":0}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":` + string(block) + `}}`,
		``,
		``,
	}, "\n")
}

func kiroExceptionSSE(typ, payload string) string {
	exc := &kiropkg.KiroUpstreamException{Type: typ, Payload: []byte(payload)}
	if msg := gjson.Get(payload, "message").String(); msg != "" {
		exc.Message = msg
	}
	return kiroUpstreamExceptionSSE(exc)
}

func sseResponse(body string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}
}

// Kiro 流内「输入太长」和上下文已满一样触发一次截断重试。
func TestCompactionKiroContextLengthExceptionRetriesOnce(t *testing.T) {
	calls := 0
	retry := func() (*http.Response, error) {
		calls++
		return sseResponse(anthropicStopSSE("<summary>ok</summary>", "end_turn", 1200)), nil
	}
	rec, result, err := runCompactionHandler(t, kiroExceptionSSE("ValidationException", `{"message":"Input is too long."}`), true, retry)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, 1, calls)
	require.Contains(t, rec.Body.String(), `"type":"compaction"`)
}

func TestCompactionKiroContextLengthExceptionRetryStillTooLongFails(t *testing.T) {
	retry := func() (*http.Response, error) {
		return sseResponse(kiroExceptionSSE("ValidationException", `{"message":"Input is too long."}`)), nil
	}
	rec, result, err := runCompactionHandler(t, kiroExceptionSSE("ValidationException", `{"message":"Input is too long."}`), false, retry)
	require.Error(t, err)
	require.Nil(t, result)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Equal(t, "context_length_exceeded", gjson.Get(rec.Body.String(), "error.code").String())
	require.Equal(t, kiroCompactionOverflowMessage, gjson.Get(rec.Body.String(), "error.message").String())
}

// 客户端还没收到任何字节时，其它 Kiro 异常原样交回调用方（换号或回 4xx），不在这里写响应。
func TestCompactionKiroExceptionBeforeOutputIsReturnedUnwritten(t *testing.T) {
	for _, stream := range []bool{true, false} {
		rec, result, err := runCompactionHandler(t,
			anthropicPartialSSE("half a summ")+kiroExceptionSSE("InternalServerException", `{"message":"boom"}`), stream, nil)
		require.Nil(t, result)
		exc := kiroUpstreamExceptionFromError(err)
		require.NotNil(t, exc, "stream=%v: want the Kiro exception back, got %v", stream, err)
		require.Equal(t, "InternalServerException", exc.Type)
		require.Zero(t, rec.Body.Len())
	}
}

// 流没有正常结束时，半截摘要不能当成功交给 Codex。
func TestCompactionInterruptedStreamFailsInsteadOfPartialSummary(t *testing.T) {
	interruptedEvent := "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"stream interrupted\"}}\n\n"
	for name, sse := range map[string]string{
		"error event":         anthropicPartialSSE("half a summ") + interruptedEvent,
		"missing final event": anthropicPartialSSE("half a summ"),
	} {
		t.Run(name, func(t *testing.T) {
			rec, result, err := runCompactionHandler(t, sse, false, nil)
			require.Error(t, err)
			require.Nil(t, result)
			require.Equal(t, http.StatusBadGateway, rec.Code)
			require.NotContains(t, rec.Body.String(), `"type":"compaction"`)

			rec, result, err = runCompactionHandler(t, sse, true, nil)
			require.Error(t, err)
			require.Nil(t, result)
			require.Contains(t, rec.Body.String(), "response.failed")
			require.NotContains(t, rec.Body.String(), `"type":"compaction"`)
		})
	}
}

// compat 入口与 /v1/messages 一致：已有输出后的 Kiro 异常不转 403 failover，按流中断返回普通错误并记录用量。
func TestKiroCompatStreamExceptionAfterOutputRecordsPartialUsage(t *testing.T) {
	for _, endpoint := range []string{"chat_completions", "responses"} {
		t.Run(endpoint, func(t *testing.T) {
			result, err, rec, _, _ := forwardKiroCompatWithUpstreamFrames(t, endpoint, true,
				buildKiroEventStreamFrame(t, "assistantResponseEvent", map[string]any{
					"assistantResponseEvent": map[string]any{"content": "partial"},
				}),
				buildKiroEventStreamFrame(t, "meteringEvent", map[string]any{"meteringEvent": map[string]any{"usage": 0.2}}),
				buildKiroExceptionFrame(t, "InternalServerException", `{"message":"boom"}`),
			)
			require.Error(t, err)
			var failoverErr *UpstreamFailoverError
			require.NotErrorAs(t, err, &failoverErr)
			require.NotNil(t, result)
			require.Positive(t, result.Usage.OutputTokens)
			require.InDelta(t, 0.2, result.Usage.KiroCredits, 1e-9)
			require.Contains(t, rec.Body.String(), "partial")
		})
	}
}

// kiroRefusalFrame 模拟线上抓到的拒绝帧：metadataEvent 里带 stopDetails.refusal。
// 每次调用都清零连续拒绝计数，让单次拒绝的用例互不影响；测升级的用例用 kiroRefusalFrameKeepCount。
func kiroRefusalFrame(t *testing.T) []byte {
	t.Helper()
	defaultKiroRefusalTracker.reset()
	return kiroRefusalFrameKeepCount(t)
}

func kiroRefusalFrameKeepCount(t *testing.T) []byte {
	t.Helper()
	return buildKiroEventStreamFrame(t, "metadataEvent", map[string]any{
		"stopDetails": map[string]any{
			"refusal": map[string]any{
				"category":    "REASONING_EXTRACTION",
				"explanation": "The selected model cannot continue this conversation.",
			},
		},
		"stopReason": "CONTENT_FILTERED",
	})
}

// responsesFailedEvent 返回 SSE 里 response.failed 事件的 data。
func responsesFailedEvent(t *testing.T, body string) string {
	t.Helper()
	marker := "event: response.failed\ndata: "
	i := strings.Index(body, marker)
	require.GreaterOrEqual(t, i, 0, "want a response.failed event, got: %s", body)
	rest := body[i+len(marker):]
	if j := strings.Index(rest, "\n"); j >= 0 {
		rest = rest[:j]
	}
	return rest
}

// 已有输出后上游拒绝：Responses 必须以 response.failed 收尾，且错误码不能落在 Codex 的
// 终止类错误码里（quota / cyber_policy / invalid_prompt 等），Codex 才会自动重试。
// 不换号、不冷却账号，并记录截至此刻的用量。
func TestKiroResponsesStreamRefusalAfterOutputEndsWithRetryableFailure(t *testing.T) {
	result, err, rec, cooldown, upstream := forwardKiroCompatWithUpstreamFrames(t, "responses", true,
		buildKiroEventStreamFrame(t, "assistantResponseEvent", map[string]any{
			"assistantResponseEvent": map[string]any{"content": "partial"},
		}),
		buildKiroEventStreamFrame(t, "meteringEvent", map[string]any{"meteringEvent": map[string]any{"usage": 1.5}}),
		kiroRefusalFrame(t),
	)
	require.Error(t, err)
	var failoverErr *UpstreamFailoverError
	require.NotErrorAs(t, err, &failoverErr, "output already reached the client; must not fail over")
	var exc *kiropkg.KiroUpstreamException
	require.ErrorAs(t, err, &exc)
	require.True(t, kiropkg.IsKiroModelRefusal(exc))

	body := rec.Body.String()
	require.Contains(t, body, "partial")
	require.NotContains(t, body, "response.completed", "a refused turn must not look like a normal completion")
	failed := responsesFailedEvent(t, body)
	code := gjson.Get(failed, "response.error.code").String()
	require.NotEmpty(t, code)
	for _, terminal := range []string{"insufficient_quota", "credit_balance_exhausted", "usage_not_included", "cyber_policy",
		"bio_policy", "misalignment_policy_violation", "invalid_prompt", "context_length_exceeded",
		"organization_spend_limit_exceeded", "project_spend_limit_exceeded"} {
		require.NotEqual(t, terminal, code, "Codex treats %q as terminal and will not retry", terminal)
	}
	require.Contains(t, gjson.Get(failed, "response.error.message").String(), "REASONING_EXTRACTION")

	require.NotNil(t, result, "usage produced before the refusal must be recorded")
	require.InDelta(t, 1.5, result.Usage.KiroCredits, 1e-9)
	require.Empty(t, cooldown.mark429Keys, "a refusal must not cool the account down")
	require.Len(t, upstream.requests, 1)
}

// 输出开始前上游拒绝：直接回 502 和明确文案（客户端按可重试错误重发），不换号、不冷却、不计费。
func TestKiroCompatRefusalBeforeOutputDoesNotFailOver(t *testing.T) {
	for _, endpoint := range []string{"chat_completions", "responses"} {
		for _, stream := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/stream=%v", endpoint, stream), func(t *testing.T) {
				result, err, rec, cooldown, upstream := forwardKiroCompatWithUpstreamFrames(t, endpoint, stream, kiroRefusalFrame(t))
				require.Error(t, err)
				require.Nil(t, result, "a refused request must not be billed")
				var failoverErr *UpstreamFailoverError
				require.NotErrorAs(t, err, &failoverErr, "a refusal targets the conversation, not the account")
				require.Equal(t, http.StatusBadGateway, rec.Code)
				require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
				require.Equal(t, kiroModelRefusalClientMessage, gjson.Get(rec.Body.String(), "error.message").String())
				require.Empty(t, cooldown.mark429Keys)
				require.Len(t, upstream.requests, 1)
			})
		}
	}
}

// /v1/messages（Claude Code）同样：输出前拒绝直接回错误，不换号。
func TestForwardKiroMessagesRefusalBeforeOutputDoesNotFailOver(t *testing.T) {
	for _, stream := range []bool{true, false} {
		result, err, rec, upstream := forwardKiroWithUpstreamFrames(t, stream, kiroRefusalFrame(t))
		require.Error(t, err, "stream=%v", stream)
		require.Nil(t, result)
		var failoverErr *UpstreamFailoverError
		require.NotErrorAs(t, err, &failoverErr)
		require.Equal(t, http.StatusBadGateway, rec.Code)
		require.Equal(t, kiroModelRefusalClientMessage, gjson.Get(rec.Body.String(), "error.message").String())
		require.Len(t, upstream.requests, 1)
	}
}

func TestKiroUpstreamExceptionStatusRefusalIsServerError(t *testing.T) {
	exc := &kiropkg.KiroUpstreamException{
		Type:    kiropkg.KiroModelRefusalException,
		Message: "upstream model refused (REASONING_EXTRACTION): usage limit reached quota exceeded too many requests",
	}
	require.Equal(t, http.StatusInternalServerError, kiroUpstreamExceptionStatus(exc),
		"refusal wording must never be mistaken for quota or throttling")
}

func kiroRefusalAfterOutputFrames(t *testing.T) [][]byte {
	t.Helper()
	return [][]byte{
		buildKiroEventStreamFrame(t, "assistantResponseEvent", map[string]any{
			"assistantResponseEvent": map[string]any{"content": "partial"},
		}),
		kiroRefusalFrameKeepCount(t),
	}
}

func kiroSuccessFrames(t *testing.T) [][]byte {
	t.Helper()
	return [][]byte{
		buildKiroEventStreamFrame(t, "assistantResponseEvent", map[string]any{
			"assistantResponseEvent": map[string]any{"content": "ok"},
		}),
		buildKiroEventStreamFrame(t, "metadataEvent", map[string]any{"stopReason": "END_TURN"}),
	}
}

// 同一对话连续被拒：前两次按可重试（api_error），第三次升级为 invalid_prompt（Codex 不再重试并展示文案）；
// 之后同一对话再被拒也直接不可重试，成功一次后计数清零，恢复为可重试。
func TestKiroResponsesRefusalEscalatesAfterConsecutiveRefusals(t *testing.T) {
	defaultKiroRefusalTracker.reset()
	t.Cleanup(defaultKiroRefusalTracker.reset)

	failedCode := func() string {
		t.Helper()
		_, err, rec, cooldown, _ := forwardKiroCompatWithUpstreamFrames(t, "responses", true, kiroRefusalAfterOutputFrames(t)...)
		require.Error(t, err)
		require.Empty(t, cooldown.mark429Keys)
		return gjson.Get(responsesFailedEvent(t, rec.Body.String()), "response.error.code").String()
	}

	require.Equal(t, "api_error", failedCode(), "1st refusal is retryable")
	require.Equal(t, "api_error", failedCode(), "2nd refusal is retryable")

	_, err, rec, _, _ := forwardKiroCompatWithUpstreamFrames(t, "responses", true, kiroRefusalAfterOutputFrames(t)...)
	require.Error(t, err)
	failed := responsesFailedEvent(t, rec.Body.String())
	require.Equal(t, "invalid_prompt", gjson.Get(failed, "response.error.code").String(), "3rd refusal must stop Codex retries")
	require.Equal(t, kiroModelRefusalPersistentClientMessage, gjson.Get(failed, "response.error.message").String())
	var exc *kiropkg.KiroUpstreamException
	require.ErrorAs(t, err, &exc)
	require.True(t, kiropkg.IsKiroModelRefusalPersistent(exc))

	require.Equal(t, "invalid_prompt", failedCode(), "the conversation stays non-retryable until it succeeds")

	result, err, _, _, _ := forwardKiroCompatWithUpstreamFrames(t, "responses", true, kiroSuccessFrames(t)...)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, "api_error", failedCode(), "a success resets the count")
}

// 输出开始前连续被拒（线上多见：只有思考、还没写出任何字节就被拒）：前两次 502（可重试），
// 第三次 400 + 新开会话的文案（Codex 按 InvalidRequest 不再重试）。
func TestKiroResponsesRefusalBeforeOutputEscalatesTo400(t *testing.T) {
	t.Cleanup(defaultKiroRefusalTracker.reset)
	for _, stream := range []bool{true, false} {
		defaultKiroRefusalTracker.reset()
		for i, want := range []int{http.StatusBadGateway, http.StatusBadGateway, http.StatusBadRequest} {
			result, err, rec, cooldown, upstream := forwardKiroCompatWithUpstreamFrames(t, "responses", stream,
				buildKiroEventStreamFrame(t, "reasoningContentEvent", map[string]any{"text": "thinking"}),
				kiroRefusalFrameKeepCount(t))
			require.Error(t, err)
			require.Nil(t, result)
			var failoverErr *UpstreamFailoverError
			require.NotErrorAs(t, err, &failoverErr)
			require.Equal(t, want, rec.Code, "stream=%v attempt %d", stream, i+1)
			require.Empty(t, cooldown.mark429Keys)
			require.Len(t, upstream.requests, 1)
			if want == http.StatusBadRequest {
				require.Equal(t, kiroModelRefusalPersistentClientMessage, gjson.Get(rec.Body.String(), "error.message").String())
			}
		}
	}
}

func TestKiroUpstreamExceptionStatusPersistentRefusalIs400(t *testing.T) {
	exc := &kiropkg.KiroUpstreamException{Type: kiropkg.KiroModelRefusalPersistentException, Message: "refused"}
	require.Equal(t, http.StatusBadRequest, kiroUpstreamExceptionStatus(exc))
	require.True(t, kiropkg.IsKiroModelRefusal(exc))
}

func TestKiroRefusalTracker(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	tr := newKiroRefusalTracker()
	tr.now = func() time.Time { return now }

	require.Zero(t, tr.recordRefusal(""), "no conversation id: not tracked")
	require.Equal(t, 1, tr.recordRefusal("c1"))
	require.Equal(t, 2, tr.recordRefusal("c1"))
	require.Equal(t, 1, tr.recordRefusal("c2"), "conversations are counted separately")
	tr.recordSuccess("c1")
	require.Equal(t, 1, tr.recordRefusal("c1"), "success resets")
	now = now.Add(kiroRefusalTrackerTTL + time.Minute)
	require.Equal(t, 1, tr.recordRefusal("c1"), "stale count expires")
}

func TestEscalateKiroRefusal(t *testing.T) {
	tr := newKiroRefusalTracker()
	refusal := func() *kiropkg.KiroUpstreamException {
		return &kiropkg.KiroUpstreamException{Type: kiropkg.KiroModelRefusalException, Message: "refused"}
	}
	other := &kiropkg.KiroUpstreamException{Type: "InternalServerException"}
	require.Same(t, other, escalateKiroRefusal(tr, "c", other), "non-refusal exceptions pass through")

	require.Equal(t, kiropkg.KiroModelRefusalException, escalateKiroRefusal(tr, "c", refusal()).Type)
	require.Equal(t, kiropkg.KiroModelRefusalException, escalateKiroRefusal(tr, "c", refusal()).Type)
	third := escalateKiroRefusal(tr, "c", refusal())
	require.Equal(t, kiropkg.KiroModelRefusalPersistentException, third.Type)
	require.Contains(t, third.Message, "3 times in a row")

	t.Setenv("SUB2API_KIRO_REFUSAL_PERSISTENT_AFTER", "0")
	require.Equal(t, kiropkg.KiroModelRefusalException, escalateKiroRefusal(tr, "c", refusal()).Type, "0 disables escalation")
}
