package kiro

import (
	"encoding/json"
	"strings"
)

// KiroUpstreamException 是 Kiro 在事件流中下发的失败：:message-type 为 exception
// （类型在 :exception-type）或 error（类型在 :error-code）的帧。这类帧不带
// :event-type，以前被当成无关事件丢掉，客户端拿到的是 HTTP 200 的空回复。
type KiroUpstreamException struct {
	Type    string // 如 ValidationException、ThrottlingException；error 帧为 error code
	Message string
	// Payload 是帧载荷原文（通常是 {"message":...,"reason":...}），调用方据此按 HTTP 错误
	// 体复用现有分类；超过 kiroUpstreamExceptionPayloadLimit 时截断。
	Payload []byte
	// PartialUsage 只在流式转换已向客户端输出后才有：截至异常的用量（输入估算与缓存模拟、
	// 已输出内容的本地计数、已收到的 credits）。此时不能换号，调用方按流中断记录这部分用量。
	PartialUsage *Usage
}

func (e *KiroUpstreamException) Error() string {
	if e.Message == "" {
		return "kiro upstream exception: " + e.Type
	}
	return "kiro upstream exception: " + e.Type + ": " + e.Message
}

// KiroContentLengthExceededException 表示输出达到上限：按 stop_reason max_tokens 正常收尾，不当失败。
const KiroContentLengthExceededException = "ContentLengthExceededException"

// KiroModelRefusalException 是本地合成的异常类型：上游在 metadataEvent 里以
// stopDetails.refusal 拒绝继续本次对话（如 category=REASONING_EXTRACTION）。
// 上游没有下发 exception 帧，这类拒绝以前按 end_turn 正常收尾，客户端只看到一段
// 思考、没有正文和工具调用，也不会重试。改为按上游失败返回：已有输出时以流内错误
// 收尾（Codex 收到 response.failed 后自动重试），输出开始前直接回错误、不换号。
// 同一内容重发通常能通过，所以不对账号做任何处理。
const KiroModelRefusalException = "ModelRefusalException"

// upstreamRefusalFromEvent 返回事件里的上游拒绝；不是拒绝时返回 nil。
// metadataEvent 载荷形如 {"stopDetails":{"refusal":{"category":...,"explanation":...}},"stopReason":...}，
// 也兼容外层再包一层 {"metadataEvent":{...}}。
func upstreamRefusalFromEvent(event map[string]any, rawPayload []byte) *KiroUpstreamException {
	if event == nil {
		return nil
	}
	refusal := refusalDetails(event)
	if refusal == nil {
		for _, key := range []string{"metadataEvent", "messageMetadataEvent"} {
			if nested, ok := event[key].(map[string]any); ok {
				if refusal = refusalDetails(nested); refusal != nil {
					break
				}
			}
		}
	}
	if refusal == nil {
		return nil
	}
	category := exceptionPayloadString(refusal, "category", "type")
	if category == "" {
		category = "UNSPECIFIED"
	}
	message := "upstream model refused to continue this conversation (" + category + ")"
	if explanation := exceptionPayloadString(refusal, "explanation", "message"); explanation != "" {
		message += ": " + explanation
	}
	payload := rawPayload
	if len(payload) > kiroUpstreamExceptionPayloadLimit {
		payload = payload[:kiroUpstreamExceptionPayloadLimit]
	}
	return &KiroUpstreamException{
		Type:    KiroModelRefusalException,
		Message: message,
		Payload: append([]byte(nil), payload...),
	}
}

func refusalDetails(m map[string]any) map[string]any {
	details, ok := m["stopDetails"].(map[string]any)
	if !ok {
		return nil
	}
	refusal, ok := details["refusal"].(map[string]any)
	if !ok {
		return nil
	}
	return refusal
}

// IsKiroModelRefusal 判断异常是否为上游拒绝继续对话（见 KiroModelRefusalException），
// 含连续拒绝后升级的 KiroModelRefusalPersistentException。
func IsKiroModelRefusal(exc *KiroUpstreamException) bool {
	return exc != nil && (exc.Type == KiroModelRefusalException || exc.Type == KiroModelRefusalPersistentException)
}

// KiroModelRefusalPersistentException 表示同一对话已连续被上游拒绝多次（调用方统计后升级）。
// 这时重试基本不会成功，只会继续消耗额度：按不可重试的请求错误返回，提示用户新开会话。
const KiroModelRefusalPersistentException = "ModelRefusalPersistentException"

// IsKiroModelRefusalPersistent 判断异常是否为连续拒绝后的不可重试拒绝。
func IsKiroModelRefusalPersistent(exc *KiroUpstreamException) bool {
	return exc != nil && exc.Type == KiroModelRefusalPersistentException
}

const kiroUpstreamExceptionPayloadLimit = 4096

// upstreamExceptionFromFrame 返回帧携带的上游失败；普通事件帧返回 nil。
func upstreamExceptionFromFrame(msg *eventStreamMessage) *KiroUpstreamException {
	if msg == nil {
		return nil
	}
	var typ string
	switch strings.ToLower(strings.TrimSpace(msg.MessageType)) {
	case "exception":
		typ = msg.ExceptionType
	case "error":
		typ = msg.ErrorCode
	default:
		return nil
	}
	payload := msg.Payload
	if len(payload) > kiroUpstreamExceptionPayloadLimit {
		payload = payload[:kiroUpstreamExceptionPayloadLimit]
	}
	message := strings.TrimSpace(msg.ErrorMessage)
	var body map[string]any
	if json.Unmarshal(msg.Payload, &body) == nil {
		if message == "" {
			message = exceptionPayloadString(body, "message", "Message", "errorMessage")
		}
		if typ == "" {
			typ = exceptionPayloadString(body, "__type", "type", "errorCode")
			// AWS 的 __type 形如 "com.amazon.aws.codewhisperer#ValidationException"
			if i := strings.LastIndexByte(typ, '#'); i >= 0 {
				typ = typ[i+1:]
			}
		}
	} else if message == "" {
		message = strings.TrimSpace(string(payload))
	}
	if typ = strings.TrimSpace(typ); typ == "" {
		typ = "UnknownUpstreamError"
	}
	return &KiroUpstreamException{
		Type:    typ,
		Message: message,
		Payload: append([]byte(nil), payload...),
	}
}

func exceptionPayloadString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}
