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

// KiroRefusalException 是上游拒答且没有任何输出时合成的失败类型。
//
// Kiro 拒答不发 exception 帧，而是在 metadataEvent 里带 stopDetails.refusal
// （category 如 REASONING_EXTRACTION、CYBER，explanation 是给用户的说明），
// 之后正常结束流。以前这种回复被当成空的正常回复，客户端只看到一条空消息。
// 拒答针对的是整段对话，换号重试结果相同，调用方按 400 把 explanation 回给客户端。
const KiroRefusalException = "KiroRefusal"

const kiroRefusalDefaultMessage = "The model declined to continue this conversation. Start a new conversation, or rewind to an earlier point and try a different approach."

// kiroRefusal 是 metadataEvent.stopDetails.refusal 的内容。
type kiroRefusal struct {
	Category    string
	Explanation string
}

// refusalFromMetadataEvent 从 metadataEvent 里取出 stopDetails.refusal；不是拒答时返回 nil。
func refusalFromMetadataEvent(eventType string, event map[string]any) *kiroRefusal {
	if eventType != "metadataEvent" && eventType != "messageMetadataEvent" {
		return nil
	}
	stopDetails, ok := nestedEvent(event, eventType)["stopDetails"].(map[string]any)
	if !ok {
		return nil
	}
	refusal, ok := stopDetails["refusal"].(map[string]any)
	if !ok {
		return nil
	}
	return &kiroRefusal{
		Category:    strings.TrimSpace(getString(refusal, "category")),
		Explanation: strings.TrimSpace(getString(refusal, "explanation")),
	}
}

// exception 把拒答转成 KiroUpstreamException，载荷与 Kiro 错误体同构（message / reason）。
func (r *kiroRefusal) exception() *KiroUpstreamException {
	message := r.Explanation
	if message == "" {
		message = kiroRefusalDefaultMessage
	}
	body := map[string]any{"message": message, "reason": "REFUSAL"}
	if r.Category != "" {
		body["category"] = r.Category
	}
	payload, _ := json.Marshal(body)
	return &KiroUpstreamException{
		Type:    KiroRefusalException,
		Message: message,
		Payload: payload,
	}
}
