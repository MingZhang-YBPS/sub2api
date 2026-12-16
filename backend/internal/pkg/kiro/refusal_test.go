package kiro

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const testRefusalExplanation = "The selected model cannot continue this conversation. Please select a different model, or start a new conversation, or rewind the current conversation to an earlier point and try a different approach."

// refusalMetadataFrame 按线上 trace 的形状构造拒答帧：stopDetails 在载荷顶层。
func refusalMetadataFrame(t *testing.T, category string) []byte {
	t.Helper()
	return buildEventStreamFrame(t, "metadataEvent", map[string]any{
		"stopDetails": map[string]any{
			"refusal": map[string]any{
				"category":    category,
				"explanation": testRefusalExplanation,
			},
		},
	})
}

func refusalOnlyStream(t *testing.T) *bytes.Buffer {
	t.Helper()
	stream := bytes.NewBuffer(nil)
	_, _ = stream.Write(refusalMetadataFrame(t, "REASONING_EXTRACTION"))
	_, _ = stream.Write(buildEventStreamFrame(t, "contextUsageEvent", map[string]any{"contextUsagePercentage": 13.0}))
	return stream
}

func requireRefusalException(t *testing.T, err error) {
	t.Helper()
	var exc *KiroUpstreamException
	require.ErrorAs(t, err, &exc)
	require.Equal(t, KiroRefusalException, exc.Type)
	require.Equal(t, testRefusalExplanation, exc.Message)
	var body map[string]any
	require.NoError(t, json.Unmarshal(exc.Payload, &body))
	require.Equal(t, "REASONING_EXTRACTION", body["category"])
	require.Equal(t, testRefusalExplanation, body["message"])
}

func TestStreamReturnsRefusalBeforeAnyOutput(t *testing.T) {
	var out bytes.Buffer
	result, err := StreamEventStreamAsAnthropicWithContext(context.Background(), refusalOnlyStream(t), &out, "claude-opus-5-5", 100, KiroRequestContext{ThinkingEnabled: true})
	require.Nil(t, result)
	requireRefusalException(t, err)
	require.Zero(t, out.Len(), "nothing may reach the client before the first output")
}

func TestStreamKeepsOutputWhenRefusalArrivesAfterContent(t *testing.T) {
	stream := bytes.NewBuffer(nil)
	_, _ = stream.Write(textFrame(t, "partial answer"))
	_, _ = stream.Write(refusalMetadataFrame(t, "CYBER"))

	var out bytes.Buffer
	result, err := StreamEventStreamAsAnthropicWithContext(context.Background(), stream, &out, "claude-opus-5-5", 100, KiroRequestContext{})
	require.NoError(t, err)
	require.False(t, result.NoOutput)
	require.Contains(t, out.String(), "partial answer")
	require.Contains(t, out.String(), "message_stop")
}

func TestNonStreamingReturnsRefusalWithoutOutput(t *testing.T) {
	result, err := ParseNonStreamingEventStreamWithContext(refusalOnlyStream(t), "claude-opus-5-5", KiroRequestContext{ThinkingEnabled: true})
	require.Nil(t, result)
	requireRefusalException(t, err)
}

func TestRefusalWithoutExplanationUsesDefaultMessage(t *testing.T) {
	r := refusalFromMetadataEvent("metadataEvent", map[string]any{
		"stopDetails": map[string]any{"refusal": map[string]any{"category": "CYBER"}},
	})
	require.NotNil(t, r)
	exc := r.exception()
	require.Equal(t, kiroRefusalDefaultMessage, exc.Message)
	require.Contains(t, string(exc.Payload), `"category":"CYBER"`)
}

func TestRefusalFromMetadataEventIgnoresOtherEvents(t *testing.T) {
	require.Nil(t, refusalFromMetadataEvent("metadataEvent", map[string]any{"tokenUsage": map[string]any{"outputTokens": 3}}))
	require.Nil(t, refusalFromMetadataEvent("meteringEvent", map[string]any{
		"stopDetails": map[string]any{"refusal": map[string]any{"category": "CYBER"}},
	}))
	// 嵌套在事件名下的形状同样识别。
	require.NotNil(t, refusalFromMetadataEvent("metadataEvent", map[string]any{
		"metadataEvent": map[string]any{"stopDetails": map[string]any{"refusal": map[string]any{"category": "CYBER"}}},
	}))
}

// 线上故障的请求形状：Claude Code 把上一轮的 thinking 块（签名为空）连同工具调用一起回传。
const historyWithThinkingBody = `{
	"model":"claude-opus-5-5",
	"thinking":{"type":"adaptive"},
	"output_config":{"effort":"medium"},
	"messages":[
		{"role":"user","content":"阅读一下这个项目"},
		{"role":"assistant","content":[
			{"type":"thinking","thinking":"The user wants me to read this project.","signature":""},
			{"type":"text","text":"<thinking>tagged reasoning</thinking>\n\nLet me look."},
			{"type":"tool_use","id":"toolu_01","name":"Glob","input":{"pattern":"*"}}
		]},
		{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_01","content":"a.go"}]}
	]
}`

func historyAssistantContent(t *testing.T, payload []byte) string {
	t.Helper()
	var found []string
	gjson.GetBytes(payload, "conversationState.history").ForEach(func(_, msg gjson.Result) bool {
		if c := msg.Get("assistantResponseMessage.content"); c.Exists() && msg.Get("assistantResponseMessage.toolUses").IsArray() {
			found = append(found, c.String())
		}
		return true
	})
	require.Len(t, found, 1)
	return found[0]
}

func TestBuildKiroPayloadDropsHistoryThinkingForOutputConfigModels(t *testing.T) {
	for _, model := range []string{"claude-opus-5.5", "claude-sonnet-5.5", "claude-haiku-5.5", "claude-opus-4.7"} {
		t.Run(model, func(t *testing.T) {
			result, err := BuildKiroPayloadWithContext([]byte(historyWithThinkingBody), model, "", "AI_EDITOR", nil)
			require.NoError(t, err)
			require.NotContains(t, string(result.Payload), "The user wants me to read this project.")
			require.NotContains(t, string(result.Payload), "tagged reasoning")
			content := historyAssistantContent(t, result.Payload)
			require.NotContains(t, content, thinkingStartTag)
			require.Equal(t, "Let me look.", content)
			require.Equal(t, "toolu_01", gjson.GetBytes(result.Payload, "conversationState.currentMessage.userInputMessage.userInputMessageContext.toolResults.0.toolUseId").String())
		})
	}
}

func TestBuildKiroPayloadKeepsHistoryThinkingForLegacyModels(t *testing.T) {
	result, err := BuildKiroPayloadWithContext([]byte(historyWithThinkingBody), "claude-sonnet-4.5", "", "AI_EDITOR", nil)
	require.NoError(t, err)
	content := historyAssistantContent(t, result.Payload)
	require.Contains(t, content, thinkingStartTag+"The user wants me to read this project.")
	require.Contains(t, content, "Let me look.")
}

func TestBuildAssistantMessageStructToolOnlyAfterDroppingThinking(t *testing.T) {
	msg := gjson.Parse(`{"role":"assistant","content":[
		{"type":"thinking","thinking":"only reasoning","signature":""},
		{"type":"tool_use","id":"toolu_01","name":"Bash","input":{"command":"ls"}}
	]}`)
	result := buildAssistantMessageStruct(msg, "claude-opus-5.5", nil)
	require.Equal(t, " ", result.Content)
	require.Len(t, result.ToolUses, 1)
}
