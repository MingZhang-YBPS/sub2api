package kiro

import (
	"encoding/json"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestStripThinkingSegments(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"chat completions reasoning_content", "<thinking>R</thinking>\nLet me check.", "Let me check."},
		{"thinking part without separator", "<thinking>R</thinking>Let me check.", "Let me check."},
		{"strict shape", "<thinking>R</thinking>\n\nLet me check.", "Let me check."},
		{"reasoning only", "<thinking>R</thinking>", ""},
		{"several segments", "<thinking>a</thinking>one <thinking>b</thinking>two", "one two"},
		{"no end tag keeps text", "<thinking>unterminated", "<thinking>unterminated"},
		{"quoted literal tag kept", "use the `<thinking>` tag, then `</thinking>`", "use the `<thinking>` tag, then `</thinking>`"},
		{"fenced literal tag kept", "```\n<thinking>x</thinking>\n```", "```\n<thinking>x</thinking>\n```"},
		{"plain text untouched", "nothing to strip", "nothing to strip"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, stripThinkingSegments(tt.in))
		})
	}
}

func TestBuildAssistantMessageStructStripsInlineThinkingForOutputConfigModels(t *testing.T) {
	msg := gjson.Parse(`{"role":"assistant","content":[
		{"type":"text","text":"<thinking>SECRET_REASONING</thinking>\nLet me check."},
		{"type":"tool_use","id":"toolu_01","name":"Bash","input":{"command":"ls"}}
	]}`)
	result := buildAssistantMessageStruct(msg, "claude-sonnet-5.5", nil)
	require.Equal(t, "Let me check.", result.Content)
	require.Len(t, result.ToolUses, 1)

	str := gjson.Parse(`{"role":"assistant","content":"<thinking>SECRET_REASONING</thinking>Done."}`)
	require.Equal(t, "Done.", buildAssistantMessageStruct(str, "claude-opus-5.5", nil).Content)
}

func TestBuildAssistantMessageStructKeepsInlineTextForLegacyModels(t *testing.T) {
	// 4.6 之前的模型保持原有的严格解析：单个换行分隔时不拆标签，原样回放。
	msg := gjson.Parse(`{"role":"assistant","content":"<thinking>R</thinking>\nLet me check."}`)
	require.Equal(t, "<thinking>R</thinking>\nLet me check.", buildAssistantMessageStruct(msg, "claude-sonnet-4.5", nil).Content)
}

// 线上 /v1/chat/completions 的完整转换链：客户端回传 reasoning_content，经
// Chat Completions → Responses → Anthropic → Kiro 后不能出现在 assistant 正文里。
func TestChatCompletionsReasoningNotReplayedToKiro(t *testing.T) {
	toolCalls := `"tool_calls":[{"id":"call_1","type":"function","function":{"name":"ls","arguments":"{}"}}]`
	cases := map[string]string{
		"reasoning_content with text": `{"role":"assistant","reasoning_content":"SECRET_REASONING","content":"Let me check.",` + toolCalls + `}`,
		"thinking part in content":    `{"role":"assistant","content":[{"type":"thinking","thinking":"SECRET_REASONING"},{"type":"text","text":"Let me check."}],` + toolCalls + `}`,
		"reasoning_content only":      `{"role":"assistant","reasoning_content":"SECRET_REASONING",` + toolCalls + `}`,
	}
	for name, assistant := range cases {
		t.Run(name, func(t *testing.T) {
			body := `{"model":"claude-sonnet-5-5","stream":true,"reasoning_effort":"medium","messages":[
				{"role":"user","content":"hi"},` + assistant + `,
				{"role":"tool","tool_call_id":"call_1","content":"ok"}]}`
			var cc apicompat.ChatCompletionsRequest
			require.NoError(t, json.Unmarshal([]byte(body), &cc))
			responsesReq, err := apicompat.ChatCompletionsToResponses(&cc)
			require.NoError(t, err)
			anthropicReq, err := apicompat.ResponsesToAnthropicRequest(responsesReq)
			require.NoError(t, err)
			anthropicBody, err := json.Marshal(anthropicReq)
			require.NoError(t, err)

			result, err := BuildKiroPayloadWithContext(anthropicBody, "claude-sonnet-5.5", "", "AI_EDITOR", nil)
			require.NoError(t, err)
			require.NotContains(t, string(result.Payload), "SECRET_REASONING")
			require.Equal(t, "call_1", gjson.GetBytes(result.Payload, "conversationState.currentMessage.userInputMessage.userInputMessageContext.toolResults.0.toolUseId").String())
		})
	}
}
