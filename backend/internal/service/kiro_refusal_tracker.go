package service

import (
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	kiropkg "github.com/Wei-Shaw/sub2api/internal/pkg/kiro"
)

// 同一对话连续被上游拒绝（stopDetails.refusal）的计数。
//
// 偶发拒绝重发一次通常就能通过，所以拒绝默认按可重试错误返回。但对话一旦进入持续被拒的
// 状态，客户端（如 Codex）会按退避重试十来次，每次都被拒且照样消耗上游额度。这里按
// conversationId 统计连续拒绝次数（成功一次即清零），达到阈值后把拒绝升级为不可重试的
// KiroModelRefusalPersistentException，让客户端停止重试并提示用户新开会话；之后同一对话
// 再被拒也直接按不可重试返回，直到它成功一次或计数过期。
//
// 计数只在进程内存里：单实例部署够用，重启后清零（最坏多重试几次）。

const (
	defaultKiroRefusalPersistentAfter = 3
	kiroRefusalTrackerTTL             = 2 * time.Hour
	kiroRefusalTrackerPruneAbove      = 1024
)

// kiroRefusalPersistentAfter 返回连续拒绝多少次后升级为不可重试；0 表示不升级。
// 可用 SUB2API_KIRO_REFUSAL_PERSISTENT_AFTER 覆盖。
func kiroRefusalPersistentAfter() int {
	if v := strings.TrimSpace(os.Getenv("SUB2API_KIRO_REFUSAL_PERSISTENT_AFTER")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return defaultKiroRefusalPersistentAfter
}

type kiroRefusalEntry struct {
	count int
	last  time.Time
}

type kiroRefusalTracker struct {
	mu      sync.Mutex
	entries map[string]kiroRefusalEntry
	now     func() time.Time
}

func newKiroRefusalTracker() *kiroRefusalTracker {
	return &kiroRefusalTracker{entries: make(map[string]kiroRefusalEntry), now: time.Now}
}

var defaultKiroRefusalTracker = newKiroRefusalTracker()

// recordRefusal 记一次拒绝，返回该对话当前的连续拒绝次数。conversationID 为空时返回 0。
func (t *kiroRefusalTracker) recordRefusal(conversationID string) int {
	if t == nil || conversationID == "" {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	if len(t.entries) > kiroRefusalTrackerPruneAbove {
		for k, e := range t.entries {
			if now.Sub(e.last) > kiroRefusalTrackerTTL {
				delete(t.entries, k)
			}
		}
	}
	e := t.entries[conversationID]
	if now.Sub(e.last) > kiroRefusalTrackerTTL {
		e.count = 0
	}
	e.count++
	e.last = now
	t.entries[conversationID] = e
	return e.count
}

// recordSuccess 在对话正常完成一次后清零。
func (t *kiroRefusalTracker) recordSuccess(conversationID string) {
	if t == nil || conversationID == "" {
		return
	}
	t.mu.Lock()
	delete(t.entries, conversationID)
	t.mu.Unlock()
}

func (t *kiroRefusalTracker) reset() {
	t.mu.Lock()
	t.entries = make(map[string]kiroRefusalEntry)
	t.mu.Unlock()
}

// escalateKiroRefusal 统计一次拒绝；连续次数达到阈值时把异常升级为不可重试。
// 不是拒绝时原样返回。
func escalateKiroRefusal(tracker *kiroRefusalTracker, conversationID string, exc *kiropkg.KiroUpstreamException) *kiropkg.KiroUpstreamException {
	if !kiropkg.IsKiroModelRefusal(exc) {
		return exc
	}
	n := tracker.recordRefusal(conversationID)
	threshold := kiroRefusalPersistentAfter()
	if threshold <= 0 || n < threshold {
		return exc
	}
	if exc.Type != kiropkg.KiroModelRefusalPersistentException {
		exc.Type = kiropkg.KiroModelRefusalPersistentException
		exc.Message = exc.Message + " (refused " + strconv.Itoa(n) + " times in a row; retrying will not help, start a new conversation)"
	}
	return exc
}
