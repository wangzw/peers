package mcpserver

import (
	"context"
	"reflect"
	"testing"

	"github.com/wangzw/peers/internal/adapter"
)

// TestSessionTopicList checks that a settled computation is cached and an
// unsettled one is computed again.
func TestSessionTopicList(t *testing.T) {
	t.Run("computes once and keeps the result", func(t *testing.T) {
		calls := 0
		list := &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			calls++
			return adapter.DefaultTopicsResult{Topics: []string{"a"}, Settled: true}
		}}
		for i := 0; i < 3; i++ {
			if got := list.get(context.Background()); !reflect.DeepEqual(got, []string{"a"}) {
				t.Fatalf("call %d = %v, want [a]", i, got)
			}
		}
		if calls != 1 {
			t.Fatalf("compute ran %d times, want 1", calls)
		}
	})

	t.Run("does not keep a computation whose context ended", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := 0
		list := &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			calls++
			return adapter.DefaultTopicsResult{Settled: false}
		}}
		list.get(ctx)
		if calls != 1 {
			t.Fatalf("compute ran %d times, want 1", calls)
		}
		list.get(context.Background())
		if calls != 2 {
			t.Fatalf("compute ran %d times after an interrupted call, want 2", calls)
		}
	})

	t.Run("does not keep a result that did not settle", func(t *testing.T) {
		calls := 0
		list := &sessionTopicList{compute: func(context.Context) adapter.DefaultTopicsResult {
			calls++
			if calls == 1 {
				return adapter.DefaultTopicsResult{Settled: false}
			}
			return adapter.DefaultTopicsResult{Topics: []string{"a"}, Settled: true}
		}}
		if got := list.get(context.Background()); len(got) != 0 {
			t.Fatalf("first get = %v, want none", got)
		}
		if got := list.get(context.Background()); !reflect.DeepEqual(got, []string{"a"}) {
			t.Fatalf("second get = %v, want [a]", got)
		}
		if calls != 2 {
			t.Fatalf("compute ran %d times, want 2", calls)
		}
		if got := list.get(context.Background()); !reflect.DeepEqual(got, []string{"a"}) {
			t.Fatalf("third get = %v, want the settled [a]", got)
		}
		if calls != 2 {
			t.Fatalf("compute ran %d times after a settled result, want 2", calls)
		}
	})
}
