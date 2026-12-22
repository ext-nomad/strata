package logging

import (
	"reflect"
	"strconv"
	"testing"
)

func TestLogHub_RingWrapAroundTailAndSlowSubscriber(t *testing.T) {
	hub := NewHub(4)

	// 1. Before wrap-around: publish 3 lines into cap=4
	hub.Publish([]string{"L1", "L2", "L3"})

	initSmall, _, unsubSmall := hub.Subscribe(2) // tail < count
	defer unsubSmall()
	if want := []string{"L2", "L3"}; !reflect.DeepEqual(initSmall, want) {
		t.Fatalf("before wrap tail<count: got %v, want %v", initSmall, want)
	}
	if got := hub.Tail(2); !reflect.DeepEqual(got, []string{"L2", "L3"}) {
		t.Fatalf("Tail before wrap: got %v, want [L2 L3]", got)
	}
	if got := hub.Tail(0); len(got) != 0 {
		t.Fatalf("Tail(0): got %v, want empty", got)
	}
	if got := (*LogHub)(nil).Tail(5); len(got) != 0 {
		t.Fatalf("nil Tail: got %v, want empty", got)
	}

	initAll, _, unsubAll := hub.Subscribe(10) // tail >= count
	defer unsubAll()
	if want := []string{"L1", "L2", "L3"}; !reflect.DeepEqual(initAll, want) {
		t.Fatalf("before wrap tail>=count: got %v, want %v", initAll, want)
	}

	// 2. Overflow & wrap-around: publish L4, L5, L6 -> ring holds [L3, L4, L5, L6]
	hub.Publish([]string{"L4"})
	hub.Publish([]string{"L5", "L6"})

	initWrapLess, _, unsubWrapLess := hub.Subscribe(3) // tail < count across wrap boundary
	defer unsubWrapLess()
	if want := []string{"L4", "L5", "L6"}; !reflect.DeepEqual(initWrapLess, want) {
		t.Fatalf("after wrap tail<count: got %v, want %v", initWrapLess, want)
	}

	initWrapExact, _, unsubWrapExact := hub.Subscribe(4) // tail == count across wrap boundary
	defer unsubWrapExact()
	if want := []string{"L3", "L4", "L5", "L6"}; !reflect.DeepEqual(initWrapExact, want) {
		t.Fatalf("after wrap tail==count: got %v, want %v", initWrapExact, want)
	}

	initWrapMore, _, unsubWrapMore := hub.Subscribe(99) // tail > count across wrap boundary
	defer unsubWrapMore()
	if want := []string{"L3", "L4", "L5", "L6"}; !reflect.DeepEqual(initWrapMore, want) {
		t.Fatalf("after wrap tail>count: got %v, want %v", initWrapMore, want)
	}
	if got := hub.Tail(3); !reflect.DeepEqual(got, []string{"L4", "L5", "L6"}) {
		t.Fatalf("Tail after wrap tail<count: got %v, want [L4 L5 L6]", got)
	}
	if got := hub.Tail(99); !reflect.DeepEqual(got, []string{"L3", "L4", "L5", "L6"}) {
		t.Fatalf("Tail after wrap tail>count: got %v, want [L3 L4 L5 L6]", got)
	}

	// 3. Batch larger than cap: ring keeps last 4, live subscriber receives full batch
	_, liveCh, unsubLive := hub.Subscribe(0)
	defer unsubLive()

	bigBatch := []string{"B1", "B2", "B3", "B4", "B5", "B6", "B7"}
	hub.Publish(bigBatch)

	select {
	case gotBatch := <-liveCh:
		if !reflect.DeepEqual(gotBatch, bigBatch) {
			t.Fatalf("live subscriber batch = %v, want %v", gotBatch, bigBatch)
		}
	default:
		t.Fatal("expected live subscriber to receive bigBatch")
	}

	initAfterBig, _, unsubAfterBig := hub.Subscribe(10)
	defer unsubAfterBig()
	if want := []string{"B4", "B5", "B6", "B7"}; !reflect.DeepEqual(initAfterBig, want) {
		t.Fatalf("after big batch ring = %v, want %v", initAfterBig, want)
	}

	// 4. Slow subscriber (never drains channel): Publish must never block
	_, slowCh, unsubSlow := hub.Subscribe(0)
	defer unsubSlow()

	for i := 0; i < 200; i++ {
		hub.Publish([]string{"msg-" + strconv.Itoa(i)})
	}
	if len(slowCh) != cap(slowCh) {
		t.Fatalf("expected slow subscriber channel to saturate at %d, got %d", cap(slowCh), len(slowCh))
	}
}
