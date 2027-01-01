//go:build js && wasm

// Command demo runs the queue simulation in a browser. It exposes window.queue
// and reports events to window.onQueueEvent. See web/app.js.
package main

import (
	"context"
	"encoding/json"
	"math/rand"
	"syscall/js"
	"time"

	"jobqueue/internal/sim"
	"jobqueue/queue"
)

func main() {
	s := sim.New(context.Background(), sim.Config{
		Lease:   5 * time.Second,
		Work:    func() time.Duration { return 1200*time.Millisecond + time.Duration(rand.Intn(1200))*time.Millisecond },
		Backoff: queue.Backoff{Base: 1500 * time.Millisecond, Max: 8 * time.Second, Jitter: 0.2},
	}, func(e sim.Event) {
		b, err := json.Marshal(e)
		if err != nil {
			panic(err)
		}
		js.Global().Call("onQueueEvent", string(b))
	})

	// Callbacks must not block the browser's event loop, hence the goroutine.
	export := func(f func(arg string) error) js.Func {
		return js.FuncOf(func(_ js.Value, args []js.Value) any {
			arg := ""
			if len(args) > 0 {
				arg = args[0].String()
			}
			go func() {
				if err := f(arg); err != nil {
					js.Global().Get("console").Call("error", err.Error())
				}
			}()
			return nil
		})
	}
	js.Global().Set("queue", map[string]any{
		"add":       export(s.Enqueue),
		"replay":    export(s.Replay),
		"addWorker": export(func(string) error { s.AddWorker(); return nil }),
		"crash":     export(func(name string) error { s.Crash(name); return nil }),
	})
	select {}
}
