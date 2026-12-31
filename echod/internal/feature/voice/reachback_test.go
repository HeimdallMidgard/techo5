package voice

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/HuskerMinion/techo5/echod/internal/config"
	"github.com/HuskerMinion/techo5/echod/internal/hardware/mic"
)

// A turn Home Assistant's engine opened while streaming sends again as much of what was said before as
// Home Assistant wake reach-back says, and then what follows, with nothing between; and nothing again
// until it is set.
func TestAStreamedWakeReachesBackAsFarAsItIsSet(t *testing.T) {
	for _, ms := range []int{0, 600} {
		r := newWakeRig(t, "Home Assistant 2026.12.1")
		if err := config.Set().OnHA().Stream(true); err != nil {
			t.Fatal(err)
		}
		if err := config.Set().OnHA().ReachBack(ms); err != nil {
			t.Fatal(err)
		}
		again := samplesIn(time.Duration(ms) * time.Millisecond)
		r.ring = append(filledSamples(2*mic.Rate, 100), filledSamples(again, 250)...)
		r.live = taggedFrames(2, 400)

		r.handle(event{kind: evWatch})
		r.handle(event{kind: evWakeStart})
		r.mu.Lock()
		r.at = r.at.Add(5 * time.Second)
		r.mu.Unlock()
		r.handle(event{kind: evWakeEnd})
		r.drain()

		if len(r.watches) != 1 || len(r.plainStarts) != 0 || len(r.wakeStarts) != 0 {
			t.Fatalf("%d ms: watches=%d plainStarts=%d wakeStarts=%d, want the one streaming run",
				ms, len(r.watches), len(r.plainStarts), len(r.wakeStarts))
		}
		want := append(pcm(filledSamples(again, 250)), pcm(filledSamples(2*mic.FrameSamples, 400))...)
		if !bytes.Equal(r.data2, want) {
			t.Errorf("%d ms: sent %d bytes, want %d", ms, len(r.data2), len(want))
		}
	}
}

// It never reaches back past where the run began, nor into what this device itself played.
func TestReachBackStopsAtTheRunAndAtOurOwnSounds(t *testing.T) {
	for _, l := range []struct {
		name  string
		open  time.Duration // how long the run had been open
		quiet time.Duration // how long ago a sound of this device's own ended, zero for none
		want  time.Duration
	}{
		{"long open", time.Minute, 0, 800 * time.Millisecond},
		{"just opened", 300 * time.Millisecond, 0, 300 * time.Millisecond},
		{"a reply just ended", time.Minute, 200 * time.Millisecond, 200 * time.Millisecond},
	} {
		t.Run(l.name, func(t *testing.T) {
			w := newWatcher(t, config.OnHA{Stream: true})
			if err := config.Set().OnHA().ReachBack(800); err != nil {
				t.Fatal(err)
			}
			w.handle(event{kind: evWatch})
			if w.watch == nil {
				t.Fatal("no streaming run")
			}
			w.at = w.at.Add(l.open)
			if l.quiet > 0 {
				w.quietAt = w.at.Add(-l.quiet)
			}
			if got := w.reachBack(w.watch); got != l.want {
				t.Errorf("reaches back %v, want %v", got, l.want)
			}
		})
	}
}

// Somebody who pauses between the word and the request is not cut off: the word and the pause in what is
// sent again don't count toward the end of speech.
func TestAPauseInWhatIsSentAgainDoesNotEndTheTurn(t *testing.T) {
	config.Use(filepath.Join(t.TempDir(), "state.json"))
	if err := config.Set().Wake(0).Tone(config.ToneNone); err != nil {
		t.Fatal(err)
	}
	c := &conversation{source: mic.New(), out: make(chan func() error, 1024), events: make(chan event, 64)}
	ch := make(chan []int16)
	close(ch)
	pre := append(voiceAt(2, 1500), voiceAt(8, 20)...)
	c.pump(context.Background(), &sink{}, 0, false, false, false, "turn", -1, time.Millisecond, pre, ch)
	for len(c.events) > 0 {
		if (<-c.events).kind == evSpokeEnd {
			t.Fatal("the pause after the wake word ended the turn")
		}
	}
}
