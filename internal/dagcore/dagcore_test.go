package dagcore

import (
	"strings"
	"testing"
)

func newTestBuilder(name string) *Builder {
	return NewBuilder(nil, name, name+"-id", nil, nil, nil)
}

func register(b *Builder, name string, deps ...AnyHandle) Handle[int] {
	return NewHandle[int](RegisterTask(b, TaskSpec{Name: name, Deps: deps}))
}

func catchPanic(t *testing.T, fn func()) any {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("call did not panic")
		}
	}()
	fn()
	return nil
}

func catchErrorInfo(t *testing.T, fn func()) *ErrorInfo {
	t.Helper()
	var info *ErrorInfo
	func() {
		defer func() {
			recovered := recover()
			if recovered == nil {
				t.Fatal("call did not panic")
			}
			var ok bool
			info, ok = recovered.(*ErrorInfo)
			if !ok {
				t.Fatalf("panic = %T (%v), want *ErrorInfo", recovered, recovered)
			}
		}()
		fn()
	}()
	return info
}

func TestValidTaskNameBoundaries(t *testing.T) {
	cases := []struct {
		name string
		want bool
	}{
		{strings.Repeat("a", 100), true},
		{strings.Repeat("a", 101), false},
		{"xDAG_NODE_T_y", false},
		{"xdag_node_t_y", true},
	}
	for _, tc := range cases {
		if got := validTaskName(tc.name); got != tc.want {
			t.Errorf("validTaskName(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Call-time registration errors panic from the call that caused them and
// leave no recorded error. Catching one lets registration continue with
// what was registered.
func TestCallTimeRegistrationErrorsPanicAndDoNotRecord(t *testing.T) {
	cases := map[string]struct {
		register func(*Builder)
		want     ErrorKind
	}{
		"invalid name": {
			register: func(b *Builder) { register(b, "bad-name") },
			want:     ErrorInvalidTaskName,
		},
		"duplicate": {
			register: func(b *Builder) {
				register(b, "a")
				register(b, "a")
			},
			want: ErrorDuplicateTask,
		},
		"foreign dependency": {
			register: func(b *Builder) {
				var foreign Handle[int]
				register(b, "a", foreign)
			},
			want: ErrorForeignDependency,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			b := newTestBuilder("d")
			info := catchErrorInfo(t, func() { tc.register(b) })
			if info.Kind != tc.want {
				t.Fatalf("panic kind = %s, want %s", info.Kind, tc.want)
			}
			CloseAndValidate(b)
			if got := RegistrationError(b); got != nil {
				t.Fatalf("registration error = %+v, want nil after a caught call-time error", got)
			}
		})
	}
}

func TestForeignDependencyForms(t *testing.T) {
	other := newTestBuilder("other")
	otherHandle := register(other, "x")
	var nilHandle AnyHandle

	cases := map[string]func(*Builder){
		"deps: handle from another builder": func(b *Builder) {
			register(b, "b", otherHandle)
		},
		"deps: foreign handle second": func(b *Builder) {
			a := register(b, "a")
			register(b, "b", a, otherHandle)
		},
		"deps: nil interface": func(b *Builder) {
			register(b, "b", nilHandle)
		},
		"After: handle from another builder": func(b *Builder) {
			a := register(b, "a")
			a.After(otherHandle)
		},
		"After: foreign handle second": func(b *Builder) {
			a := register(b, "a")
			c := register(b, "c")
			a.After(c, otherHandle)
		},
		"After: nil interface": func(b *Builder) {
			a := register(b, "a")
			a.After(nilHandle)
		},
	}
	for name, fn := range cases {
		t.Run(name, func(t *testing.T) {
			b := newTestBuilder("d")
			info := catchErrorInfo(t, func() { fn(b) })
			if info.Kind != ErrorForeignDependency {
				t.Fatalf("panic kind = %s, want %s", info.Kind, ErrorForeignDependency)
			}
			CloseAndValidate(b)
			if got := RegistrationError(b); got != nil {
				t.Fatalf("registration error = %+v, want nil after a caught foreign dependency", got)
			}
		})
	}
}

func TestCycleDetectionRunsAtClose(t *testing.T) {
	b := newTestBuilder("d")
	a := register(b, "a")
	c := register(b, "c")
	a.After(c)
	c.After(a)
	CloseAndValidate(b)
	info := RegistrationError(b)
	if info == nil || info.Kind != ErrorCycle || info.TaskName != "a" {
		t.Fatalf("registration error = %+v, want a cycle at task a", info)
	}
}

func TestLateCallsPanicWithoutRecording(t *testing.T) {
	b := newTestBuilder("d")
	a := register(b, "a")
	CloseAndValidate(b)
	catchPanic(t, func() { register(b, "late") })
	catchPanic(t, func() { a.After() })
	if got := RegistrationError(b); got != nil {
		t.Fatalf("registration error = %+v, want nil after late calls", got)
	}
}
