package dagcore

import (
	"strings"
	"testing"
)

func newTestBuilder(name string) *Builder {
	return NewBuilder(nil, name, name+"-id", nil, nil)
}

func register(b *Builder, name string, deps ...AnyHandle) Handle[int] {
	return NewHandle[int](RegisterTask(b, TaskSpec{Name: name, Deps: deps}))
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

func TestFirstRegistrationErrorWins(t *testing.T) {
	cases := map[string]struct {
		register func(*Builder)
		want     ErrorKind
	}{
		"invalid name then duplicate": {
			register: func(b *Builder) {
				register(b, "a")
				register(b, "bad-name")
				register(b, "a")
			},
			want: ErrorInvalidTaskName,
		},
		"trigger rule then foreign dependency": {
			register: func(b *Builder) {
				a := register(b, "a")
				a.TriggerRule(AllDone)
				var foreign Handle[int]
				register(b, "b", foreign)
			},
			want: ErrorUnsupportedTriggerRule,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			b := newTestBuilder("d")
			tc.register(b)
			CloseAndValidate(b)
			info := RegistrationError(b)
			if info == nil || info.Kind != tc.want {
				t.Fatalf("registration error = %+v, want kind %s", info, tc.want)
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
			fn(b)
			CloseAndValidate(b)
			info := RegistrationError(b)
			if info == nil || info.Kind != ErrorForeignDependency {
				t.Fatalf("registration error = %+v, want %s", info, ErrorForeignDependency)
			}
		})
	}
}
