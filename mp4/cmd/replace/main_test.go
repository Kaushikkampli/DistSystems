package main

import "testing"

func TestParseReplaceArgs(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		wantOld string
		wantNew string
		wantErr bool
	}{
		{name: "two args", args: []string{"foo", "bar"}, wantOld: "foo", wantNew: "bar"},
		{name: "comma single arg", args: []string{"foo,bar"}, wantOld: "foo", wantNew: "bar"},
		{name: "comma empty replacement", args: []string{"foo,"}, wantOld: "foo", wantNew: ""},
		{name: "equals single arg", args: []string{"foo=bar"}, wantOld: "foo", wantNew: "bar"},
		{name: "space single arg", args: []string{"foo bar"}, wantOld: "foo", wantNew: "bar"},
		{name: "missing args", args: nil, wantErr: true},
		{name: "single token", args: []string{"foo"}, wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldStr, newStr, err := parseReplaceArgs(tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got old=%q new=%q", oldStr, newStr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if oldStr != tc.wantOld || newStr != tc.wantNew {
				t.Fatalf("got (%q, %q), want (%q, %q)", oldStr, newStr, tc.wantOld, tc.wantNew)
			}
		})
	}
}
