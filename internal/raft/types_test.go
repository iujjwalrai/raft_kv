package raft

import "testing"

func TestMessageTypeString(t *testing.T) {
	tests := []struct {
		in   MessageType
		want string
	}{
		{VoteRequest, "VoteRequest"},
		{VoteResponse, "VoteResponse"},
		{AppendRequest, "AppendRequest"},
		{AppendResponse, "AppendResponse"},
		{Forward, "Forward"},
		{0, "MessageType(0)"},
		{99, "MessageType(99)"},
	}
	for _, tc := range tests {
		t.Run(tc.want, func(t *testing.T) {
			if got := tc.in.String(); got != tc.want {
				t.Errorf("String() = %q, want %q", got, tc.want)
			}
		})
	}
}
