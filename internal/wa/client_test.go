package wa

import "testing"

func TestNormalizePhone(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"08123456789", "628123456789"},
		{"+62 812-3456-789", "628123456789"},
		{"628123456789", "628123456789"},
		{"8123456789", "628123456789"},
		{"628123456789@s.whatsapp.net", "628123456789@s.whatsapp.net"},
		{"", ""},
	}

	for _, tt := range tests {
		got := NormalizePhone(tt.input)
		if got != tt.want {
			t.Errorf("NormalizePhone(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}

func TestParseTargetJID(t *testing.T) {
	jid, norm, err := ParseTargetJID("081905217081")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if norm != "6281905217081" {
		t.Errorf("expected norm 6281905217081, got %s", norm)
	}
	if jid.User != "6281905217081" || jid.Server != "s.whatsapp.net" {
		t.Errorf("unexpected JID: %v", jid)
	}

	if _, _, err := ParseTargetJID("   "); err == nil {
		t.Errorf("expected error for empty input")
	}
}
