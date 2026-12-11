package checks

import "testing"

func TestValidCheckName(t *testing.T) {
	tests := []struct {
		name  string
		valid bool
	}{
		{"dns", true},
		{"web_http", true},
		{"ssh-1", true},
		{"web.http", false},
		{"a*", false},
		{"a>", false},
		{"with space", false},
		{"", false},
	}

	for _, tt := range tests {
		if got := validCheckName(tt.name); got != tt.valid {
			t.Errorf("validCheckName(%q) = %v, want %v", tt.name, got, tt.valid)
		}
	}
}

func TestValidateCheckNames(t *testing.T) {
	if err := validateCheckNames([]string{"dns.json", "web_http.json"}); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	err := validateCheckNames([]string{"dns.json", "bad.name.json", "a*.json"})
	if err == nil {
		t.Fatal("Expected error")
	}
	want := "invalid check names (allowed characters: A-Z a-z 0-9 _ -), nothing imported: bad.name.json, a*.json"
	if err.Error() != want {
		t.Fatalf("Got wrong error message: '%v'", err.Error())
	}
}
