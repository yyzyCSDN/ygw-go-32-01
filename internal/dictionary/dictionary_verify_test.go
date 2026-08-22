package dictionary

import "testing"

func TestDictionaryVersionAlignsWithCatalog(t *testing.T) {
	d := New()
	zeta := d.Add("zeta")
	alpha := d.Add("alpha")
	if zeta == alpha {
		t.Fatal("distinct terms must get distinct ids")
	}
	d.Publish()
	if got, ok := d.Text(zeta); !ok || got != "zeta" {
		t.Fatalf("term id %d was renumbered to %q after reload", zeta, got)
	}
	if got, ok := d.Text(alpha); !ok || got != "alpha" {
		t.Fatalf("term id %d was renumbered to %q after reload", alpha, got)
	}
	d.Publish()
	if got, ok := d.Text(zeta); !ok || got != "zeta" {
		t.Fatalf("term ids must stay stable across reloads, got %q", got)
	}
}
